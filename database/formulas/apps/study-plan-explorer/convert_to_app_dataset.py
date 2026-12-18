# graphregistry/database/formulas/apps/study-plan-explorer/convert_to_app_dataset.py
# Convert the StudyPlanExplorer_* SQL export plus the immutable coursebook
# semester scrape into the study-plan-explorer runtime dataset
# (studyPlans.json) and its dataset.contract.json envelope. Graph tables supply
# identities, names, placement credits/groups/years, teachers, topics and
# similarities; only the curriculum semester slots come from public course pages.
# No PDF input is required: a legacy fixture may optionally be supplied to audit
# that the PDF-derived placements are all preserved in the graph+web merge.
from __future__ import annotations
import argparse
import datetime as dt
import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path

# Fixed semester axis of the app; placement records are validated against it.
SEMESTERS = [f"BA{i}" for i in range(1, 7)] + [f"MA{i}" for i in range(1, 5)]

# Frozen empirical mapping from the app's fixture plan slugs to graph plan
# shorts (system-of-record ids, owner decision 2026-12-18). Each pair was
# verified 1:1 by course-set overlap at the 2026-2027 vintage: every fixture
# course of a plan is a member of the mapped graph plan, so the mapping never
# reassigns a placement to a plan the course does not belong to.
PLAN_MAP = {
    "chimie-propedeutics"       : "propedeutics-chemistry-and-chemical-engineering",
    "chimie-bachelor"           : "bachelor-chemistry-and-chemical-engineering",
    "cgc-master"                : "master-chemical-engineering-and-biotechnology",
    "physique-propedeutics"     : "propedeutics-physics",
    "physique-bachelor"         : "bachelor-physics",
    "physique-master"           : "master-physics-master-program",
    "physique-appliquee-master" : "master-applied-physics",
}

# Public Function: Load one raw snapshot table, transparently falling back to
# a gzip-compressed variant so large tables can ship compressed.
def load_table(sql_dir: Path, name: str) -> list:
    plain_path = sql_dir / f"{name}.json"
    if plain_path.exists():
        return json.loads(plain_path.read_text())
    import gzip

    # Read the gzip-compressed variant when only the compressed snapshot ships.
    with gzip.open(sql_dir / f"{name}.json.gz", "rt") as handle:
        return json.load(handle)

# Public Function: Resolve the plan display metadata for the mapped plans.
# Latest membership years are per (course, plan) pair, so a course dropped from
# the newest plan vintage keeps an older row; the plan's own display metadata
# must come from the plan's overall latest vintage instead.
def resolve_plan_metadata(memberships: list, plan_shorts: set) -> dict:
    latest_year_by_plan = {}
    for row in memberships:
        if row["plan_short"] in plan_shorts and row["plan_year"] > latest_year_by_plan.get(row["plan_short"], ""):
            latest_year_by_plan[row["plan_short"]] = row["plan_year"]

    # Collect each plan's display metadata from its overall latest vintage row.
    plan_rows = {}
    for row in memberships:
        if row["plan_short"] in plan_shorts and row["plan_year"] == latest_year_by_plan[row["plan_short"]]:
            plan_rows[row["plan_short"]] = row
    missing = plan_shorts - plan_rows.keys()
    if missing:
        raise ValueError(f"Graph plans missing from membership export: {sorted(missing)}")
    return plan_rows

# Public Function: Emit the scoped plans in deterministic graph-short order.
# Plan names and level are read from each plan's overall latest vintage.
def build_plans(plan_rows: dict) -> list:
    return [
        {
            "id"    : short,
            "name"  : {"en": plan_rows[short]["plan_name_en"], "fr": plan_rows[short]["plan_name_fr"]},
            "level" : plan_rows[short]["plan_level"],
        }
        for short in sorted(PLAN_MAP.values())
    ]

# Public Function: Interpret a graph course-group label using the same rule
# that the legacy PDF parser applied to its own group headings. "Group",
# "Groupe", "Domaine" or "option" labels mean option; blocks/core/master
# courses default to mandatory. This is a documented label heuristic, not a
# claim that the graph stores a first-class mandatory/option field.
def infer_requirement(course_group: str) -> str:
    return "option" if re.search(r"groupe|group|domaine|option", course_group, flags=re.I) else "mandatory"

# Public Function: Build each course and all its placements solely from graph
# rows and exact-vintage website evidence. The scraper's per-semester buttons
# supply the slot; graph membership rows supply credits/group/year; graph
# teacher rows supply instructors only for that same academic year.
def build_scraped_courses(memberships: list, courses_sql: dict, snapshot: dict,
                          instructor_rows: list, course_topic_sets: dict) -> tuple:
    if snapshot.get("metadata", {}).get("schema") != "studyplan-web-placements/v1":
        raise ValueError("Unsupported scraped-placement snapshot schema")
    snapshot_by_pair = {
        (membership["courseId"], membership["studyPlanId"]): membership
        for course in snapshot["courses"] for membership in course["memberships"]
    }
    instructors_by_course_year = defaultdict(set)
    for row in instructor_rows:
        name = row["instructor_name_en"] or row["instructor_name_fr"]
        if name:
            instructors_by_course_year[(row["course_id"], row["academic_year"])].add(name)

    # First materialize every placement for which graph and scraped evidence
    # agree at the full studyPlanId (including its academic-year suffix).
    placements_by_course = defaultdict(list)
    dropped_memberships = []
    missing_credits = []
    missing_groups = []
    duplicate_slots = []
    for row in sorted(memberships, key=lambda r: (r["course_id"], r["plan_short"], r["plan_year"])):
        course_id = row["course_id"]
        studyplan_id = f"{row['plan_short']}-{row['plan_year']}"
        evidence = snapshot_by_pair.get((course_id, studyplan_id))
        if evidence is None:
            dropped_memberships.append({"courseId"       : course_id,
                                        "graphPlanShort" : row["plan_short"],
                                        "planYear"       : row["plan_year"],
                                        "kind"           : "no_web_evidence_at_membership_vintage"})
            continue
        slots = sorted({entry["semester"] for entry in evidence["webEntries"] if entry.get("semester")})
        if not slots:
            dropped_memberships.append({"courseId"       : course_id,
                                        "graphPlanShort" : row["plan_short"],
                                        "planYear"       : row["plan_year"],
                                        "kind"           : "no_mappable_semester"})
            continue
        semester_labels = [entry["semester"] for entry in evidence["webEntries"] if entry.get("semester")]
        if len(semester_labels) != len(slots):
            duplicate_slots.append({"courseId"           : course_id,
                                    "graphPlanShort"     : row["plan_short"],
                                    "planYear"           : row["plan_year"],
                                    "distinctSemesters"  : len(slots),
                                    "scrapedSemesterRows": len(semester_labels)})
        raw_credits = (row.get("credits") or "").strip() if row.get("credits") is not None else ""
        raw_group = (row.get("course_group") or "").strip() if row.get("course_group") is not None else ""
        # Missing facts stay absent/zero according to the no-fabrication rule;
        # the otherwise required credits integer is explicitly reported as zero.
        if not raw_credits.isdigit():
            missing_credits.append({"courseId": course_id, "graphPlanShort": row["plan_short"]})
        if not raw_group:
            missing_groups.append({"courseId": course_id, "graphPlanShort": row["plan_short"]})
        placements = [{
            "planId"       : row["plan_short"],
            "semester"     : slot,
            "credits"      : int(raw_credits) if raw_credits.isdigit() else 0,
            "instructors"  : sorted(instructors_by_course_year[(course_id, row["plan_year"])]),
            "group"        : raw_group or "Study plan",
            "requirement"  : infer_requirement(raw_group),
            "academicYear" : int(row["plan_year"].split("-")[0]),
            "sourcePage"   : 1,
        } for slot in slots]
        placements_by_course[course_id].extend(placements)

    # Assemble courses only after placement evidence has selected the final set,
    # so no placement-less course or dangling graph membership enters the app.
    courses = []
    name_en_fallbacks = []
    name_fr_fallbacks = []
    last_year_fallbacks = []
    for course_id in sorted(placements_by_course):
        graph_course = courses_sql.get(course_id)
        if graph_course is None:
            raise ValueError(f"Placed course {course_id} not found in graph course catalog")
        placements = sorted(placements_by_course[course_id], key=lambda p: (SEMESTERS.index(p["semester"]), p["planId"]))
        name_en = graph_course["course_name_en"] or course_id
        if not graph_course["course_name_en"]:
            name_en_fallbacks.append(course_id)
        if not graph_course["course_name_fr"]:
            name_fr_fallbacks.append(course_id)
        if graph_course["last_year_offered"] is None:
            last_year_fallbacks.append(course_id)
        courses.append({
            "id"              : course_id,
            "code"            : graph_course["course_code"] or course_id,
            "name"            : {"en": name_en, "fr": graph_course["course_name_fr"] or name_en},
            "discipline"      : (graph_course["course_code"] or course_id).split("-", 1)[0],
            "lastYearOffered" : int(graph_course["last_year_offered"] or placements[0]["academicYear"]),
            "placements"      : placements,
            "topics"          : sorted(course_topic_sets.get(course_id, set())),
            "concepts"        : [],
        })
    diagnostics = {
        "droppedMemberships" : dropped_memberships,
        "missingCredits"     : missing_credits,
        "missingGroups"      : missing_groups,
        "duplicateSlots"     : duplicate_slots,
        "nameEnFallbacks"    : name_en_fallbacks,
        "nameFrFallbacks"    : name_fr_fallbacks,
        "lastYearFallbacks"  : last_year_fallbacks,
    }
    return courses, diagnostics

# Public Function: Audit a legacy PDF-derived fixture without depending on
# it as producer input. Report legacy placements missing from the merge and
# additional placements legitimately revealed by the per-term website buttons.
def compare_legacy_placements(fixture: dict, courses: list) -> dict:
    merged_placements = {(course["id"], placement["planId"], placement["semester"]): placement
                         for course in courses for placement in course["placements"]}
    merged_slots = set(merged_placements)
    legacy_slots = set()
    field_differences = []
    field_difference_counts = defaultdict(int)
    for course in fixture["courses"]:
        for placement in course["placements"]:
            graph_short = PLAN_MAP.get(placement["planId"], placement["planId"])
            legacy_slots.add((course["id"], graph_short, placement["semester"]))
            merged = merged_placements.get((course["id"], graph_short, placement["semester"]))
            if merged is None:
                continue
            # Audit metadata drift only where the actual placement slot agrees,
            # so missing placements cannot be conflated with value migrations.
            for field in ("credits", "group", "requirement"):
                if placement[field] != merged[field]:
                    field_difference_counts[field] += 1
                    field_differences.append({
                        "courseId"       : course["id"],
                        "planShort"      : graph_short,
                        "semester"       : placement["semester"],
                        "field"          : field,
                        "legacyValue"    : placement[field],
                        "mergedValue"    : merged[field],
                    })
    missing = sorted(legacy_slots - merged_slots)
    return {
        "legacyPlacements"            : len(legacy_slots),
        "mergedPlacements"            : len(merged_slots),
        "legacyPlacementsMissing"     : len(missing),
        "additionalMergedPlacements"  : len(merged_slots - legacy_slots),
        "legacyFieldDifferenceCounts" : dict(field_difference_counts),
        "fieldDifferences"            : field_differences,
        "missingDetails"              : [{"courseId": course_id, "planShort": short, "semester": semester}
                                         for course_id, short, semester in missing],
    }

# Public Function: Build the topic catalog and per-course topic index sets.
# Catalog ids are graph category slugs sorted deterministically; labels come
# from the ontology node names with the slug as fallback when a name is null.
def build_topics(topics: list, fixture_ids: set) -> tuple:
    topic_labels = {}
    topics_by_course = defaultdict(list)
    for row in topics:
        if row["course_id"] not in fixture_ids:
            continue
        topic_labels[row["category_id"]] = row["category_name"] if row["category_name"] else row["category_id"]
        topics_by_course[row["course_id"]].append(row["category_id"])

    # Freeze the topic catalog in sorted-slug order and map every course's
    # topic slugs to stable catalog indices.
    topics_catalog = [{"id": topic_id, "label": topic_labels[topic_id]} for topic_id in sorted(topic_labels)]
    topic_index = {topic["id"]: index for index, topic in enumerate(topics_catalog)}
    course_topic_sets = {course_id: {topic_index[topic] for topic in topic_ids}
                         for course_id, topic_ids in topics_by_course.items()}
    return topics_catalog, course_topic_sets

# Public Function: Build the similarity edges among the exported courses.
# Graph storage may hold both directions of a pair, so unordered pairs are
# aggregated with MAX (scores are pair-owned, not direction-owned), rounded to
# four decimals, and shared topics are the endpoint topic-set intersection.
def build_edges(similarities: list, fixture_ids: set, course_index: dict, course_topic_sets: dict) -> tuple:
    pair_scores = {}
    collapsed = 0
    for row in similarities:
        source, target = row["from_course_id"], row["to_course_id"]
        if source not in fixture_ids or target not in fixture_ids or source == target:
            continue
        pair = tuple(sorted((source, target)))
        if pair in pair_scores:
            collapsed += 1
        pair_scores[pair] = max(pair_scores.get(pair, 0.0), row["semantic_score"])

    # Emit one edge per unordered pair in final course-index order, carrying
    # the shared-topic index intersection and an empty shared-concepts list.
    edges = []
    for (source, target), score in sorted(pair_scores.items()):
        shared_topics = sorted(course_topic_sets.get(source, set()) & course_topic_sets.get(target, set()))
        edges.append([course_index[source], course_index[target], round(score, 4), shared_topics, []])
    return edges, collapsed

# Public Function: Assemble the graph+web merged dataset and write studyPlans.json
# plus the dataset.contract.json envelope. The optional legacy fixture is used
# only to compute an agreement report after the new placement set is complete.
def convert(export_dir: Path, fixture_path: Path | None = None,
            scrape_path: Path | None = None) -> None:
    courses_sql = {row["course_id"]: row for row in load_table(export_dir / "sql", "courses")}
    memberships = load_table(export_dir / "sql", "plan_memberships")
    topics = load_table(export_dir / "sql", "topics")
    similarities = load_table(export_dir / "sql", "similarities")
    instructor_rows = load_table(export_dir / "sql", "instructors")
    scrape_path = scrape_path or export_dir / "scrape" / "studyplan_web_placements.json"
    snapshot = json.loads(scrape_path.read_text())

    # Select courses by graph membership with exact-vintage semester evidence,
    # then assemble their topics and graph similarity edges against that set.
    plan_rows = resolve_plan_metadata(memberships, set(PLAN_MAP.values()))
    plans = build_plans(plan_rows)
    # Build the topic index after selecting all web-placed courses below.
    plan_scope = set(PLAN_MAP.values())
    scope_memberships = [row for row in memberships if row["plan_short"] in plan_scope]
    all_web_placed_ids = set()
    for course in snapshot["courses"]:
        for membership in course["memberships"]:
            if membership["planShort"] in plan_scope and any(entry.get("semester") for entry in membership["webEntries"]):
                all_web_placed_ids.add(membership["courseId"])
    topics_catalog, course_topic_sets = build_topics(topics, all_web_placed_ids)
    courses, diagnostics = build_scraped_courses(scope_memberships, courses_sql, snapshot,
                                                 instructor_rows, course_topic_sets)
    course_ids = {course["id"] for course in courses}
    course_index = {course["id"]: index for index, course in enumerate(courses)}
    edges, collapsed = build_edges(similarities, course_ids, course_index, course_topic_sets)
    fixture = json.loads(fixture_path.read_text()) if fixture_path else None
    legacy_comparison = compare_legacy_placements(fixture, courses) if fixture else None
    diagnostics["legacyComparison"] = legacy_comparison

    # Assemble the compact dataset with the four provenance disclosures.
    dataset = {
        "version"     : 1,
        "generatedAt" : dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "plans"       : plans,
        "semesters"   : SEMESTERS,
        "topics"      : topics_catalog,
        "concepts"    : [],
        "courses"     : courses,
        "edges"       : edges,
        "provenance"  : {
            "placements": (
                "Public edu.epfl.ch course-page semester buttons from immutable "
                "scrape/studyplan_web_placements.json; credits/course_group/academicYear from graph "
                "Course-StudyPlan edge custom fields; instructors from graph Course-Person teacher "
                "edges at the same vintage; requirement uses the legacy label heuristic on course_group; "
                "sourcePage=1 denotes the single HTML course page, not a PDF page"
            ),
            "similarities": (
                "graph_cache.Edges_N_Object_N_Object_T_ScoresMatrix_Education_AS_RUST via "
                "StudyPlanExplorer_Similarities (coresrv_env test/replica, 2026-12-18); one row per unordered "
                f"pair after MAX aggregation ({collapsed} duplicate directed rows collapsed)"
            ),
            "topics": (
                "graphsearch_prod_mirror.Index_D_Course_L_Category_T_SEM ontological neighbourhood via "
                "StudyPlanExplorer_Topics (GraphSearch UI rules: depth-4 leaves >= 1/4, group sum >= 1/3, top 3x3, "
                f"plus depth-2/3 ancestors); {len(course_topic_sets)}/{len(courses)} courses covered; "
                "GraphSearch HTML scraping retired"
            ),
            "concepts": (
                "Synthetic deterministic prototype sampling dropped per owner decision (Raphael, 2026-12-18); "
                "empty until graph-backed concepts exist"
            ),
        },
    }

    # Serialize compactly and assemble provenance, coverage statistics, and detailed
    # drop/recovery diagnostics around the finalized dataset.
    dataset_json = json.dumps(dataset, ensure_ascii=False, separators=(",", ":")) + "\n"
    (export_dir / "studyPlans.json").write_text(dataset_json)
    content_hash = hashlib.sha256(dataset_json.encode()).hexdigest()
    contract = build_contract(dataset, content_hash, plan_rows,
                              legacy_comparison["missingDetails"] if legacy_comparison else [],
                              diagnostics["droppedMemberships"], diagnostics["nameFrFallbacks"],
                              diagnostics["lastYearFallbacks"], collapsed,
                              scope_course_count=len({row["course_id"] for row in scope_memberships}))
    contract["source"]["placementSnapshot"] = snapshot["metadata"]
    contract["source"]["tables"].append("StudyPlanExplorer_Instructors")
    contract["source"]["rawSnapshot"] = (
        "sql/ (courses.json, plan_memberships.json, topics.json, similarities.json.gz, instructors.json) "
        "+ scrape/studyplan_web_placements.json"
    )
    contract["stats"].update({
        "graphMembershipsInScope"     : len(scope_memberships),
        "placementMemberships"        : len(scope_memberships) - len(diagnostics["droppedMemberships"]),
        "duplicateSemesterSlots"      : len(diagnostics["duplicateSlots"]),
        "missingCredits"              : len(diagnostics["missingCredits"]),
        "defaultCourseGroups"         : len(diagnostics["missingGroups"]),
        "legacyPlacementsMissing"     : legacy_comparison["legacyPlacementsMissing"] if legacy_comparison else None,
        "additionalMergedPlacements"  : legacy_comparison["additionalMergedPlacements"] if legacy_comparison else None,
        "legacyFieldDifferenceCounts" : legacy_comparison["legacyFieldDifferenceCounts"] if legacy_comparison else None,
    })
    contract["notes"] = [
        "sourcePage=1 is the explicit page locator for a scraped single HTML course page; "
        "it is not a fabricated PDF page reference.",
        "requirement is inferred from the graph course_group label using the same heuristic as the "
        "legacy PDF parser, and is not claimed as a first-class graph field.",
        f"Missing graph credits remain zero for {len(diagnostics['missingCredits'])} memberships; "
        "the affected course-plan pairs are listed in placementDiagnostics.",
        f"Initialization group 'Study plan' is used for the {len(diagnostics['missingGroups'])} "
        "memberships with no course_group value; all such pairs are listed in placementDiagnostics.",
        "Teacher assignments are included only where their teaching_assignment_year equals the "
        "placement vintage; no instructor evidence from other years is reused.",
        "Semester placement rows are deduplicated by (course, plan, semester); multiple website "
        "labels for one slot do not create duplicate placements.",
        "Courses without SEM neighbourhood rows keep empty topics; GraphAI wikify remains a "
        "build-time fallback, never an app runtime call.",
    ]
    diagnostics.pop("legacyComparison", None)
    contract["placementDiagnostics"] = diagnostics
    if legacy_comparison:
        contract["legacyPdfComparison"] = legacy_comparison
    (export_dir / "dataset.contract.json").write_text(json.dumps(contract, ensure_ascii=False, indent=2) + "\n")

    # Report the merge statistics and the dataset content hash for the run log.
    print(json.dumps({
        "plans"                   : len(plans),
        "courses"                 : len(courses),
        "placements"              : sum(len(course["placements"]) for course in courses),
        "edges"                   : len(edges),
        "topics"                  : len(topics_catalog),
        "coursesWithTopics"       : len(course_topic_sets),
        "droppedMemberships"      : len(diagnostics["droppedMemberships"]),
        "legacyPlacementsMissing" : legacy_comparison["legacyPlacementsMissing"] if legacy_comparison else None,
        "additionalPlacements"    : legacy_comparison["additionalMergedPlacements"] if legacy_comparison else None,
        "duplicateDirectedRows"   : collapsed,
        "contentHash"             : content_hash,
    }, indent=2))

# Public Function: Assemble the contract envelope around the dataset: the
# draft-07 JSON Schema mirroring the app's Zod schema, the dataset content
# hash, the source pointers, the frozen plan mapping with its evidence, the
# statistics, and the full disagreement/drop logs required by provenance.
def build_contract(dataset: dict, content_hash: str, plan_rows: dict, disagreements: list,
                   graph_only: list, name_fr_fallbacks: list, last_year_fallbacks: list,
                   collapsed: int, scope_course_count: int) -> dict:
    semester_enum = {"enum": SEMESTERS}
    localized_name_schema = {
        "type"                 : "object",
        "required"             : ["en", "fr"],
        "properties"           : {"en": {"type": "string", "minLength": 1}, "fr": {"type": "string", "minLength": 1}},
        "additionalProperties" : False,
    }
    course_schema = {
        "type"       : "object",
        "required"   : ["id", "code", "name", "discipline", "lastYearOffered", "placements", "topics", "concepts"],
        "properties" : {
            "id"              : {"type": "string", "minLength": 1},
            "code"            : {"type": "string", "minLength": 1},
            "name"            : localized_name_schema,
            "discipline"      : {"type": "string", "minLength": 1},
            "lastYearOffered" : {"type": "integer"},
            "placements"      : {"type": "array", "minItems": 1, "items": {
                "type"                 : "object",
                "required"             : ["planId", "semester", "credits", "instructors", "group", "requirement",
                                          "academicYear", "sourcePage"],
                "properties"           : {
                    "planId"       : {"type": "string", "minLength": 1},
                    "semester"     : dict(semester_enum),
                    "credits"      : {"type": "integer", "minimum": 0},
                    "instructors"  : {"type": "array", "items": {"type": "string", "minLength": 1}},
                    "group"        : {"type": "string", "minLength": 1},
                    "requirement"  : {"enum": ["mandatory", "option"]},
                    "academicYear" : {"type": "integer"},
                    "sourcePage"   : {"type": "integer", "exclusiveMinimum": 0},
                },
                "additionalProperties" : False,
            }},
            "topics"          : {"type": "array", "items": {"type": "integer", "minimum": 0}},
            "concepts"        : {"type": "array", "items": {"type": "integer", "minimum": 0}},
        },
        "additionalProperties": False,
    }
    dataset_schema = {
        "type"       : "object",
        "required"   : ["version", "generatedAt", "plans", "semesters", "topics", "concepts", "courses", "edges",
                        "provenance"],
        "properties" : {
            "version"     : {"const": 1},
            "generatedAt" : {"type": "string", "format": "date-time"},
            "plans"       : {"type": "array", "minItems": 1, "items": {
                "type"                 : "object",
                "required"             : ["id", "name", "level"],
                "properties"           : {
                    "id"    : {"type": "string", "minLength": 1},
                    "name"  : localized_name_schema,
                    "level" : {"type": "string", "minLength": 1},
                },
                "additionalProperties" : False,
            }},
            "semesters"   : {"type": "array", "minItems": 10, "maxItems": 10, "items": dict(semester_enum)},
            "topics"      : {"type": "array", "items": {
                "type"                 : "object",
                "required"             : ["id", "label"],
                "properties"           : {"id": {"type": "string", "minLength": 1}, "label": {"type": "string", "minLength": 1}},
                "additionalProperties" : False,
            }},
            "concepts"    : {"type": "array", "items": {"type": "string", "minLength": 1}},
            "courses"     : {"type": "array", "minItems": 1, "items": course_schema},
            "edges"       : {"type": "array", "items": {
                "type"     : "array",
                "minItems" : 5,
                "maxItems" : 5,
                "items"    : [
                    {"type": "integer", "minimum": 0},
                    {"type": "integer", "minimum": 0},
                    {"type": "number", "minimum": 0, "maximum": 1},
                    {"type": "array", "items": {"type": "integer", "minimum": 0}},
                    {"type": "array", "items": {"type": "integer", "minimum": 0}},
                ],
            }},
            "provenance"  : {
                "type"                 : "object",
                "required"             : ["placements", "similarities", "topics", "concepts"],
                "properties"           : {
                    "placements"   : {"type": "string"},
                    "similarities" : {"type": "string"},
                    "topics"       : {"type": "string"},
                    "concepts"     : {"type": "string"},
                },
                "additionalProperties" : False,
            },
        },
        "additionalProperties" : False,
    }

    # Spread the dataset schema into the envelope and attach the provenance
    # detail required by the working agreements.
    graph_plan_shorts = set(PLAN_MAP.values())
    return {
        "$schema"     : "http://json-schema.org/draft-07/schema#",
        "title"       : "study-plan-explorer dataset contract",
        "description" : "JSON Schema for studyPlans.json (see the app's src/schemas/studyPlan.ts Zod schema).",
        **dataset_schema,
        "generatedAt": dataset["generatedAt"],
        "contentHash": {
            "algorithm" : "sha256",
            "encoding"  : "utf-8",
            "value"     : content_hash,
            "target"    : "studyPlans.json",
        },
        "source": {
            "environment" : "coresrv_env (test/replica; prod server untouched)",
            "formula"     : "graphregistry/database/formulas/apps/study-plan-explorer/formula.study_plan_explorer.sql",
            "tables"      : ["StudyPlanExplorer_Courses", "StudyPlanExplorer_PlanMemberships",
                             "StudyPlanExplorer_Topics", "StudyPlanExplorer_Similarities"],
            "rawSnapshot" : "sql/ (courses.json, plan_memberships.json, topics.json, similarities.json.gz)",
        },
        "planMapping": [
            {
                "fixtureSlug"    : slug,
                "graphPlanShort" : short,
                "graphPlanName"  : plan_rows[short]["plan_name_en"],
                "graphLevel"     : plan_rows[short]["plan_level"],
                "evidence"       : "1:1 course-set overlap at 2026-2027 vintage (every fixture course of the plan "
                                   "is a member)",
            }
            for slug, short in sorted(PLAN_MAP.items())
        ],
        "stats": {
            "plans"                           : len(dataset["plans"]),
            "courses"                         : len(dataset["courses"]),
            "placements"                      : sum(len(course["placements"]) for course in dataset["courses"]),
            "edges"                           : len(dataset["edges"]),
            "topics"                          : len(dataset["topics"]),
            "coursesWithTopics"               : sum(1 for course in dataset["courses"] if course["topics"]),
            "graphScopeCourses7Plans"         : scope_course_count,
            "graphOnlyCoursePlanPairsDropped" : len(graph_only),
            "graphOnlyCoursesDropped"         : len({entry["courseId"] for entry in graph_only}),
            "duplicateDirectedRowsCollapsed"  : collapsed,
        },
        "notes": [
            "Membership disagreements (PDF placement without graph membership) are logged in 'disagreements'; "
            "the merged dataset keeps the PDF placement and never silently resolves a disagreement.",
            f"French-name fallback to English for {len(name_fr_fallbacks)} courses: "
            f"{', '.join(name_fr_fallbacks) if name_fr_fallbacks else 'none'}",
            f"lastYearOffered fell back to the placement academicYear for {len(last_year_fallbacks)} courses: "
            f"{', '.join(last_year_fallbacks) if last_year_fallbacks else 'none'}",
            "Courses without SEM neighbourhood rows keep empty topics; the GraphAI wikify batch is the Phase-1 "
            "fallback (build-time only, never an app runtime call).",
        ],
        "disagreements"           : disagreements,
        "graphOnlyCoursesDropped" : graph_only,
    }

# Public Function: Parse the CLI and run the conversion for one dated export.
def main() -> None:
    repo_root = Path(__file__).resolve().parents[4]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export-dir",
                        type    = Path,
                        default = None,
                        help    = "Dated export folder holding sql/ "
                                  "(defaults to data/apps/study-plan-explorer/<today>)")
    parser.add_argument("--legacy-fixture",
                        type    = Path,
                        default = None,
                        help    = "Optional legacy fixture used only for PDF agreement validation")
    parser.add_argument("--scrape-file",
                        type    = Path,
                        default = None,
                        help    = "Versioned coursebook placement snapshot (defaults to <export>/scrape/studyplan_web_placements.json)")
    args = parser.parse_args()

    # Resolve the dated export and optional offline validation evidence.
    export_dir = args.export_dir or repo_root / "data" / "apps" / "study-plan-explorer" / dt.date.today().isoformat()
    convert(export_dir, args.legacy_fixture, args.scrape_file)

# Execute the conversion when the module runs as a script.
if __name__ == "__main__":
    main()
