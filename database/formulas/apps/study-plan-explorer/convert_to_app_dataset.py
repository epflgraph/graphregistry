# graphregistry/database/formulas/apps/study-plan-explorer/convert_to_app_dataset.py
# Convert the StudyPlanExplorer_* SQL export (raw snapshot in the dated export
# folder) plus the PDF-derived placements carried by the app's current fixture
# into the study-plan-explorer runtime dataset (studyPlans.json) and its
# dataset.contract.json envelope. This is the reference implementation of the
# conversion documented in DATA-FORMAT.md; the SQL formula itself only produces
# the app-shaped graph projection, never the merged app dataset.
from __future__ import annotations
import argparse
import datetime as dt
import hashlib
import json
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

# Public Function: Build the app's plans array and check that graph
# membership agrees with every PDF-derived placement. Returns the plans plus
# the two disagreement logs (PDF placement without graph membership; graph
# membership without PDF placement) that provenance must disclose.
def build_plans_and_check_memberships(fixture: dict, memberships: list, plan_rows: dict) -> tuple:
    fixture_ids = {course["id"] for course in fixture["courses"]}
    memberships_by_course = defaultdict(set)
    graph_only = []
    seen_graph_only = set()
    for row in memberships:
        if row["plan_short"] not in PLAN_MAP.values():
            continue
        memberships_by_course[row["course_id"]].add(row["plan_short"])
        if row["course_id"] not in fixture_ids and (row["course_id"], row["plan_short"]) not in seen_graph_only:
            seen_graph_only.add((row["course_id"], row["plan_short"]))
            graph_only.append({"courseId"       : row["course_id"],
                               "graphPlanShort" : row["plan_short"],
                               "kind"           : "graph_membership_without_pdf_placement"})

    # Every fixture placement must survive the slug remap into a plan the graph
    # also carries for that course; anything else is a logged disagreement.
    disagreements = []
    for course in fixture["courses"]:
        for placement in course["placements"]:
            graph_short = PLAN_MAP[placement["planId"]]
            if graph_short not in memberships_by_course.get(course["id"], set()):
                disagreements.append({"courseId"       : course["id"],
                                      "graphPlanShort" : graph_short,
                                      "fixturePlanSlug": placement["planId"],
                                      "kind"           : "pdf_placement_without_graph_membership"})

    # Emit the plans array in deterministic graph-short order.
    plans = [
        {
            "id"    : short,
            "name"  : {"en": plan_rows[short]["plan_name_en"], "fr": plan_rows[short]["plan_name_fr"]},
            "level" : plan_rows[short]["plan_level"],
        }
        for short in sorted(PLAN_MAP.values())
    ]
    return plans, disagreements, graph_only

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

# Public Function: Build the app's courses array. Course facts (id, code,
# names, latest academic year) come from the graph; placements stay PDF-derived
# from the fixture with planIds remapped to graph shorts; concepts stay empty.
def build_courses(fixture: dict, courses_sql: dict, course_topic_sets: dict) -> tuple:
    courses = []
    name_fr_fallbacks = []
    last_year_fallbacks = []
    for fixture_course in sorted(fixture["courses"], key=lambda course: course["id"]):
        course_id = fixture_course["id"]
        graph_course = courses_sql.get(course_id)
        if graph_course is None:
            raise ValueError(f"Fixture course {course_id} not found in graph course catalog")

        # English name is required by the schema; French falls back to English
        # when the graph profile has none, and the fallback is disclosed.
        name_en = graph_course["course_name_en"] or fixture_course["name"]["en"]
        name_fr = graph_course["course_name_fr"] or name_en
        if not graph_course["course_name_fr"]:
            name_fr_fallbacks.append(course_id)

        # Latest academic year comes from graph membership; the placement year
        # is only a fallback for courses the membership export does not cover.
        last_year = graph_course["last_year_offered"]
        if last_year is None:
            last_year = fixture_course["placements"][0]["academicYear"]
            last_year_fallbacks.append(course_id)

        # Remap placement planIds to graph shorts and order placements by
        # semester then plan, mirroring the fixture's own placement ordering.
        placements = sorted(
            [{**placement, "planId": PLAN_MAP[placement["planId"]]} for placement in fixture_course["placements"]],
            key=lambda placement: (SEMESTERS.index(placement["semester"]), placement["planId"]),
        )
        courses.append({
            "id"              : course_id,
            "code"            : graph_course["course_code"] or course_id,
            "name"            : {"en": name_en, "fr": name_fr},
            "discipline"      : (graph_course["course_code"] or course_id).split("-", 1)[0],
            "lastYearOffered" : int(last_year),
            "placements"      : placements,
            "topics"          : sorted(course_topic_sets.get(course_id, set())),
            "concepts"        : [],
        })
    return courses, name_fr_fallbacks, last_year_fallbacks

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

# Public Function: Assemble the merged dataset and write studyPlans.json plus
# the dataset.contract.json envelope (JSON Schema, contentHash, provenance
# detail, plan-mapping evidence, statistics, and disagreement logs).
def convert(export_dir: Path, fixture_path: Path) -> None:
    fixture = json.loads(fixture_path.read_text())
    courses_sql = {row["course_id"]: row for row in load_table(export_dir / "sql", "courses")}
    memberships = load_table(export_dir / "sql", "plan_memberships")
    topics = load_table(export_dir / "sql", "topics")
    similarities = load_table(export_dir / "sql", "similarities")

    # Run the merge pipeline: plan metadata, membership agreement checks,
    # topic catalog, course assembly, and edge assembly.
    plan_rows = resolve_plan_metadata(memberships, set(PLAN_MAP.values()))
    plans, disagreements, graph_only = build_plans_and_check_memberships(fixture, memberships, plan_rows)
    topics_catalog, course_topic_sets = build_topics(topics, {course["id"] for course in fixture["courses"]})
    courses, name_fr_fallbacks, last_year_fallbacks = build_courses(fixture, courses_sql, course_topic_sets)
    course_index = {course["id"]: index for index, course in enumerate(courses)}
    edges, collapsed = build_edges(similarities, {course["id"] for course in fixture["courses"]},
                                   course_index, course_topic_sets)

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
                "EPFL study-plan PDFs (2026-27 vintage) parsed by the app's build_dataset.py and carried over "
                "from the 2026-12-18 fixture; PDF wins for semester/credits/instructors/group/requirement; "
                "planIds remapped to graph plan shorts verified by 1:1 course-set overlap; "
                f"{len(disagreements)} graph-vs-PDF membership disagreements"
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

    # Serialize compactly with a trailing newline; the contentHash in the
    # contract envelope is computed over exactly these bytes.
    dataset_json = json.dumps(dataset, ensure_ascii=False, separators=(",", ":")) + "\n"
    (export_dir / "studyPlans.json").write_text(dataset_json)
    content_hash = hashlib.sha256(dataset_json.encode()).hexdigest()
    contract = build_contract(dataset, content_hash, plan_rows, disagreements, graph_only,
                              name_fr_fallbacks, last_year_fallbacks, collapsed,
                              scope_course_count=len({row["course_id"] for row in memberships
                                                      if row["plan_short"] in PLAN_MAP.values()}))
    (export_dir / "dataset.contract.json").write_text(json.dumps(contract, ensure_ascii=False, indent=2) + "\n")

    # Report the merge statistics and the dataset content hash for the run log.
    print(json.dumps({
        "plans"                   : len(plans),
        "courses"                 : len(courses),
        "placements"              : sum(len(course["placements"]) for course in courses),
        "edges"                   : len(edges),
        "topics"                  : len(topics_catalog),
        "coursesWithTopics"       : len(course_topic_sets),
        "disagreements"           : len(disagreements),
        "graphOnlyCoursesDropped" : len({entry["courseId"] for entry in graph_only}),
        "nameFrFallbacks"         : len(name_fr_fallbacks),
        "collapsedDuplicateRows"  : collapsed,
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
        "additionalProperties" : False,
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
                "type"    : "array",
                "minItems": 5,
                "maxItems": 5,
                "items"   : [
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
    parser.add_argument("--fixture",
                        type    = Path,
                        default = None,
                        help    = "App fixture carrying the PDF-derived placements "
                                  "(defaults to the sibling graphvibes checkout)")
    args = parser.parse_args()

    # Resolve the export folder and fixture path from explicit args or the
    # sibling-checkout defaults.
    export_dir = args.export_dir or repo_root / "data" / "apps" / "study-plan-explorer" / dt.date.today().isoformat()
    fixture_path = args.fixture or (repo_root.parent / "graphvibes" / "apps" / "study-plan-explorer"
                                    / "src" / "data" / "studyPlans.json")
    convert(export_dir, fixture_path)

# Execute the conversion when the module runs as a script.
if __name__ == "__main__":
    main()
