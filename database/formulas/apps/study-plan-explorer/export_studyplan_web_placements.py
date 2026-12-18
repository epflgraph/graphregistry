# graphregistry/database/formulas/apps/study-plan-explorer/export_studyplan_web_placements.py
# Produce an immutable, versioned coursebook placement snapshot for the study-plan-explorer app.
# The semester buttons shown on public edu.epfl.ch course pages supply the only placement fact
# absent from the registry graph. This producer preserves every per-semester button rather than
# deduplicating memberships like the integrity checker, and can either normalize a previously
# saved integrity report or perform its own live scrape. It never writes to the source database.
from __future__ import annotations
import argparse
import hashlib
import importlib.util
import json
import re
from datetime import datetime, timezone
from pathlib import Path

# Share the integrity checker's year grammar and identify this normalized snapshot schema.
ACADEMIC_YEAR_RE = re.compile(r"\b\d{4}-\d{4}\b")
CHECKER_NAME = "check_course_studyplans.py"
SNAPSHOT_SCHEMA = "studyplan-web-placements/v1"

# Public Function: Reproduce the checker's case-insensitive name normalization for
# matching a graph plan to the program label displayed on the coursebook page.
def normalize_name(value: str | None) -> str:
    return " ".join(str(value or "").split()).strip().casefold()

# Public Function: Resolve the study-plan level expressed by one website detail label.
# Bachelor semesters 1-2 are Propedeutics & MAN, later ones are Bachelor Cycle; the various
# master project/admission labels belong to Master Cycle, and Doctoral School is retained.
# Plain Autumn/Spring semester labels deliberately have no level or fixed curriculum slot.
def website_level(details: str) -> str | None:
    without_year = ACADEMIC_YEAR_RE.sub("", details)
    bachelor_match = re.search(r"\bBachelor\s+semester\s+(\d+)[a-z]?\b", without_year, flags=re.IGNORECASE)
    if bachelor_match:
        return "Propedeutics & MAN" if int(bachelor_match.group(1)) <= 2 else "Bachelor Cycle"
    if re.search(r"\bMaster\s+(?:semester|Project)\b", without_year, flags=re.IGNORECASE):
        return "Master Cycle"
    if re.search(r"\bAdmission\s+(?:autumn|spring)\b", without_year, flags=re.IGNORECASE):
        return "Master Cycle"
    if re.search(r"\bDoctoral\s+School\b", without_year, flags=re.IGNORECASE):
        return "Doctoral School"
    return None

# Public Function: Translate a website detail label into the app's semester enum.
# Master Project labels use the same mapping established by the legacy PDF parser:
# autumn is MA3 and spring is MA4. Anything without an explicit slot stays unmapped;
# generic seasons, minors, exchange, doctoral and UNIL programmes are never guessed.
def website_semester(details: str) -> str | None:
    bachelor_match = re.search(r"\bBachelor\s+semester\s+([1-6])[a-z]?\b", details, flags=re.IGNORECASE)
    if bachelor_match:
        return f"BA{bachelor_match.group(1)}"
    master_match = re.search(r"\bMaster\s+semester\s+([1-4])[a-z]?\b", details, flags=re.IGNORECASE)
    if master_match:
        return f"MA{master_match.group(1)}"
    if re.search(r"\bMaster\s+Project\s+autumn\b", details, flags=re.IGNORECASE):
        return "MA3"
    if re.search(r"\bMaster\s+Project\s+spring\b", details, flags=re.IGNORECASE):
        return "MA4"
    return None

# Public Function: Reindex one website button with all levels and semesters made explicit.
def serialize_web_entry(web_plan: dict) -> dict:
    details = web_plan.get("details", "")
    return {
        "programName"  : web_plan.get("name", ""),
        "details"      : details,
        "academicYear" : web_plan.get("academic_year"),
        "websiteLevel" : website_level(details),
        "semester"     : website_semester(details),
    }

# Public Function: Match every graph membership to all semester buttons for the
# same program on its course page. Exact normalized name+level matches win;
# only when there is no explicit level match do generic seasonal labels bind by
# name, mirroring the integrity checker's matching semantics.
def normalize_course(course: dict, academic_year: str) -> dict:
    web_entries = [
        entry for entry in course.get("web_studyplans", [])
        if entry.get("academic_year") == academic_year and normalize_name(entry.get("name")) != "hors plans"
    ]
    used_entry_ids = set()
    memberships = []
    for plan in course.get("db_studyplans", []):
        if not str(plan["studyplan_id"]).endswith(f"-{academic_year}"):
            continue
        exact_ids = []
        generic_ids = []
        for index, entry in enumerate(web_entries):
            if normalize_name(entry["name"]) != normalize_name(plan["name_en"]):
                continue
            entry_level = website_level(entry["details"])
            if entry_level is not None and plan.get("level") and normalize_name(entry_level) == normalize_name(plan["level"]):
                exact_ids.append(index)
            if entry_level is None:
                generic_ids.append(index)
        selected_ids = exact_ids or generic_ids
        used_entry_ids.update(selected_ids)
        memberships.append({
            "courseId"    : course["course_id"],
            "studyPlanId" : plan["studyplan_id"],
            "planShort"   : re.sub(r"-\d{4}-\d{4}$", "", plan["studyplan_id"]),
            "planNameEn"  : plan["name_en"],
            "planLevel"   : plan.get("level"),
            "match"       : "exact_level" if exact_ids else ("name_only" if generic_ids else "none"),
            "webEntries"  : [serialize_web_entry(web_entries[index]) for index in selected_ids],
        })

    # Preserve website-only evidence instead of dropping programs absent from
    # the graph, so a later registry-ingestion decision can review it explicitly.
    website_only = [serialize_web_entry(entry) for index, entry in enumerate(web_entries)
                    if index not in used_entry_ids]
    return {
        "courseId"       : course["course_id"],
        "courseUrl"      : course.get("course_url"),
        "fetchError"     : course.get("fetch_error"),
        "sectionMissing" : bool(course.get("studyplan_section_missing")),
        "parseWarnings"  : course.get("parse_warnings", []),
        "memberships"    : memberships,
        "websiteOnly"    : website_only,
    }

# Public Function: Normalize an integrity report into the placement snapshot schema.
def normalize_report(report: dict, academic_year: str, source_report_path: Path) -> dict:
    courses = [normalize_course(course, academic_year) for course in report.get("courses", [])]
    memberships = [membership for course in courses for membership in course["memberships"]]
    source_bytes = source_report_path.read_bytes()
    snapshot = {
        "metadata": {
            "schema"            : SNAPSHOT_SCHEMA,
            "academicYear"      : academic_year,
            "normalizedAt"      : datetime.now(timezone.utc).isoformat(),
            "website"           : "https://edu.epfl.ch/coursebook/en",
            "sourceMode"        : "cached_integrity_report",
            "sourceReport"      : str(source_report_path),
            "sourceGeneratedAt" : report.get("metadata", {}).get("generated_at"),
            "sourceSha256"      : hashlib.sha256(source_bytes).hexdigest(),
            "semesterMapping"   : "BA1-6|MA1-4; Master Project autumn=MA3; Master Project spring=MA4",
        },
        "courses": courses,
    }
    snapshot["summary"] = build_summary(courses, memberships)
    return snapshot

# Public Function: Aggregate coverage and evidence statistics for provenance.
def build_summary(courses: list[dict], memberships: list[dict]) -> dict:
    mappable_placements = sum(
        1 for entry in memberships for web_entry in entry["webEntries"] if web_entry["semester"]
    )
    placed_memberships = sum(any(entry["semester"] for entry in membership["webEntries"])
                             for membership in memberships)
    return {
        "courses"                 : len(courses),
        "graphMemberships"        : len(memberships),
        "matchedExactLevel"       : sum(m["match"] == "exact_level" for m in memberships),
        "matchedNameOnly"         : sum(m["match"] == "name_only" for m in memberships),
        "webMissing"              : sum(m["match"] == "none" for m in memberships),
        "membershipsWithSemester" : placed_memberships,
        "webButtonRows"           : sum(len(m["webEntries"]) for m in memberships),
        "mappablePlacements"      : mappable_placements,
        "websiteOnlyButtons"      : sum(len(course["websiteOnly"]) for course in courses),
        "fetchErrors"             : sum(bool(course["fetchError"]) for course in courses),
        "missingSections"         : sum(course["sectionMissing"] for course in courses),
        "parseWarnings"           : sum(len(course["parseWarnings"]) for course in courses),
    }

# Public Function: Load the existing integrity checker as a module rather than
# copying its SQL and HTML parser permanently into a second script.
def load_checker(repo_root: Path):
    checker_path = repo_root / "scripts" / "integrity_checks" / "data" / "studyplan" / CHECKER_NAME
    spec = importlib.util.spec_from_file_location("course_studyplan_integrity_checker", checker_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load study-plan checker at {checker_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

# Public Function: Perform a fresh read-only database and website scrape, with
# the integrity checker providing the page fetching and HTML parsing routines.
def scrape_live(repo_root: Path, config_path: Path, schema: str,
                academic_year: str, delay: float, course_id: str | None) -> tuple[dict, Path]:
    import requests
    from graphdb.client import Environments
    from graphdb.domain.models.mdl_config import GraphDBConfig
    from graphregistry.adapters.persistence.mysql.databaseclient import MySQLDatabaseClient

    # Read graph memberships, then fetch each course page with the checker's transport logic.
    checker = load_checker(repo_root)
    db_config = GraphDBConfig.from_file(str(config_path))
    db = MySQLDatabaseClient(Environments(config=db_config))
    rows = checker.load_db_rows(db, "coresrv", schema, academic_year)
    grouped = checker.group_db_rows(rows)
    session = requests.Session()
    session.headers.update({"User-Agent": "GraphRegistry-StudyPlanPlacementExport/1.0"})
    results = []
    for course in grouped.values():
        if course_id and course.course_id.casefold() != course_id.casefold():
            continue
        page = checker.fetch_course_studyplans(course.course_url, session, 20)
        course.web_studyplans = page.studyplans
        course.advertised_years = page.advertised_years
        course.parse_warnings = page.parse_warnings
        course.fetch_error = page.fetch_error
        course.studyplan_section_missing = page.section_missing
        results.append(checker.result_to_dict(course, []))
        if delay > 0:
            import time
            time.sleep(delay)
    report = {
        "metadata" : {"generated_at": datetime.now(timezone.utc).isoformat(), "year": academic_year},
        "courses"  : results,
    }
    return report, config_path

# Public Function: Parse the CLI, normalize a cached report or scrape live, and
# atomically write the immutable snapshot and its summary statistics.
def main() -> None:
    repo_root = Path(__file__).resolve().parents[4]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-report",
                        type    = Path,
                        default = None,
                        help    = "Existing integrity-report JSON to normalize without network access")
    parser.add_argument("--schema",
                        default = "graph_registry",
                        help    = "Registry schema to inspect in live mode; read-only")
    parser.add_argument("--config",
                        type    = Path,
                        default = repo_root / "config" / "environment" / "config_graphdb.yml",
                        help    = "GraphDB YAML configuration used only in live mode")
    parser.add_argument("--year", default="2026-2027", help="Target academic-year suffix")
    parser.add_argument("--delay",
                        type    = float,
                        default = 0.5,
                        help    = "Delay between live course-page requests in seconds")
    parser.add_argument("--course", default=None, help="Optional single-course live-scrape pilot")
    parser.add_argument("--output", type=Path, required=True, help="Snapshot JSON destination")
    args = parser.parse_args()

    # Reuse immutable cached evidence when supplied, otherwise create a fresh scrape.
    if args.from_report:
        report = json.loads(args.from_report.read_text())
        snapshot = normalize_report(report, args.year, args.from_report)
    else:
        report, config_path = scrape_live(repo_root, args.config, args.schema, args.year, args.delay, args.course)
        temporary_report = args.output.with_suffix(".raw_report.json")
        temporary_report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        snapshot = normalize_report(report, args.year, temporary_report)
        snapshot["metadata"]["sourceMode"] = "live_coursebook_scrape"
        snapshot["metadata"]["sourceConfig"] = str(config_path)

    # Write atomically so interrupted refreshes cannot replace a valid snapshot.
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = args.output.with_suffix(".tmp")
    payload = json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n"
    temporary_path.write_text(payload)
    temporary_path.replace(args.output)
    print(json.dumps(snapshot["summary"], indent=2))
    print(f"Snapshot: {args.output}")

# Execute the producer when the module is invoked as a CLI script.
if __name__ == "__main__":
    main()
