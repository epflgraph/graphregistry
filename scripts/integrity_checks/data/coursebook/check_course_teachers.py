#!/usr/bin/env python3
"""Cross-check course teachers between GraphRegistry MySQL and edu.epfl.ch.

The script loads course-to-teacher links for a given academic year from
`graphsearch_test.Index_D_Course_L_Person_T_ORG`, fetches each course's
public coursebook page, and verifies that:

1. Every person_id assigned in the DB appears on the coursebook page.
2. The person_id in the DB matches the `people.epfl.ch/<code>` link on the page.
3. The person's name matches the page (robust to first/last-name flips).
4. The overall teacher list is consistent and complete in both directions.

Results are saved to a JSON file after every course is processed, and the same
JSON file can later be re-printed with `--print-from-json`.

Warnings and errors are printed with trace messages, colours and emojis.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import requests
from Levenshtein import ratio as levenshtein_ratio
from rich.console import Console
from rich.table import Table

try:
    from graphdb.client import Environments
    from graphdb.domain.models.mdl_config import GraphDBConfig
    from graphregistry.adapters.persistence.mysql.databaseclient import MySQLDatabaseClient
    from graphregistry.application.ports.repositories.prt_databaseclient import DatabaseClient
except ImportError as exc:
    raise SystemExit(
        "This script requires the graphdb-client package. "
        "Activate the project virtual environment and try again."
    ) from exc


console = Console()

# Find repo's root folder
ROOT_FOLDER = Path(__file__).resolve().parent.parent.parent.parent.parent

# Matches the "Teacher:" / "Teacher(s):" paragraph on edu.epfl.ch course pages.
TEACHER_SECTION_RE = re.compile(
    r"<p>\s*<strong>\s*Teacher(?:\(s\))?\s*:?\s*</strong>\s*(.*?)\s*</p>",
    re.IGNORECASE | re.DOTALL,
)
# Matches each people.epfl.ch link inside the teacher paragraph.
TEACHER_LINK_RE = re.compile(
    r"<a\s+href=['\"]https://people\.epfl\.ch/(\d+)\?lang=en['\"]>([^<]+)</a>",
    re.IGNORECASE,
)

VACANT_PLACEHOLDERS = {". vacat", "vacat", "n/a", "unknown", "to be announced", "tba"}

DEFAULT_OUTPUT_FILENAME = "course_teacher_check.json"


def default_output_filename() -> str:
    """Return a timestamped default filename so runs never clobber each other."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    return f"course_teacher_check_{timestamp}.json"


@dataclass(frozen=True)
class Teacher:
    """A teacher as seen on a coursebook page."""

    person_id: str
    name: str


@dataclass
class CourseResult:
    """Aggregated verification result for one course."""

    course_id: str
    course_url: str
    db_teachers: list[dict] = field(default_factory=list)
    web_teachers: list[Teacher] = field(default_factory=list)
    fetch_error: Optional[str] = None
    teacher_section_missing: bool = False

    def db_ids(self) -> set[str]:
        return {str(t["person_id"]) for t in self.db_teachers}

    def web_ids(self) -> set[str]:
        return {t.person_id for t in self.web_teachers}

    def web_by_id(self, person_id: str) -> Optional[Teacher]:
        for t in self.web_teachers:
            if t.person_id == person_id:
                return t
        return None


def normalize_name(name: str) -> str:
    """Lowercase, remove dots, collapse whitespace."""
    return " ".join(name.lower().replace(".", " ").split()).strip()


def is_vacant(name: str) -> bool:
    """Return True if the DB name is a placeholder for a vacant position."""
    return normalize_name(name) in VACANT_PLACEHOLDERS


def name_similarity(db_name: str, web_name: str) -> float:
    """Similarity score robust to first/last-name order swaps and accents."""
    db_norm = normalize_name(db_name)
    web_norm = normalize_name(web_name)

    if not db_norm or not web_norm:
        return 0.0

    lev = levenshtein_ratio(db_norm, web_norm)

    db_tokens = set(db_norm.split())
    web_tokens = set(web_norm.split())
    if not db_tokens or not web_tokens:
        return 0.0

    intersection = db_tokens & web_tokens
    union = db_tokens | web_tokens
    jaccard = len(intersection) / len(union)
    coverage = len(intersection) / max(len(web_tokens), 1)

    # Return the most optimistic indicator: full-string similarity or token overlap.
    return max(lev, jaccard, coverage)


def load_db_rows(
    db: DatabaseClient,
    engine_name: str,
    academic_year: str,
) -> list[dict]:
    """Load course-teacher rows from graphsearch_test."""
    sql = """
        SELECT i.doc_id AS course_id,
               i.link_id AS person_id,
               c.external_url_en AS course_url,
               p.name_en_value AS person_name,
               i.latest_teaching_assignment_year
          FROM graphsearch_test.Index_D_Course_L_Person_T_ORG i
    INNER JOIN graphsearch_test.Data_N_Object_T_PageProfile p
            ON (i.link_type, i.link_id) = (p.object_type, p.object_id)
    INNER JOIN graphsearch_test.Data_N_Object_T_PageProfile c
            ON (i.doc_type, i.doc_id) = (c.object_type, c.object_id)
         WHERE i.latest_teaching_assignment_year = :year
      ORDER BY i.doc_id, p.name_en_value
    """
    rows = db.execute_query(engine_name=engine_name, query=sql, params={"year": academic_year})
    return [
        {
            "course_id": course_id,
            "person_id": str(person_id),
            "course_url": course_url,
            "person_name": person_name,
            "academic_year": academic_year,
        }
        for course_id, person_id, course_url, person_name, academic_year in rows
    ]


def fetch_course_teachers(
    url: str,
    session: requests.Session,
    timeout: int,
) -> tuple[Optional[list[Teacher]], Optional[str], bool]:
    """Fetch a coursebook page and parse its teacher list.

    Returns (teachers, fetch_error, section_missing).
    """
    try:
        resp = session.get(url, timeout=timeout)
        resp.raise_for_status()
    except requests.RequestException as exc:
        return None, f"HTTP error: {exc}", False

    html = resp.text
    match = TEACHER_SECTION_RE.search(html)
    if not match:
        return [], None, True

    section = match.group(1)
    teachers = [
        Teacher(person_id=person_id, name=name.strip())
        for person_id, name in TEACHER_LINK_RE.findall(section)
    ]
    return teachers, None, False


def verify_course(result: CourseResult, name_threshold: float) -> list[dict]:
    """Verify one course and return a list of issue records."""
    issues: list[dict] = []
    web_ids = result.web_ids()
    db_ids = result.db_ids()

    # 1. DB teachers missing on the website.
    for db_teacher in result.db_teachers:
        person_id = db_teacher["person_id"]
        person_name = db_teacher["person_name"]

        if is_vacant(person_name):
            issues.append(
                {
                    "course_id": result.course_id,
                    "person_id": person_id,
                    "name": person_name,
                    "level": "info",
                    "message": (
                        f"🪑 Vacant placeholder '{person_name}' in DB; not expected on website"
                    ),
                }
            )
            continue

        web_teacher = result.web_by_id(person_id)
        if web_teacher is None:
            issues.append(
                {
                    "course_id": result.course_id,
                    "person_id": person_id,
                    "name": person_name,
                    "level": "error",
                    "message": (
                        f"🚨 DB teacher MISSING on website: {person_name} "
                        f"(person_id={person_id})"
                    ),
                }
            )
            continue

        sim = name_similarity(person_name, web_teacher.name)
        if sim < name_threshold:
            issues.append(
                {
                    "course_id": result.course_id,
                    "person_id": person_id,
                    "name": person_name,
                    "level": "error" if sim < 0.3 else "warning",
                    "message": (
                        f"⚠️  Name mismatch for person_id={person_id}: "
                        f"DB='{person_name}' vs web='{web_teacher.name}' "
                        f"(similarity={sim:.2f})"
                    ),
                }
            )
        else:
            issues.append(
                {
                    "course_id": result.course_id,
                    "person_id": person_id,
                    "name": person_name,
                    "level": "ok",
                    "message": (
                        f"✅ Matched {person_name} (person_id={person_id}) "
                        f"similarity={sim:.2f}"
                    ),
                }
            )

    # 2. Website teachers missing in the DB.
    for web_teacher in result.web_teachers:
        if web_teacher.person_id not in db_ids:
            # Try to match by name before declaring missing, in case the ID changed.
            matched_by_name = any(
                name_similarity(db["person_name"], web_teacher.name) >= name_threshold
                for db in result.db_teachers
            )
            if matched_by_name:
                continue
            issues.append(
                {
                    "course_id": result.course_id,
                    "person_id": web_teacher.person_id,
                    "name": web_teacher.name,
                    "level": "warning",
                    "message": (
                        f"🌐 Website teacher MISSING in DB: {web_teacher.name} "
                        f"(person_id={web_teacher.person_id})"
                    ),
                }
            )

    # 3. List-level consistency summary.
    if not result.teacher_section_missing and not result.fetch_error:
        common_ids = db_ids & web_ids
        if len(common_ids) == len(db_ids) == len(web_ids):
            issues.append(
                {
                    "course_id": result.course_id,
                    "person_id": "-",
                    "name": "-",
                    "level": "ok",
                    "message": (
                        f"📋 Teacher list is consistent: {len(db_ids)} DB = "
                        f"{len(web_ids)} web"
                    ),
                }
            )

    return issues


# -----------------------------------------------------------------------------
# JSON persistence and re-printing
# -----------------------------------------------------------------------------


def result_to_dict(result: CourseResult, issues: list[dict]) -> dict[str, Any]:
    """Convert a CourseResult + its issues to a JSON-serializable dict."""
    return {
        "course_id": result.course_id,
        "course_url": result.course_url,
        "db_teachers": result.db_teachers,
        "web_teachers": [
            {"person_id": t.person_id, "name": t.name} for t in result.web_teachers
        ],
        "fetch_error": result.fetch_error,
        "teacher_section_missing": result.teacher_section_missing,
        "issues": issues,
    }


def build_payload(
    metadata: dict[str, Any],
    courses: list[dict[str, Any]],
    elapsed: float,
) -> dict[str, Any]:
    """Build the full JSON payload."""
    all_issues = [issue for course in courses for issue in course.get("issues", [])]
    summary = {
        "courses_checked": len(courses),
        "db_teacher_assignments": sum(len(c.get("db_teachers", [])) for c in courses),
        "ok": sum(1 for i in all_issues if i.get("level") == "ok"),
        "info": sum(1 for i in all_issues if i.get("level") == "info"),
        "warnings": sum(1 for i in all_issues if i.get("level") == "warning"),
        "errors": sum(1 for i in all_issues if i.get("level") == "error"),
        "fetch_errors": sum(1 for c in courses if c.get("fetch_error")),
        "missing_teacher_sections": sum(
            1 for c in courses if c.get("teacher_section_missing")
        ),
        "elapsed_seconds": round(elapsed, 3),
    }
    return {
        "metadata": metadata,
        "courses": courses,
        "summary": summary,
    }


def save_json(payload: dict[str, Any], output_path: Path) -> None:
    """Atomically write the payload to JSON."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    tmp_path.replace(output_path)


def load_json(input_path: Path) -> dict[str, Any]:
    """Load a previously saved JSON payload."""
    with open(input_path, "r", encoding="utf-8") as f:
        return json.load(f)


def course_has_problems(course_data: dict[str, Any]) -> bool:
    """Return True if the course has any non-OK issue (info, warning or error)."""
    return any(issue.get("level") != "ok" for issue in course_data.get("issues", []))


# Tables that should be soft-deleted when a course page returns 404.
SOFT_DELETE_TABLES = [
    "Data_N_Object_T_CustomFields",
    "Data_N_Object_T_PageProfile",
    "Nodes_N_Object",
]


def is_404_error(course_data: dict[str, Any]) -> bool:
    """Return True if the course page returned a 404."""
    fetch_error = course_data.get("fetch_error") or ""
    return "404" in fetch_error


def sql_escape(value: str) -> str:
    """Escape a string value for use in a single-quoted SQL literal."""
    return value.replace("'", "''")


def generate_404_sql(
    course_data: dict[str, Any],
    *,
    schema: str = "graph_registry",
) -> list[str]:
    """Generate UPDATE statements to soft-delete a 404 course."""
    course_id = course_data.get("course_id", "")
    course_url = course_data.get("course_url", "")
    if not course_id:
        return []

    safe_id = sql_escape(course_id)
    safe_url = sql_escape(course_url)
    lines: list[str] = []
    lines.append(f"-- {safe_id}: {safe_url}")
    for table in SOFT_DELETE_TABLES:
        lines.append(
            f"UPDATE {schema}.{table} "
            f"SET record_deleted = 1 "
            f"WHERE object_type = 'course' AND object_id = '{safe_id}';"
        )
    return lines


MISSING_TEACHER_EDGE_TABLES = [
    "Edges_N_Object_N_Object_T_ChildToParent",
    "Data_N_Object_N_Object_T_CustomFields",
]


def is_missing_on_website_issue(issue: dict[str, Any]) -> bool:
    """Return True if the issue reports a DB teacher missing on the website."""
    return issue.get("level") == "error" and "MISSING on website" in (issue.get("message") or "")


def generate_missing_teacher_sql(
    course_data: dict[str, Any],
    *,
    schema: str = "graph_registry",
) -> list[str]:
    """Generate UPDATE statements to remove edges for DB teachers missing on the website."""
    course_id = course_data.get("course_id", "")
    if not course_id:
        return []

    missing_ids = [
        issue.get("person_id", "")
        for issue in course_data.get("issues", [])
        if is_missing_on_website_issue(issue)
    ]
    if not missing_ids:
        return []

    safe_course_id = sql_escape(course_id)
    pair_list = ", ".join(
        f"('{safe_course_id}', '{sql_escape(str(pid))}')" for pid in missing_ids
    )

    lines: list[str] = []
    lines.append(f"-- {safe_course_id}: DB teachers missing on website")
    for table in MISSING_TEACHER_EDGE_TABLES:
        lines.append(
            f"UPDATE {schema}.{table} "
            f"SET record_deleted = 1 "
            f"WHERE (from_object_type, to_object_type) = ('Course', 'Person') "
            f"AND (from_object_id, to_object_id) IN ({pair_list});"
        )
    return lines


def has_missing_on_website_teacher(course_data: dict[str, Any]) -> bool:
    """Return True if the course has at least one DB teacher missing on the website."""
    return any(is_missing_on_website_issue(issue) for issue in course_data.get("issues", []))


def print_sql_actions(courses: list[dict[str, Any]], *, schema: str = "graph_registry") -> None:
    """Print SQL for all supported actions (404s and missing-teacher edges)."""
    error_courses = [c for c in courses if is_404_error(c)]
    missing_teacher_courses = [c for c in courses if has_missing_on_website_teacher(c)]

    if not error_courses and not missing_teacher_courses:
        console.print("-- No 404 pages or missing-on-website teachers found; no SQL generated.", soft_wrap=True)
        return

    console.print(f"-- Target schema: {schema}", soft_wrap=True)
    console.print()

    # 1. Soft-delete 404 courses.
    if error_courses:
        console.print(f"-- Generated SQL for {len(error_courses)} course(s) that returned 404.", soft_wrap=True)
        console.print()
        for course_data in error_courses:
            for line in generate_404_sql(course_data, schema=schema):
                console.print(line, soft_wrap=True)
            console.print()

    # 2. Remove edges for DB teachers missing on the website.
    if missing_teacher_courses:
        console.print(
            f"-- Generated SQL for {len(missing_teacher_courses)} course(s) with DB teachers missing on website.",
            soft_wrap=True,
        )
        console.print()
        for course_data in missing_teacher_courses:
            for line in generate_missing_teacher_sql(course_data, schema=schema):
                console.print(line, soft_wrap=True)
            console.print()


def print_course(course_data: dict[str, Any], idx: int, total: int) -> None:
    """Print one course from its JSON representation (all issues)."""
    console.print()
    console.print(
        f"[{idx}/{total}] 🏫 Checking {course_data['course_id']}: {course_data['course_url']}",
        style="bold blue",
    )

    fetch_error = course_data.get("fetch_error")
    section_missing = course_data.get("teacher_section_missing", False)

    # Only print teacher counts when the page was fetched successfully.
    if not fetch_error and not section_missing and course_data.get("course_url"):
        web_count = len(course_data.get("web_teachers", []))
        db_count = len(course_data.get("db_teachers", []))
        console.print(f"   🌐 Found {web_count} teacher(s) on the page.")
        console.print(f"   🗄️  Found {db_count} teacher(s) in the DB.")

    for issue in course_data.get("issues", []):
        style = {
            "ok": "green",
            "info": "blue",
            "warning": "yellow",
            "error": "red",
        }.get(issue.get("level"), "white")
        console.print(f"   {issue['message']}", style=style)


def print_summary_from_payload(
    payload: dict[str, Any],
    *,
    only_problems: bool = False,
) -> None:
    """Print the summary section from a JSON payload."""
    summary = payload.get("summary", {})
    courses = payload.get("courses", [])

    console.print()
    console.rule("[bold cyan]Summary[/bold cyan]")

    title = "Course-teacher integrity check results"
    if only_problems:
        title += " (problem courses only)"
    table = Table(title=title)
    table.add_column("Metric", style="cyan")
    table.add_column("Value", justify="right")

    table.add_row("Courses checked", str(summary.get("courses_checked", len(courses))))
    table.add_row(
        "DB teacher assignments",
        str(summary.get("db_teacher_assignments", 0)),
    )
    table.add_row("OK checks", str(summary.get("ok", 0)), style="green")
    table.add_row("Info checks", str(summary.get("info", 0)), style="blue")
    table.add_row("Warnings", str(summary.get("warnings", 0)), style="yellow")
    table.add_row("Errors", str(summary.get("errors", 0)), style="red")
    table.add_row("Fetch errors", str(summary.get("fetch_errors", 0)), style="red")
    table.add_row(
        "Missing teacher sections",
        str(summary.get("missing_teacher_sections", 0)),
        style="yellow",
    )
    table.add_row("Elapsed time", f"{summary.get('elapsed_seconds', 0):.1f}s")

    console.print(table)

    if only_problems:
        problem_courses = [c for c in courses if course_has_problems(c)]
        console.print(
            f"\n🎯 Showing only courses with problems ({len(problem_courses)} of "
            f"{len(courses)} course(s)); OK-only courses are hidden.",
            style="bold yellow",
        )

    error_count = summary.get("errors", 0)
    warning_count = summary.get("warnings", 0)
    if error_count > 0:
        console.print(
            f"\n🔥 Found {error_count} error(s) that need attention.",
            style="bold red",
        )
    elif warning_count > 0:
        console.print(
            f"\n⚡ Found {warning_count} warning(s); review recommended.",
            style="bold yellow",
        )
    else:
        console.print("\n🎉 All checks passed.", style="bold green")


def print_results_from_payload(
    payload: dict[str, Any],
    *,
    only_problems: bool = False,
) -> int:
    """Re-print courses and the summary from a JSON payload."""
    metadata = payload.get("metadata", {})
    mode_label = "problem courses" if only_problems else "course-teacher integrity check"
    console.print(
        f"🚀 Re-printing {mode_label} for year {metadata.get('year', '?')}",
        style="bold cyan",
    )
    console.print(f"⚙️  Engine: {metadata.get('engine', '?')}")
    console.print(f"📅 Generated at: {metadata.get('generated_at', '?')}")
    console.print(f"💾 Loaded from: {metadata.get('output_path', '?')}")

    courses = payload.get("courses", [])
    if only_problems:
        courses = [c for c in courses if course_has_problems(c)]

    total = len(courses)
    for idx, course_data in enumerate(courses, start=1):
        print_course(course_data, idx, total)

    print_summary_from_payload(payload, only_problems=only_problems)

    if payload.get("summary", {}).get("errors", 0) > 0:
        return 1
    return 0


# -----------------------------------------------------------------------------
# Main execution
# -----------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description=(
            "Verify that course teachers in graphsearch_test match "
            "the public edu.epfl.ch coursebook pages."
        )
    )
    parser.add_argument(
        "--config",
        default=f"{ROOT_FOLDER}/config/config_db.yaml",
        help="Path to GraphDB config (default: config/config_db.yaml).",
    )
    parser.add_argument(
        "--engine",
        default="xaas_coresrv",
        help="GraphDB engine name to use (default: xaas_coresrv).",
    )
    parser.add_argument(
        "--year",
        default="2025-2026",
        help="Academic year to check (default: 2025-2026).",
    )
    parser.add_argument(
        "--name-threshold",
        type=float,
        default=0.5,
        help="Minimum name-similarity to accept a match (default: 0.5).",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=20,
        help="HTTP request timeout in seconds (default: 20).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.5,
        help="Delay between HTTP requests in seconds (default: 0.5).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Only check the first N courses (useful for testing).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Load DB rows but do not fetch any web pages.",
    )
    parser.add_argument(
        "--course",
        default=None,
        help="Only check the given course_id (e.g. 'ChE-602').",
    )
    parser.add_argument(
        "--output",
        "-o",
        default=None,
        help=(
            "Path to the JSON output file "
            "(default: scripts/data_integrity/course_teacher_check_YYYYMMDD_HHMMSS.json)."
        ),
    )
    parser.add_argument(
        "--print-from-json",
        "-p",
        default=None,
        metavar="JSON_PATH",
        help="Skip the DB/web checks and re-print results from a saved JSON file.",
    )
    parser.add_argument(
        "--only-errors",
        "-e",
        action="store_true",
        help=(
            "Only print courses that have a problem (error, warning or info). "
            "OK-only courses are hidden; problem courses are shown with full context."
        ),
    )
    parser.add_argument(
        "--to-sql",
        action="store_true",
        help=(
            "Print SQL UPDATE statements for cleanup actions: soft-delete "
            "(record_deleted = 1) 404 courses and remove edges for DB teachers "
            "missing on the website. Applies to graph_registry."
        ),
    )
    parser.add_argument(
        "--target-schema",
        default="graph_registry",
        help="Schema name for --to-sql output (default: graph_registry).",
    )
    return parser.parse_args(argv)


def resolve_output_path(args_output: str | None, script_dir: Path) -> Path:
    """Resolve the JSON output path.

    If no path is given, a timestamped filename is used in the script directory
    so consecutive runs do not overwrite each other.
    """
    if args_output:
        output_path = Path(args_output)
    else:
        output_path = script_dir / default_output_filename()
    if not output_path.is_absolute():
        output_path = script_dir / output_path
    return output_path


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    only_problems = args.only_errors

    script_dir = Path(__file__).resolve().parent
    output_path = resolve_output_path(args.output, script_dir)

    # -------------------------------------------------------------------------
    # Re-print mode
    # -------------------------------------------------------------------------
    if args.print_from_json:
        json_path = Path(args.print_from_json).resolve()
        if not json_path.exists():
            console.print(f"🤷 JSON file not found: {json_path}", style="red")
            return 2
        payload = load_json(json_path)

        if args.to_sql:
            console.print(f"-- Source: {json_path}")
            print_sql_actions(payload.get("courses", []), schema=args.target_schema)
            return 0

        console.print(f"📂 Loading results from {json_path}")
        return print_results_from_payload(payload, only_problems=only_problems)

    # -------------------------------------------------------------------------
    # Run mode
    # -------------------------------------------------------------------------
    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = script_dir.parent.parent / config_path

    if args.to_sql:
        console.print(f"-- JSON output will be saved to: {output_path}")
    else:
        console.print(
            f"🚀 Starting course-teacher integrity check for year {args.year}",
            style="bold cyan",
        )
        console.print(f"⚙️  Using engine: {args.engine}")
        console.print(f"📖 Loading GraphDB config from: {config_path}")
        console.print(f"💾 JSON output will be saved to: {output_path}")

    db_config = GraphDBConfig.from_file(str(config_path))
    db = MySQLDatabaseClient(Environments(config=db_config))

    if not args.to_sql:
        console.print("🔍 Querying MySQL for course-teacher assignments...")
    rows = load_db_rows(db, args.engine, args.year)
    if not args.to_sql:
        console.print(f"📊 Loaded {len(rows)} DB rows.")

    if not rows:
        if args.to_sql:
            console.print("-- No rows found for the given year.")
        else:
            console.print("🤷 No rows found for the given year.", style="yellow")
        return 0

    # Group rows by course.
    courses: dict[str, CourseResult] = {}
    for row in rows:
        course_id = row["course_id"]
        if course_id not in courses:
            courses[course_id] = CourseResult(
                course_id=course_id,
                course_url=row["course_url"],
            )
        courses[course_id].db_teachers.append(row)

    metadata = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "year": args.year,
        "engine": args.engine,
        "name_threshold": args.name_threshold,
        "total_db_rows": len(rows),
        "total_courses_in_db": len(courses),
        "output_path": str(output_path),
    }

    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": (
                "GraphRegistry-DataIntegrity/1.0 "
                "(internal consistency check; contact graph-registry@epfl.ch)"
            )
        }
    )

    saved_courses: list[dict[str, Any]] = []

    start_time = time.time()

    course_list = list(courses.values())
    if args.course:
        course_list = [c for c in course_list if c.course_id.lower() == args.course.lower()]
        if not course_list:
            if args.to_sql:
                console.print(f"-- Course '{args.course}' not found in DB for year {args.year}.")
            else:
                console.print(f"🤷 Course '{args.course}' not found in DB for year {args.year}.", style="yellow")
            return 0
        if not args.to_sql:
            console.print(f"🎯 Filtering to course: {args.course}")
    elif args.limit is not None:
        course_list = course_list[: args.limit]
        if not args.to_sql:
            console.print(f"⏱️  Limiting run to the first {len(course_list)} course(s).")

    for idx, result in enumerate(course_list, start=1):
        issues: list[dict] = []

        if not result.course_url:
            issues.append(
                {
                    "course_id": result.course_id,
                    "person_id": "-",
                    "name": "-",
                    "level": "error",
                    "message": "🔥 Missing course URL in DB",
                }
            )
        elif args.dry_run:
            # Dry-run produces no issues; show the skip message unless --to-sql is set.
            if not only_problems and not args.to_sql:
                console.print()
                console.print(
                    f"[{idx}/{len(course_list)}] 🏫 Checking {result.course_id}: {result.course_url}",
                    style="bold blue",
                )
                console.print(
                    f"   🛑 Dry run: skipping web fetch. "
                    f"({len(result.db_teachers)} DB teacher assignment(s))",
                    style="dim",
                )
        else:
            web_teachers, fetch_error, section_missing = fetch_course_teachers(
                result.course_url,
                session,
                args.timeout,
            )
            result.fetch_error = fetch_error
            result.teacher_section_missing = section_missing

            if fetch_error:
                issues.append(
                    {
                        "course_id": result.course_id,
                        "person_id": "-",
                        "name": "-",
                        "level": "error",
                        "message": f"🔥 Could not fetch course page: {fetch_error}",
                    }
                )
            elif section_missing:
                issues.append(
                    {
                        "course_id": result.course_id,
                        "person_id": "-",
                        "name": "-",
                        "level": "error",
                        "message": "⚠️  No 'Teacher:' section found on the coursebook page",
                    }
                )
            else:
                result.web_teachers = web_teachers or []
                issues.extend(verify_course(result, args.name_threshold))

        has_problems = any(issue.get("level") != "ok" for issue in issues)

        # In --only-errors mode, skip courses that are flawless.
        if only_problems and not has_problems:
            course_dict = result_to_dict(result, issues)
            saved_courses.append(course_dict)

            # Save after every course so progress is never lost.
            elapsed = time.time() - start_time
            payload = build_payload(metadata, saved_courses, elapsed)
            save_json(payload, output_path)

            if args.delay > 0:
                time.sleep(args.delay)
            continue

        # --to-sql suppresses normal trace output so the result is a clean SQL dump.
        if not args.to_sql:
            console.print()
            console.print(
                f"[{idx}/{len(course_list)}] 🏫 Checking {result.course_id}: {result.course_url}",
                style="bold blue",
            )

            if not result.course_url:
                pass  # Missing URL error is already in issues.
            elif args.dry_run:
                console.print(
                    f"   🛑 Dry run: skipping web fetch. "
                    f"({len(result.db_teachers)} DB teacher assignment(s))",
                    style="dim",
                )
            elif not result.fetch_error and not result.teacher_section_missing:
                console.print(
                    f"   🌐 Found {len(result.web_teachers)} teacher(s) on the page."
                )
                console.print(
                    f"   🗄️  Found {len(result.db_teachers)} teacher(s) in the DB."
                )

            for issue in issues:
                style = {
                    "ok": "green",
                    "info": "blue",
                    "warning": "yellow",
                    "error": "red",
                }.get(issue["level"], "white")
                console.print(f"   {issue['message']}", style=style)

        course_dict = result_to_dict(result, issues)
        saved_courses.append(course_dict)

        # Save after every course so progress is never lost.
        elapsed = time.time() - start_time
        payload = build_payload(metadata, saved_courses, elapsed)
        save_json(payload, output_path)

        if args.delay > 0:
            time.sleep(args.delay)

    elapsed = time.time() - start_time
    payload = build_payload(metadata, saved_courses, elapsed)
    save_json(payload, output_path)

    if args.to_sql:
        print_sql_actions(payload.get("courses", []), schema=args.target_schema)
        return 0

    # In live mode we already printed each course; just print the summary now.
    print_summary_from_payload(payload, only_problems=only_problems)

    if payload.get("summary", {}).get("errors", 0) > 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
