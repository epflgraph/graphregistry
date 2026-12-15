# graphregistry/scripts/integrity_checks/data/studyplan/check_course_studyplans.py
# Compare Course-to-StudyPlan memberships in graph_registry with the programs shown on each
# public edu.epfl.ch course page. The checker only reads MySQL, saves progress to JSON after
# every course, and can print a saved report without accessing either external system.
from __future__ import annotations
import argparse
import json
import re
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo
import requests
from rich.console import Console
from rich.table import Table
try:
    from graphdb.client import Environments
    from graphdb.domain.models.mdl_config import GraphDBConfig
    from graphregistry.adapters.persistence.mysql.databaseclient import MySQLDatabaseClient
    from graphregistry.application.ports.repositories.prt_databaseclient import DatabaseClient
except ImportError as exc:
    raise SystemExit(
        "This script requires the graphdb-client and graphregistry packages. "
        "Activate the project virtual environment and try again."
    ) from exc

# Resolve paths independently of the caller's working directory and initialize terminal output.
# Output and academic-year timestamps use EPFL-local time rather than appearing one or two hours
# behind after a UTC filename is interpreted alongside local filesystem timestamps.
ROOT_FOLDER = Path(__file__).resolve().parents[4]
LOCAL_TIMEZONE = ZoneInfo("Europe/Zurich")
console = Console()

# The official site uses these structures for course-page program memberships and academic years.
# Hors plans marks courses outside study plans and is not a registry StudyPlan relationship.
STUDYPLAN_BUTTON_CLASSES = {"collapse-title", "collapse-title-desktop"}
NON_PROGRAM_NAMES = {"hors plans"}
ACADEMIC_YEAR_RE = re.compile(r"\b\d{4}-\d{4}\b")
ACADEMIC_YEAR_ARG_RE = re.compile(r"^\d{4}-\d{4}$")
SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Store one database membership together with its stable identity and relationship attributes.
# Custom fields describe the course within the study plan and are retained even though the
# course-page comparison only asserts membership, since the website fields have different labels.
@dataclass
#==================#
# Class Definition #
#==================#
class DatabaseStudyPlan:
    studyplan_id: str
    name_en: str
    name_fr: Optional[str]
    url: Optional[str]
    level: Optional[str]
    profile_missing: bool = False
    custom_fields: dict[str, str] = field(default_factory=dict)

# Hold one program button extracted from a course page, including its unmodified detail label
# and parsed year so historical or unexpected page content remains visible in the saved report.
@dataclass(frozen=True)
#==================#
# Class Definition #
#==================#
class WebsiteStudyPlan:
    name: str
    details: str
    academic_year: Optional[str]

# Keep all evidence collected for one course, including transport and parser failures. Keeping
# website entries from other advertised years avoids silently discarding useful mismatch context.
@dataclass
#==================#
# Class Definition #
#==================#
class CourseResult:
    course_id: str
    course_url: Optional[str]
    course_title_en: Optional[str] = None
    course_title_fr: Optional[str] = None
    db_studyplans: list[DatabaseStudyPlan] = field(default_factory=list)
    web_studyplans: list[WebsiteStudyPlan] = field(default_factory=list)
    advertised_years: list[str] = field(default_factory=list)
    parse_warnings: list[str] = field(default_factory=list)
    fetch_error: Optional[str] = None
    studyplan_section_missing: bool = False

# Return all products of an HTTP fetch without using a fragile positional tuple. A failed request
# produces an empty result with fetch_error set, allowing callers to persist the same JSON shape.
@dataclass
#==================#
# Class Definition #
#==================#
class WebPageResult:
    studyplans: list[WebsiteStudyPlan] = field(default_factory=list)
    advertised_years: list[str] = field(default_factory=list)
    parse_warnings: list[str] = field(default_factory=list)
    fetch_error: Optional[str] = None
    section_missing: bool = False

# Parse the official course-page buttons without adding a BeautifulSoup dependency. Only buttons
# carrying both study-plan collapse classes are captured; nested markup is flattened into a
# program name and a detail span while the rest of the course page is ignored.
#==================#
# Class Definition #
#==================#
class StudyPlanHTMLParser(HTMLParser):

    # Public Method: Initialize HTMLParser entity conversion and the per-button capture state.
    # Completed memberships, parser warnings, and section presence accumulate on the instance;
    # the fetch operation derives distinct advertised years after the document has been consumed.
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.studyplans: list[WebsiteStudyPlan] = []
        self.parse_warnings: list[str] = []
        self.section_found = False
        self._capture: Optional[dict[str, list[str]]] = None
        self._button_depth = 0
        self._span_depth = 0

    # Public Method: Detect the study-plan container and begin or extend relevant element capture.
    # Text outside the nested span forms the program name, while text inside it forms details.
    def handle_starttag(self, tag: str, attrs: list[tuple[str, Optional[str]]]) -> None:
        # Record section presence independently of whether the course currently has any programs.
        classes = set((dict(attrs).get("class") or "").split())
        if tag == "div" and "study-plans" in classes:
            self.section_found = True

        # Start a capture only for the program buttons, or track nested buttons defensively.
        if tag == "button":
            if self._capture is not None:
                self._button_depth += 1
            elif STUDYPLAN_BUTTON_CLASSES.issubset(classes):
                self._capture = {"program": [], "details": []}
                self._button_depth = 1
                self._span_depth = 0

        # Route nested-span text to the details and preserve boundaries introduced by layout tags.
        if self._capture is None:
            return
        if tag == "span":
            self._span_depth += 1
        if tag in {"br", "div", "li", "p"}:
            target = "details" if self._span_depth else "program"
            self._capture[target].append(" ")

    # Public Method: Append character data to the active part of the current program button.
    # HTMLParser has already converted entities, so names retain their displayed accented text.
    def handle_data(self, data: str) -> None:
        if self._capture is None:
            return
        target = "details" if self._span_depth else "program"
        self._capture[target].append(data)

    # Public Method: Close nested capture scopes and emit each complete website membership.
    # Empty buttons are reported as parser warnings rather than converted into false memberships.
    def handle_endtag(self, tag: str) -> None:
        if self._capture is None:
            return
        if tag == "span":
            self._span_depth = max(0, self._span_depth - 1)
            return
        if tag != "button":
            return

        # Only the outermost program button completes a membership.
        self._button_depth -= 1
        if self._button_depth:
            return

        # Normalize both fragments and recover program names split across the button's detail span.
        # The site renders suffixes after a comma before the year, as in "Robotics<br><span>Control
        # and Intelligent Systems 2026-2027...". Actual details begin at the academic year.
        program_name = normalize_name(self._capture["program"], casefold=False)
        details = normalize_name(self._capture["details"], casefold=False)
        year_match = ACADEMIC_YEAR_RE.search(details)
        if year_match:
            continuation = details[:year_match.start()].strip()
            if continuation:
                separator = ", " if program_name else ""
                program_name = normalize_name(
                    f"{program_name}{separator}{continuation}",
                    casefold=False,
                )
            details = normalize_name(details[year_match.start():], casefold=False)
        if program_name:
            self.studyplans.append(
                WebsiteStudyPlan(
                    name          = program_name,
                    details       = details,
                    academic_year = year_match.group(0) if year_match else None,
                )
            )
        else:
            self.parse_warnings.append("Ignored a study-plan button with no readable program name.")
        if program_name and not ACADEMIC_YEAR_RE.search(details):
            self.parse_warnings.append(
                f"No academic year found in the study-plan details for '{program_name}'."
            )
        self._capture = None
        self._span_depth = 0

# Public Function: Collapse layout whitespace and optionally case-fold text for comparisons.
# Display values retain their original capitalization, while comparison keys are case-insensitive.
def normalize_name(parts: list[str] | str, *, casefold: bool = True) -> str:
    text = parts if isinstance(parts, str) else "".join(parts)
    normalized = " ".join(text.split()).strip()
    return normalized.casefold() if casefold else normalized

# Public Function: Return the academic year most likely shown by the live site at execution time.
# EPFL academic years begin in September; callers can always override this inferred default.
def default_academic_year() -> str:
    today = datetime.now(LOCAL_TIMEZONE)
    start_year = today.year if today.month >= 9 else today.year - 1
    return f"{start_year}-{start_year + 1}"

# Public Function: Validate academic-year CLI values before they participate in SQL filtering.
def academic_year_argument(value: str) -> str:
    if not ACADEMIC_YEAR_ARG_RE.fullmatch(value):
        raise argparse.ArgumentTypeError("Expected an academic year such as 2026-2027.")
    return value

# Public Function: Restrict schema CLI values to plain MySQL identifiers before SQL interpolation.
# SQL bind parameters cannot represent identifiers, so rejecting all other input prevents injection.
def sql_identifier_argument(value: str) -> str:
    if not SQL_IDENTIFIER_RE.fullmatch(value):
        raise argparse.ArgumentTypeError("Expected a plain SQL schema identifier.")
    return value

# Public Function: Load current Course-to-StudyPlan relationships and all their custom fields.
# Page profiles provide course URLs and study-plan display metadata; a one-to-many custom-field
# join intentionally returns several rows per membership for later in-memory consolidation.
def load_db_rows(
    db: DatabaseClient,
    engine_name: str,
    schema_name: str,
    academic_year: str,
) -> list[dict[str, Any]]:
    # Read names from PageProfile and the authoritative English level from StudyPlan custom fields.
    # Keep level-less rows visible so missing metadata becomes an integrity issue instead of
    # silently dropping a course membership. Match ID year suffixes without pattern interpolation.
    sql = f"""
        SELECT e.from_object_id AS course_id,
               c.external_url_en AS course_url,
               c.name_en_value AS course_title_en,
               c.name_fr_value AS course_title_fr,
               e.to_object_id AS studyplan_id,
               COALESCE(sp.name_en_value, n.object_title, e.to_object_id) AS studyplan_name_en,
               sp.name_fr_value AS studyplan_name_fr,
               sp.external_url_en AS studyplan_url,
               lvl.field_value AS studyplan_level,
               sp.object_id IS NULL AS studyplan_profile_missing,
               rcf.field_name,
               rcf.field_value
          FROM {schema_name}.Edges_N_Object_N_Object_T_ChildToParent e
     LEFT JOIN {schema_name}.Data_N_Object_T_PageProfile c
            ON c.object_type = e.from_object_type
           AND c.object_id = e.from_object_id
           AND c.record_deleted = 0
     LEFT JOIN {schema_name}.Data_N_Object_T_PageProfile sp
            ON sp.object_type = e.to_object_type
           AND sp.object_id = e.to_object_id
           AND sp.record_deleted = 0
     LEFT JOIN {schema_name}.Nodes_N_Object n
            ON n.object_type = e.to_object_type
           AND n.object_id = e.to_object_id
           AND n.record_deleted = 0
     LEFT JOIN {schema_name}.Data_N_Object_T_CustomFields lvl
            ON lvl.object_type = e.to_object_type
           AND lvl.object_id = e.to_object_id
           AND lvl.field_language = 'en'
           AND lvl.field_name = 'level'
           AND lvl.record_deleted = 0
     LEFT JOIN {schema_name}.Data_N_Object_N_Object_T_CustomFields rcf
            ON rcf.from_object_type = e.from_object_type
           AND rcf.from_object_id = e.from_object_id
           AND rcf.to_object_type = e.to_object_type
           AND rcf.to_object_id = e.to_object_id
           AND rcf.context = e.context
           AND rcf.record_deleted = 0
         WHERE e.from_object_type = 'Course'
           AND e.to_object_type = 'StudyPlan'
           AND e.context = 'coursebook'
           AND e.record_deleted = 0
           AND RIGHT(e.to_object_id, CHAR_LENGTH(:academic_year)) = :academic_year
      ORDER BY e.from_object_id, e.to_object_id, rcf.field_name
    """
    rows = db.execute_query(
        engine_name = engine_name,
        query       = sql,
        params      = {"academic_year": academic_year},
    )
    return [
        {
            "course_id"                : course_id,
            "course_url"               : course_url,
            "course_title_en"          : course_title_en,
            "course_title_fr"          : course_title_fr,
            "studyplan_id"             : studyplan_id,
            "studyplan_name_en"        : studyplan_name_en,
            "studyplan_name_fr"        : studyplan_name_fr,
            "studyplan_url"            : studyplan_url,
            "studyplan_level"          : studyplan_level,
            "studyplan_profile_missing": bool(profile_missing),
            "field_name"               : field_name,
            "field_value"              : field_value,
        }
        for (
            course_id,
            course_url,
            course_title_en,
            course_title_fr,
            studyplan_id,
            studyplan_name_en,
            studyplan_name_fr,
            studyplan_url,
            studyplan_level,
            profile_missing,
            field_name,
            field_value,
        ) in rows
    ]

# Public Function: Consolidate relationship rows into one result per course and membership.
# The index prevents duplicate assignments when the custom-field join emits multiple rows.
def group_db_rows(rows: list[dict[str, Any]]) -> dict[str, CourseResult]:
    courses: dict[str, CourseResult] = {}
    membership_index: dict[tuple[str, str], DatabaseStudyPlan] = {}
    for row in rows:
        # Create each course once and retain its public URL for the subsequent website request.
        course_id = row["course_id"]
        if course_id not in courses:
            courses[course_id] = CourseResult(
                course_id       = course_id,
                course_url      = row["course_url"],
                course_title_en = row["course_title_en"],
                course_title_fr = row["course_title_fr"],
            )

        # Reuse a membership across custom-field rows so relationship metadata is not duplicated.
        key = (course_id, row["studyplan_id"])
        if key not in membership_index:
            membership = DatabaseStudyPlan(
                studyplan_id    = row["studyplan_id"],
                name_en         = row["studyplan_name_en"],
                name_fr         = row["studyplan_name_fr"],
                url             = row["studyplan_url"],
                level           = row["studyplan_level"],
                profile_missing = row["studyplan_profile_missing"],
            )
            membership_index[key] = membership
            courses[course_id].db_studyplans.append(membership)

        # Preserve populated relationship fields for diagnosis without using them as web identifiers.
        if row["field_name"] is not None:
            membership_index[key].custom_fields[row["field_name"]] = row["field_value"]
    return courses

# Public Function: Fetch and parse all study-plan memberships displayed on one course page.
# HTTP failures are returned as data instead of raised so the overall integrity run can continue.
def fetch_course_studyplans(
    url: str,
    session: requests.Session,
    timeout: int,
) -> WebPageResult:
    # Fetch one public page and convert transport failures into a course-local error.
    try:
        response = session.get(url, timeout=timeout)
        response.raise_for_status()
    except requests.RequestException as exc:
        return WebPageResult(fetch_error=f"HTTP error: {exc}")

    # Parse the successful response and retain every advertised year for mismatch diagnostics.
    parser = StudyPlanHTMLParser()
    parser.feed(response.text)
    parser.close()
    advertised_years = sorted(
        {plan.academic_year for plan in parser.studyplans if plan.academic_year is not None}
    )
    if parser._capture is not None:
        parser.parse_warnings.append("The final study-plan button was not closed in the HTML.")
    return WebPageResult(
        studyplans       = parser.studyplans,
        advertised_years = advertised_years,
        parse_warnings   = parser.parse_warnings,
        section_missing  = not parser.section_found,
    )

# Internal Function: Construct one consistently shaped JSON and terminal issue record.
def make_issue(
    course_id: str,
    level: str,
    message: str,
    *,
    studyplan_id: str = "-",
    program_name: str = "-",
) -> dict[str, str]:
    return {
        "course_id"   : course_id,
        "studyplan_id": studyplan_id,
        "program_name": program_name,
        "level"       : level,
        "message"     : message,
    }

# Public Function: Translate a website detail label into the level stored for its StudyPlan.
# The official page uses Bachelor semesters 1-2 for Propedeutics & MAN and later semesters for
# Bachelor Cycle; suffixes such as 5b are normalized to their numeric semester before mapping.
# Master semester, Master Project, and internship Admission variants normalize to Master Cycle;
# generic semester labels carry no reliable level and deliberately return None.
def website_level(details: str) -> Optional[str]:
    without_year = ACADEMIC_YEAR_RE.sub("", details)
    bachelor_match = re.search(
        r"\bBachelor\s+semester\s+(\d+)[a-z]?\b",
        without_year,
        flags=re.IGNORECASE,
    )
    if bachelor_match:
        semester = int(bachelor_match.group(1))
        return "Propedeutics & MAN" if semester <= 2 else "Bachelor Cycle"
    if re.search(r"\bMaster\s+semester\s+\d+[a-z]?\b", without_year, flags=re.IGNORECASE):
        return "Master Cycle"
    if re.search(r"\bMaster\s+Project\b", without_year, flags=re.IGNORECASE):
        return "Master Cycle"
    if re.search(r"\bAdmission\s+(?:autumn|spring)\b", without_year, flags=re.IGNORECASE):
        return "Master Cycle"
    if re.search(r"\bDoctoral\s+School\b", without_year, flags=re.IGNORECASE):
        return "Doctoral School"
    return None

# Internal Function: Build the common comparison key from an English name and website details.
# A None level is a wildcard only after exact name-and-level matches have been exhausted.
def website_membership_key(name: str, details: str) -> tuple[str, Optional[str]]:
    level = website_level(details)
    return normalize_name(name), normalize_name(level) if level else None

# Public Function: Deduplicate repeated semester buttons into distinct website memberships.
def website_membership_keys(
    studyplans: list[WebsiteStudyPlan],
    academic_year: str,
) -> set[tuple[str, Optional[str]]]:
    return {
        website_membership_key(plan.name, plan.details)
        for plan in studyplans
        if plan.academic_year == academic_year
        and normalize_name(plan.name) not in NON_PROGRAM_NAMES
    }

# Public Function: Deduplicate website memberships from their saved JSON representation.
def website_membership_keys_from_dicts(
    course_data: dict[str, Any],
    academic_year: str,
) -> set[tuple[str, Optional[str]]]:
    return {
        website_membership_key(plan["name"], plan["details"])
        for plan in course_data.get("web_studyplans", [])
        if plan.get("academic_year") == academic_year
        and normalize_name(plan["name"]) not in NON_PROGRAM_NAMES
    }

# Public Function: Compare distinct database memberships with level-aware website memberships.
# Exact name-and-level pairs match first, followed by generic website entries with no explicit
# level. One-to-one consumption prevents repeated semester buttons from creating false extras.
def verify_course(result: CourseResult, academic_year: str) -> list[dict[str, str]]:
    issues: list[dict[str, str]] = []

    # Surface parser anomalies even when the remaining buttons can still be compared successfully.
    for warning in result.parse_warnings:
        issues.append(make_issue(result.course_id, "warning", warning))

    # Restrict comparison to the selected year and retain details for each distinct website key.
    web_plans = [
        plan
        for plan in result.web_studyplans
        if plan.academic_year == academic_year
        and normalize_name(plan.name) not in NON_PROGRAM_NAMES
    ]
    web_keys = website_membership_keys(result.web_studyplans, academic_year)
    web_names: dict[tuple[str, Optional[str]], str] = {}
    web_details: dict[tuple[str, Optional[str]], list[str]] = defaultdict(list)
    for plan in web_plans:
        key = website_membership_key(plan.name, plan.details)
        web_names.setdefault(key, plan.name)
        web_details[key].append(plan.details)
    if not web_plans and result.advertised_years and academic_year not in result.advertised_years:
        advertised = ", ".join(result.advertised_years)
        issues.append(
            make_issue(
                result.course_id,
                "warning",
                f"Requested year {academic_year} is absent from the course page; "
                f"advertised year(s): {advertised}.",
            )
        )

    # Compute stable database keys once; a missing level remains matchable by name but is reported.
    database_keys = {
        id(plan): (
            normalize_name(plan.name_en),
            normalize_name(plan.level) if plan.level else None,
        )
        for plan in result.db_studyplans
    }
    unmatched_web = set(web_keys)
    matched_database: set[int] = set()
    matched_pairs: list[tuple[DatabaseStudyPlan, tuple[str, Optional[str]]]] = []

    # Prefer exact levels so Bachelor Master and Propedeutics memberships cannot steal each other.
    for plan in result.db_studyplans:
        key = database_keys[id(plan)]
        if key[1] is not None and key in unmatched_web:
            unmatched_web.remove(key)
            matched_database.add(id(plan))
            matched_pairs.append((plan, key))

    # Match remaining plans to generic labels, or to one unambiguous name when DB level is absent.
    for plan in result.db_studyplans:
        if id(plan) in matched_database:
            continue
        name_key, level_key = database_keys[id(plan)]
        if level_key is not None:
            candidates = [(name_key, None)] if (name_key, None) in unmatched_web else []
        else:
            candidates = sorted(
                (key for key in unmatched_web if key[0] == name_key),
                key=lambda key: key[1] or "",
            )
            if len(candidates) != 1:
                continue
        if not candidates:
            continue
        key = candidates[0]
        unmatched_web.remove(key)
        matched_database.add(id(plan))
        matched_pairs.append((plan, key))

    # Report every successful level-aware match with its stable database identity and level.
    for plan, _ in matched_pairs:
        level_label = plan.level or "database level missing"
        issues.append(
            make_issue(
                result.course_id,
                "ok",
                f"Matched study plan '{plan.name_en}' [{level_label}] ({plan.studyplan_id}).",
                studyplan_id = plan.studyplan_id,
                program_name = plan.name_en,
            )
        )

    # Report only database relationships with no consumable website membership in this year.
    for plan in result.db_studyplans:
        if id(plan) not in matched_database:
            level_label = plan.level or "database level missing"
            issues.append(
                make_issue(
                    result.course_id,
                    "error",
                    f"Database study plan missing from website year {academic_year}: "
                    f"{plan.name_en} [{level_label}] ({plan.studyplan_id}).",
                    studyplan_id = plan.studyplan_id,
                    program_name = plan.name_en,
                )
            )

    # Report distinct website extras, retaining every semester label as evidence for that key.
    for key in sorted(unmatched_web, key=lambda item: (item[0], item[1] or "")):
        details = "; ".join(dict.fromkeys(web_details[key]))
        level_label = website_level(web_details[key][0]) or "website level not explicit"
        program_name = web_names[key]
        issues.append(
            make_issue(
                result.course_id,
                "warning",
                f"Website study plan missing in database year {academic_year}: "
                f"{program_name} [{level_label}]; website entries: {details}.",
                program_name = program_name,
            )
        )

    # Missing profile and level metadata are independent database defects requiring investigation.
    for plan in result.db_studyplans:
        if plan.profile_missing:
            issues.append(
                make_issue(
                    result.course_id,
                    "error",
                    f"Study-plan PageProfile is missing or deleted for {plan.studyplan_id}.",
                    studyplan_id = plan.studyplan_id,
                    program_name = plan.name_en,
                )
            )
        if not plan.level:
            issues.append(
                make_issue(
                    result.course_id,
                    "error",
                    f"English StudyPlan level metadata is missing for {plan.studyplan_id}.",
                    studyplan_id = plan.studyplan_id,
                    program_name = plan.name_en,
                )
            )

    # Add a successful list result only after every distinct DB and website membership is paired.
    if len(matched_database) == len(result.db_studyplans) and not unmatched_web:
        issues.append(
            make_issue(
                result.course_id,
                "ok",
                f"Study-plan list is consistent for {academic_year}: "
                f"{len(result.db_studyplans)} database = {len(web_keys)} distinct website.",
            )
        )
    return issues

# Public Function: Convert one result and its issues into stable JSON-serializable evidence.
def result_to_dict(result: CourseResult, issues: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "course_id"                : result.course_id,
        "course_url"               : result.course_url,
        "course_title_en"          : result.course_title_en,
        "course_title_fr"          : result.course_title_fr,
        "db_studyplans"            : [
            {
                "studyplan_id"   : plan.studyplan_id,
                "name_en"        : plan.name_en,
                "name_fr"        : plan.name_fr,
                "url"            : plan.url,
                "level"          : plan.level,
                "profile_missing": plan.profile_missing,
                "custom_fields"  : plan.custom_fields,
            }
            for plan in result.db_studyplans
        ],
        "web_studyplans"           : [
            {
                "name"         : plan.name,
                "details"      : plan.details,
                "academic_year": plan.academic_year,
            }
            for plan in result.web_studyplans
        ],
        "advertised_years"         : result.advertised_years,
        "parse_warnings"           : result.parse_warnings,
        "fetch_error"              : result.fetch_error,
        "studyplan_section_missing": result.studyplan_section_missing,
        "issues"                   : issues,
    }

# Public Function: Build the complete report and aggregate counts used by saved and live printing.
def build_payload(
    metadata: dict[str, Any],
    courses: list[dict[str, Any]],
    elapsed: float,
    academic_year: str,
) -> dict[str, Any]:
    all_issues = [issue for course in courses for issue in course.get("issues", [])]
    web_assignments = sum(
        len(website_membership_keys_from_dicts(course, academic_year))
        for course in courses
    )
    summary = {
        "courses_checked"            : len(courses),
        "courses_with_problems"      : sum(1 for course in courses if course_has_problems(course)),
        "db_studyplan_assignments"   : sum(len(course.get("db_studyplans", [])) for course in courses),
        "web_studyplan_assignments"  : web_assignments,
        "ok"                         : sum(1 for issue in all_issues if issue.get("level") == "ok"),
        "info"                       : sum(1 for issue in all_issues if issue.get("level") == "info"),
        "warnings"                   : sum(1 for issue in all_issues if issue.get("level") == "warning"),
        "errors"                     : sum(1 for issue in all_issues if issue.get("level") == "error"),
        "fetch_errors"               : sum(1 for course in courses if course.get("fetch_error")),
        "missing_studyplan_sections" : sum(
            1 for course in courses if course.get("studyplan_section_missing")
        ),
        "elapsed_seconds"            : round(elapsed, 3),
    }
    return {
        "metadata": metadata,
        "courses" : courses,
        "summary" : summary,
    }

# Public Function: Atomically persist a report so a failure never destroys earlier course results.
def save_json(payload: dict[str, Any], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = output_path.with_suffix(output_path.suffix + ".tmp")
    with temporary_path.open("w", encoding="utf-8") as output_file:
        json.dump(payload, output_file, indent=2, ensure_ascii=False)
    temporary_path.replace(output_path)

# Public Function: Load an existing report for offline display and summary generation.
def load_json(input_path: Path) -> dict[str, Any]:
    with input_path.open("r", encoding="utf-8") as input_file:
        return json.load(input_file)

# Public Function: Treat warnings and errors as problems while keeping successful courses filterable.
def course_has_problems(course_data: dict[str, Any]) -> bool:
    return any(
        issue.get("level") in {"warning", "error"}
        for issue in course_data.get("issues", [])
    )

# Public Function: Print one saved or freshly checked course with all source counts and issues.
def print_course(course_data: dict[str, Any], index: int, total: int, academic_year: str) -> None:
    console.print()
    console.print(
        f"[{index}/{total}] Checking {course_data['course_id']}: {course_data['course_url']}",
        style="bold blue",
    )
    if (
        course_data.get("course_url")
        and not course_data.get("fetch_error")
        and not course_data.get("studyplan_section_missing")
    ):
        website_count = len(website_membership_keys_from_dicts(course_data, academic_year))
        console.print(
            f"   Website year {academic_year}: {website_count} study plan(s); "
            f"database: {len(course_data.get('db_studyplans', []))} study plan(s)."
        )
    styles = {"ok": "green", "info": "blue", "warning": "yellow", "error": "red"}
    for issue in course_data.get("issues", []):
        console.print(f"   {issue['message']}", style=styles.get(issue.get("level"), "white"))

# Public Function: Render aggregate integrity metrics and the appropriate final diagnosis.
def print_summary_from_payload(
    payload: dict[str, Any],
    *,
    only_problems: bool = False,
) -> None:
    summary = payload.get("summary", {})
    courses = payload.get("courses", [])
    console.print()
    console.rule("[bold cyan]Summary[/bold cyan]")
    title = "Course-study-plan integrity results"
    if only_problems:
        title += " (problem courses only)"
    table = Table(title=title)
    table.add_column("Metric", style="cyan")
    table.add_column("Value", justify="right")
    table.add_row("Courses checked", str(summary.get("courses_checked", len(courses))))
    table.add_row("Courses with problems", str(summary.get("courses_with_problems", 0)))
    table.add_row("DB study-plan assignments", str(summary.get("db_studyplan_assignments", 0)))
    table.add_row("Website study-plan assignments", str(summary.get("web_studyplan_assignments", 0)))
    table.add_row("OK checks", str(summary.get("ok", 0)), style="green")
    table.add_row("Info checks", str(summary.get("info", 0)), style="blue")
    table.add_row("Warnings", str(summary.get("warnings", 0)), style="yellow")
    table.add_row("Errors", str(summary.get("errors", 0)), style="red")
    table.add_row("Fetch errors", str(summary.get("fetch_errors", 0)), style="red")
    table.add_row(
        "Missing study-plan sections",
        str(summary.get("missing_studyplan_sections", 0)),
        style="yellow",
    )
    table.add_row("Elapsed time", f"{summary.get('elapsed_seconds', 0):.1f}s")
    console.print(table)
    if summary.get("errors", 0):
        console.print("Errors require attention; inspect the saved course evidence.", style="bold red")
    elif summary.get("warnings", 0):
        console.print("Warnings found; website-only and parser results need review.", style="bold yellow")
    else:
        console.print("All checks passed.", style="bold green")

# Public Function: Re-print a saved report without reconnecting to MySQL or fetching course pages.
def print_results_from_payload(
    payload: dict[str, Any],
    *,
    only_problems: bool = False,
) -> int:
    metadata = payload.get("metadata", {})
    academic_year = metadata.get("year", "?")
    console.print(f"Re-printing course-study-plan results for year {academic_year}.")
    console.print(f"Engine: {metadata.get('engine', '?')}; schema: {metadata.get('schema', '?')}")
    console.print(f"Generated at: {metadata.get('generated_at', '?')}")
    courses = payload.get("courses", [])
    if only_problems:
        courses = [course for course in courses if course_has_problems(course)]
    total = len(courses)
    for index, course_data in enumerate(courses, start=1):
        print_course(course_data, index, total, academic_year)
    print_summary_from_payload(payload, only_problems=only_problems)
    return 1 if payload.get("summary", {}).get("errors", 0) else 0

# Public Function: Parse checker options, including offline printing and bounded live samples.
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    current_year = default_academic_year()
    parser = argparse.ArgumentParser(
        description=(
            "Compare Course-to-StudyPlan memberships in graph_registry with "
            "the programs listed on public edu.epfl.ch course pages."
        )
    )
    parser.add_argument(
        "--config",
        default = str(ROOT_FOLDER / "config/environment/config_graphdb.yml"),
        help    = "Path to the GraphDB YAML configuration.",
    )
    parser.add_argument(
        "--engine",
        default = "coresrv",
        help    = "Configured GraphDB engine name (default: coresrv).",
    )
    parser.add_argument(
        "--schema",
        type    = sql_identifier_argument,
        default = "graph_registry",
        help    = "Registry schema to inspect read-only (default: graph_registry).",
    )
    parser.add_argument(
        "--year",
        type    = academic_year_argument,
        default = current_year,
        help    = f"Academic-year suffix to compare (default: {current_year}).",
    )
    parser.add_argument(
        "--timeout",
        type    = int,
        default = 20,
        help    = "HTTP request timeout in seconds (default: 20).",
    )
    parser.add_argument(
        "--delay",
        type    = float,
        default = 0.5,
        help    = "Delay between fetched course pages in seconds (default: 0.5).",
    )
    parser.add_argument(
        "--limit",
        type    = int,
        default = None,
        help    = "Only check the first N courses after database ordering.",
    )
    parser.add_argument(
        "--dry-run",
        action = "store_true",
        help   = "Load and save database memberships without fetching website pages.",
    )
    parser.add_argument(
        "--course",
        default = None,
        help    = "Only check the given case-insensitive course ID, for example AR-101.",
    )
    parser.add_argument(
        "--output",
        "-o",
        default = None,
        help    = "JSON output path; relative paths are resolved beside this script.",
    )
    parser.add_argument(
        "--print-from-json",
        "-p",
        default = None,
        metavar = "JSON_PATH",
        help    = "Print saved results without querying MySQL or fetching pages.",
    )
    parser.add_argument(
        "--only-errors",
        "-e",
        action = "store_true",
        help   = "Hide courses that have no warning or error issue.",
    )
    return parser.parse_args(argv)

# Public Function: Resolve output deterministically and use a unique timestamp when none is supplied.
def resolve_output_path(argument: Optional[str], script_dir: Path) -> Path:
    if argument:
        output_path = Path(argument)
    else:
        timestamp = datetime.now(LOCAL_TIMEZONE).strftime("%Y%m%d_%H%M%S")
        output_path = script_dir / f"course_studyplan_check_{timestamp}.json"
    if not output_path.is_absolute():
        output_path = script_dir / output_path
    return output_path

# Public Function: Orchestrate a read-only integrity run, incremental persistence, and reporting.
# Each course is saved immediately after processing so long runs remain useful if interrupted.
def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    script_dir = Path(__file__).resolve().parent
    output_path = resolve_output_path(args.output, script_dir)

    # Handle offline reporting before validating or loading any database configuration.
    if args.print_from_json:
        json_path = Path(args.print_from_json).resolve()
        if not json_path.exists():
            console.print(f"JSON file not found: {json_path}", style="red")
            return 2
        console.print(f"Loading saved results from {json_path}")
        return print_results_from_payload(load_json(json_path), only_problems=args.only_errors)

    # Resolve a caller-supplied relative config path from the repository root.
    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = ROOT_FOLDER / config_path
    console.print(f"Starting course-study-plan integrity check for {args.year}.", style="bold cyan")
    console.print(f"Engine: {args.engine}; schema: {args.schema}")
    console.print(f"GraphDB config: {config_path}")
    console.print(f"JSON output: {output_path}")

    # Load only live relationships for the requested year and consolidate their custom-field rows.
    db_config = GraphDBConfig.from_file(str(config_path))
    db = MySQLDatabaseClient(Environments(config=db_config))
    console.print("Querying MySQL for Course-to-StudyPlan memberships...")
    rows = load_db_rows(db, args.engine, args.schema, args.year)
    courses = group_db_rows(rows)
    console.print(
        f"Loaded {len(courses)} course(s) containing "
        f"{sum(len(course.db_studyplans) for course in courses.values())} membership(s)."
    )
    metadata = {
        "generated_at"       : datetime.now(LOCAL_TIMEZONE).isoformat(),
        "year"               : args.year,
        "engine"             : args.engine,
        "schema"             : args.schema,
        "total_courses_in_db": len(courses),
        "output_path"        : str(output_path),
    }

    # Apply optional course or limit filters before creating the reproducible checked-course list.
    course_list = list(courses.values())
    if args.course:
        course_list = [
            course for course in course_list if course.course_id.casefold() == args.course.casefold()
        ]
        if not course_list:
            console.print(
                f"Course '{args.course}' has no database StudyPlan link for {args.year}.",
                style="yellow",
            )
    elif args.limit is not None:
        if args.limit < 0:
            console.print("--limit must be zero or greater.", style="red")
            return 2
        course_list = course_list[:args.limit]

    # Use one polite HTTP session for every live request; dry-run still creates an empty session.
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": (
                "GraphRegistry-StudyPlanIntegrity/1.0 "
                "(read-only consistency check; contact graph-registry@epfl.ch)"
            )
        }
    )
    saved_courses: list[dict[str, Any]] = []
    start_time = time.time()
    for index, result in enumerate(course_list, start=1):
        issues: list[dict[str, Any]] = []
        fetched_page = False

        # Fetch only courses with a usable URL; database-only dry runs retain no synthetic issues.
        if not result.course_url:
            issues.append(make_issue(result.course_id, "error", "Missing course URL in database."))
        elif not args.dry_run:
            page_result = fetch_course_studyplans(result.course_url, session, args.timeout)
            fetched_page = True
            result.web_studyplans = page_result.studyplans
            result.advertised_years = page_result.advertised_years
            result.parse_warnings = page_result.parse_warnings
            result.fetch_error = page_result.fetch_error
            result.studyplan_section_missing = page_result.section_missing
            if result.fetch_error:
                issues.append(
                    make_issue(
                        result.course_id,
                        "error",
                        f"Could not fetch course page: {result.fetch_error}",
                    )
                )
            elif result.studyplan_section_missing:
                issues.append(
                    make_issue(
                        result.course_id,
                        "error",
                        "No study-plan section found on the course page.",
                    )
                )
            else:
                issues = verify_course(result, args.year)

        # Save every course in JSON even when terminal output hides successful results.
        has_problems = any(issue.get("level") in {"warning", "error"} for issue in issues)
        if not args.only_errors or has_problems:
            console.print()
            console.print(
                f"[{index}/{len(course_list)}] Checking {result.course_id}: {result.course_url}",
                style="bold blue",
            )
            if args.dry_run:
                console.print(
                    f"   Dry run: {len(result.db_studyplans)} database membership(s); "
                    "website fetch skipped.",
                    style="dim",
                )
            elif (
                result.course_url
                and not result.fetch_error
                and not result.studyplan_section_missing
            ):
                website_count = len(website_membership_keys(result.web_studyplans, args.year))
                console.print(
                    f"   Website year {args.year}: {website_count} study plan(s); "
                    f"database: {len(result.db_studyplans)} study plan(s)."
                )
            styles = {"ok": "green", "info": "blue", "warning": "yellow", "error": "red"}
            for issue in issues:
                console.print(
                    f"   {issue['message']}",
                    style=styles.get(issue.get("level"), "white"),
                )

        # Persist current progress after each result, then honor the request delay for live fetches.
        saved_courses.append(result_to_dict(result, issues))
        payload = build_payload(metadata, saved_courses, time.time() - start_time, args.year)
        save_json(payload, output_path)
        if fetched_page and args.delay > 0:
            time.sleep(args.delay)

    # Save the final aggregate, close the HTTP session, and return a shell-friendly status.
    session.close()
    payload = build_payload(metadata, saved_courses, time.time() - start_time, args.year)
    save_json(payload, output_path)
    print_summary_from_payload(payload, only_problems=args.only_errors)
    return 1 if payload["summary"]["errors"] else 0

# Execute only through the command-line entrypoint so parser functions remain import-safe for tests.
if __name__ == "__main__":
    sys.exit(main())
