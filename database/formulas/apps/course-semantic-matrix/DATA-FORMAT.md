# Course semantic matrix data format

## Purpose

The course semantic matrix export powers Raphael's Graph Vibes Course Similarity Matrix app. It is a download-once JSON payload containing course metadata, independent UI-filter dimensions, and directed course-to-course semantic scores.

The canonical application input is `dataset.json`. The optional `dataset.symmetric.json` contains the same metadata plus a mirrored entry for every source-directed edge.

Current dated exports live at:

```text
data/apps/course-semantic-matrix/<YYYY-MM-DD>/dataset.json
data/apps/course-semantic-matrix/<YYYY-MM-DD>/dataset.symmetric.json
```

The application copies or reads `dataset.json`; it does not require the symmetric file.

## Source and build sequence

The SQL formula is `formula.course_semantic_matrix.sql` in this directory. Resolve its schema placeholders as follows:

| Placeholder | Schema |
|---|---|
| `[[registry]]` | `graph_registry` |
| `[[graph_cache]]` | `graph_cache` |
| `[[analytics]]` | `graph_analytics` |

The semantic scores originate in:

```text
graph_cache.Edges_N_Object_N_Object_T_ScoresMatrix_Education_AS_RUST
```

Only entries whose object types are both `Course` contribute to the matrix.

The formula performs persistent DDL and replaces these analytics tables on every run:

1. `Traversal_Course_StudyPlan_NO_LY` expands live course-to-study-plan memberships. It removes the academic-year suffix from the plan-version ID and carries the course name, plan name, plan year, and plan level. The year suffix has the form `YYYY-YYYY`.
2. `Traversal_Course_StudyPlan_LY` selects the latest academic year independently for each `(course_id, study_plan_short)` pair.
3. `Traversal_Course_StudyPlan` joins the expanded membership rows back to those latest-year selections.
4. `Course_to_Course_Matrix` joins source-directed score pairs to the latest course-plan traversal metadata on both endpoints.

The final analytics table contains one row per score and applicable filter-metadata combination. Its columns are:

| Endpoint fields | Meaning |
|---|---|
| `from_course_code`, `to_course_code` | Canonical course IDs and identity of the directed relationship |
| `from_course_name`, `to_course_name` | English course names, nullable in the analytics table |
| `from_study_plan_name`, `to_study_plan_name` | Study-plan identifiers used by the UI filters, nullable in the analytics table |
| `from_study_plan_latest_year`, `to_study_plan_latest_year` | Latest academic year in which that course appeared under that study plan, nullable in the analytics table |
| `from_study_plan_level`, `to_study_plan_level` | Level associated with that course-plan membership, nullable in the analytics table |
| `semantic_score` | Similarity belonging only to the course pair, not to a plan, year, or level combination |

Expanded metadata rows must not be interpreted as different relationships. If the same course pair appears with multiple plan combinations, those rows exist to support filtering.

## Top-level JSON shape

Both files use this exact top-level structure:

```json
{
  "version": 1,
  "generatedAt": "2026-12-11T16:53:09Z",
  "courses": [],
  "studyPlans": [],
  "levels": [],
  "years": [],
  "edges": []
}
```

| Field | Type | Constraint |
|---|---|---|
| `version` | Positive integer | Export contract version, currently `1` |
| `generatedAt` | ISO-8601 datetime with offset | UTC generation timestamp, serialized with `Z` |
| `courses` | Array of course objects | Nonempty in a usable export; IDs are unique |
| `studyPlans` | Array of study-plan objects | Nonempty; IDs are unique |
| `levels` | Array of nonempty strings | Unique and deterministically sorted |
| `years` | Array of integers | Unique and ascending |
| `edges` | Array of three-element edge arrays | Course-index relationships described below |

JSON object key order is not semantically significant. Course, plan, level, year, and edge array ordering is deterministic in the generated artifacts.

## Course object

```json
{
  "id": "AR-101",
  "code": "AR-101",
  "name": {
    "en": "Studio BA1",
    "fr": "Studio BA1"
  },
  "studyPlans": ["Architecture"],
  "levels": ["Propedeutics & MAN"],
  "lastYearOffered": 2026,
  "order": 0
}
```

| Field | Type | Meaning and constraint |
|---|---|---|
| `id` | Nonempty string | Canonical course identifier from the course code |
| `code` | Nonempty string | Course code, currently identical to `id` |
| `name.en` | Nonempty string | English name, with course code as fallback when no profile name exists |
| `name.fr` | Nonempty string | Optional at the export boundary and omitted when unavailable; `null` is not emitted |
| `studyPlans` | Array of nonempty strings | At least one entry; each value must match a top-level `studyPlans[].id` |
| `levels` | Array of nonempty strings | At least one entry; each value must appear in top-level `levels[]` |
| `lastYearOffered` | Integer | First calendar year of the latest `YYYY-YYYY` academic year associated with this course; `null` is not emitted |
| `order` | Nonnegative integer | Stable course ordering value, currently the course's zero-based array position |

Study-plan values such as `Architecture`, `AR Exchange`, or `Digital Humanities` are the identifiers used in this export. Do not replace them with academic-year-specific IDs or invent slug IDs. The display label and identifier intentionally share the same plan-name string in this dataset.

Levels are independent filter values. They describe course-plan memberships and are not embedded in study-plan IDs.

`lastYearOffered` is a course-level value. For each course it is the maximum starting calendar year across that course's latest plan-membership years; it is not a timestamp for the study plan itself.

French localization is normalized by the app: when `name.fr` is absent, its dataset adapter falls back to `name.en`.

The app's current schema requires nonempty `studyPlans` and `levels` arrays and an integer `lastYearOffered`. Therefore courses with no usable traversal metadata are omitted from the JSON export. All incident edges are omitted too, and remaining course and edge indices are rebuilt. The analytics table itself retains nullable fields through its left joins; omission happens during JSON assembly so the app receives no unsupported nulls or empty memberships.

## Study-plan catalog object

```json
{
  "id": "AR Exchange",
  "code": "AR Exchange",
  "name": { "en": "AR Exchange" },
  "order": 0
}
```

| Field | Type | Constraint |
|---|---|---|
| `id` | Nonempty string | Plan-name identifier referenced by `courses[].studyPlans` |
| `code` | Nonempty string | Currently identical to `id` |
| `name.en` | Nonempty string | English display name |
| `name.fr` | Nonempty string | Optional and omitted when unavailable; the app falls back to English |
| `order` | Nonnegative integer | Stable zero-based catalog position |

A study-plan object contains no level or latest-offering year. Those concepts vary by course membership and are handled as independent filters.

## Directed edge tuple

```json
[0, 1, 0.815942]
```

The tuple has exactly three entries:

| Position | Type | Meaning |
|---|---|---|
| `0` | Zero-based integer | Index into `courses[]` for the source course |
| `1` | Zero-based integer | Index into `courses[]` for the destination course |
| `2` | Finite number | Semantic score in `(0, 1]`, serialized with up to six decimal places |

Edge indices refer to array positions only. They are not course IDs, course codes, database row IDs, or `course.order` values, even though the current builder assigns the same numeric value to `order` and array position.

Rules:

1. `dataset.json` preserves source direction. It does not add reciprocal entries automatically.
2. `dataset.symmetric.json` adds `[toIndex, fromIndex, score]` for each directed tuple in `dataset.json`.
3. Diagonal entries are excluded in both variants.
4. Missing relationships are absent; they are never `null` or synthetic zero-score entries.
5. Duplicate expanded rows are reduced by directed `(fromCourseId, toCourseId)` pair using `MAX`, then scores are rounded to six decimals. This is valid for the current formula because `semantic_score` is invariant across the extra filter fields.
6. Floating-point overshoot is clamped to `[0, 1]`; zero and rounded-to-zero entries are omitted.
7. Both variants use identical course, plan, level, and year metadata and the same `generatedAt` timestamp.
8. The symmetric variant's edge set is exactly the directed edge set plus its reversed tuples.

The default build keeps only complete course metadata, so every edge endpoint resolves to a course with all required filter fields.

## Deterministic ordering

- Courses are sorted by canonical course ID and assigned zero-based `order` values.
- Study plans are sorted by plan-name identifier and assigned zero-based `order` values.
- A course's `studyPlans` and `levels` arrays are deduplicated and sorted.
- Top-level `levels` and `years` are deduplicated and sorted.
- Directed edges are sorted by `(fromIndex, toIndex)` after index mapping.
- Symmetric edges are sorted after adding mirrored entries.

Any filtering and reindexing must preserve these invariants: `courses[index].order === index`, `studyPlans[index].order === index`, and edge positions refer to the final filtered arrays.

## Payload size and transport

The `2026-12-11` and `2026-12-12` reference exports each contain:

| Metric | Directed | Symmetric |
|---|---:|---:|
| Courses | 2,830 | 2,830 |
| Study plans | 139 | 139 |
| Levels | 12 | 12 |
| Directed edge tuples | 234,608 | 469,216 |
| Undirected pair coverage | 234,608 | 234,608 |
| File size | 5,403,146 bytes | 10,114,824 bytes |

Years in these exports are `2020` through `2026`. Counts are observations, not schema constants; future refreshes may change them naturally.

The app serves the directed file with an ETag based on file size and modification time and uses `Cache-Control: public, max-age=0, must-revalidate`. HTTP Brotli or gzip should be left to the serving gateway; compressed and uncompressed artifacts must not be confused during JSON validation.

## Regeneration checklist

1. Run every statement in `formula.course_semantic_matrix.sql` sequentially on one database connection after resolving schema placeholders. The formula drops and recreates its persistent analytics tables.
2. Inspect `graph_analytics.Course_to_Course_Matrix`; do not reconstruct its course-plan joins in a second formula.
3. Aggregate endpoint metadata from both `from_*` and `to_*` fields so source-directed orientation never changes a course's filter metadata.
4. Remove courses lacking any required plan, level, or year and exclude their incident relationships.
5. Sort remaining courses and rebuild zero-based indices.
6. Aggregate score rows by directed course pair with `MAX`, clamp to `[0, 1]`, round to six decimals, and discard nonpositive or diagonal entries.
7. Write `dataset.json` with directed edges only.
8. Add mirrored tuples to create `dataset.symmetric.json` without changing metadata.
9. Serialize both files as compact UTF-8 JSON with a trailing newline and write to a dated export directory using an atomic temporary-file rename.

## Validation checklist

Before publishing an export, verify:

- JSON parses successfully and top-level keys match this contract.
- `version` is positive and `generatedAt` is an offset-aware datetime.
- Course and plan IDs are unique and all order/index values are in range.
- Every course has at least one plan and level and has an integer `lastYearOffered`.
- All course plan references exist in the plan catalog; all level and year references exist in their top-level arrays.
- Every edge is a three-element tuple with valid in-range, non-diagonal indices and a finite score in `(0, 1]`.
- Directed pairs are unique after aggregation.
- Non-symmetric files contain no automatically added reciprocal entries.
- Symmetric files contain exactly each directed pair and its mirror with the same score.
- Both variants have identical metadata and app schema normalization succeeds.
- The initial unrestricted matrix view produces nonempty row and column axes and visible cells.

Schema parsing alone does not validate the interactive view. Persisted UI filters can legitimately remove a whole axis, so a final rendering check should also confirm that stale demo filter identifiers are cleared or sanitized.
