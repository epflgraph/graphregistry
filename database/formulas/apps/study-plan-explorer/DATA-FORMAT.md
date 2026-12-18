# Study-plan-explorer data format

## Purpose

The study-plan-explorer export powers Raphael's Graph Vibes Study Plan Explorer app. It wires the
app's runtime fixture (`studyPlans.json`) to the real EPFL graph while placements stay PDF-derived
(Phase 1 of `docs/REAL-GRAPH-DATA-PLAN.md` in the app repo). The graph supplies the course catalog,
plan membership, ontological topics, and course-to-course similarity scores; the PDFs keep supplying
semester, credits, instructors, group, requirement, and source page.

Frozen contract decisions (owner, 2026-12-18):

1. **Scope:** the app's 7 chemistry/physics plans. The SQL export covers all plans; the conversion
   filters to the 7-plan scope. All-plan expansion waits for Phase 2 (Sheets ingestion populates
   placements; owner-gated DDL + adapter).
2. **Placements:** PDF-derived, merged at conversion time. PDF wins for every placement field.
   Graph-vs-PDF membership disagreements are logged in provenance, never silently resolved.
3. **Concepts:** the synthetic prototype sampling is dropped — empty `concepts` arrays plus a
   provenance note. The schema already accepts empty, so no app change is needed.
4. **Plan ids:** graph plan shorts (`bachelor-chemistry-and-chemical-engineering`), not the fixture
   slugs (`chimie-bachelor`). One id space with the system of record.

## Export layout

Dated exports live at:

```text
data/apps/study-plan-explorer/<YYYY-MM-DD>/
  studyPlans.json            converted app dataset (the app's runtime fixture format)
  dataset.contract.json      JSON Schema + contentHash + provenance detail + stats + logs
  sql/
    courses.json             raw StudyPlanExplorer_Courses rows
    plan_memberships.json    raw StudyPlanExplorer_PlanMemberships rows
    topics.json              raw StudyPlanExplorer_Topics rows
    similarities.json.gz     raw StudyPlanExplorer_Similarities rows (gzip)
```

The app copies `studyPlans.json`; the `sql/` snapshot and the contract are the provenance trail.

## Source and build sequence

The SQL formula is `formula.study_plan_explorer.sql` in this directory. Resolve its schema
placeholders as follows:

| Placeholder | Schema |
|---|---|
| `[[registry]]` | `graph_registry` |
| `[[graph_cache]]` | `graph_cache` |
| `[[analytics]]` | `graph_analytics` |
| `[[search]]` | `graphsearch_prod_mirror` |
| `[[ontology]]` | `graph_ontology` |

The export source must be the test/replica environment (`coresrv_env` hosts all five schemas; the
production server is never touched). The formula performs persistent DDL and rebuilds these
analytics tables on every run, in order:

1. `StudyPlanExplorer_Membership_LY` — latest academic year per `(course_id, plan_short)` pair,
   derived from live `Course → StudyPlan` membership edges (`context = 'coursebook'`,
   `record_deleted = 0`). Plan node ids carry a `YYYY-YYYY` vintage suffix that is stripped into
   `plan_short`; the intermediate table is dropped again at the end of the run.
2. `StudyPlanExplorer_PlanMemberships` — the latest-year memberships expanded with the plan's
   localized display names and `level` (English) resolved at that membership's vintage.
3. `StudyPlanExplorer_Courses` — one row per course reachable from any membership, with the
   canonical code and localized names from the course page profile and `last_year_offered` = first
   calendar year of that course's latest membership year.
4. `StudyPlanExplorer_Topics` — the GraphSearch "ontological neighbourhood" of every exported
   course, mirroring `graphsearch_ui/src/models/ontologicalNeighbourhood.ts`: depth-4 SEM leaves
   with `semantic_score >= 1/4`, grouped through the depth-3/depth-2 category hierarchy, group sum
   `>= 1/3`, top 3 depth-3 groups per depth-2 and top 3 leaves per group; one output row per
   displayed category (leaves plus their depth-3/depth-2 ancestors), with the ontology node names.
5. `StudyPlanExplorer_Similarities` — directed course-to-course semantic scores from
   `graph_cache.Edges_N_Object_N_Object_T_ScoresMatrix_Education_AS_RUST`, both endpoints inside the
   exported course set, `deleted = 0`. Storage holds one direction per unordered pair.

## Raw SQL output tables

All four snapshots are JSON arrays of row objects, UTF-8, sorted deterministically (see below).

### `courses.json`

| Column | Type | Meaning |
|---|---|---|
| `course_id` | string | Canonical course identifier (= course code, e.g. `BIO-498`, `CH-109(a)`) |
| `course_code` | string, nullable | Page-profile short code; falls back to `course_id` downstream |
| `course_name_en` | string, nullable | English course name |
| `course_name_fr` | string, nullable | French course name; may be absent |
| `last_year_offered` | integer, nullable | First calendar year (e.g. 2026) of the course's latest membership year |

### `plan_memberships.json`

| Column | Type | Meaning |
|---|---|---|
| `course_id` | string | Course identifier |
| `plan_short` | string | Plan id with the vintage suffix stripped (e.g. `bachelor-physics`) |
| `plan_year` | string | `YYYY-YYYY` academic year of the membership |
| `plan_name_en` | string, nullable | English plan display name at that vintage |
| `plan_name_fr` | string, nullable | French plan display name at that vintage |
| `plan_level` | string, nullable | Plan level (English) at that vintage |

One row per `(course_id, plan_short)` at that pair's latest year. A course dropped from the newest
plan vintage keeps its older row, so plan display metadata must be read from the plan's overall
latest vintage, not from any single course row.

### `topics.json`

| Column | Type | Meaning |
|---|---|---|
| `course_id` | string | Course identifier |
| `category_id` | string | Ontology category slug (e.g. `labor-economics`); doubles as topic id |
| `category_name` | string, nullable | Category display name (English); slug is the fallback |
| `category_depth` | integer | 2, 3, or 4 — neighbourhood depth of the displayed category |
| `parent_category_id` | string, nullable | Slug of the depth-2/depth-3 parent; `NULL` at depth 2 |
| `score` | number | Informational: group sum (depth 2-4 rows share their group's sum) |

The app treats topics as an unordered per-course set; `score` exists for provenance only.

### `similarities.json(.gz)`

| Column | Type | Meaning |
|---|---|---|
| `from_course_id` | string | Source course of the directed score row |
| `to_course_id` | string | Target course of the directed score row |
| `semantic_score` | number | Pair similarity in `(0, 1]`; pair-owned, not direction- or plan-owned |

## Conversion to the app dataset

Reference implementation: `convert_to_app_dataset.py` in this directory. The steps, in order:

1. **Plan mapping.** Map the 7 fixture plan slugs to graph plan shorts. The mapping is frozen and
   recorded in `dataset.contract.json` under `planMapping` with its evidence: each pair was verified
   1:1 by course-set overlap at the 2026-2027 vintage (every fixture course of a plan is a member of
   the mapped graph plan):

   | Fixture slug | Graph plan short | Overlap |
   |---|---|---|
   | `chimie-propedeutics` | `propedeutics-chemistry-and-chemical-engineering` | 19/19 |
   | `chimie-bachelor` | `bachelor-chemistry-and-chemical-engineering` | 18/18 |
   | `cgc-master` | `master-chemical-engineering-and-biotechnology` | 33/33 |
   | `physique-propedeutics` | `propedeutics-physics` | 9/9 |
   | `physique-bachelor` | `bachelor-physics` | 30/30 |
   | `physique-master` | `master-physics-master-program` | 67/67 |
   | `physique-appliquee-master` | `master-applied-physics` | 64/64 |

2. **Plans.** Emit one plan object per mapped graph short, sorted by id: `id` = plan short,
   `name.en`/`name.fr` = plan display names from the plan's overall latest vintage,
   `level` = that vintage's English level. Reject a run where a mapped plan has no membership row.
3. **Membership agreement check.** For every fixture placement, the mapped graph plan must also
   carry that course in `plan_memberships.json`. Violations are logged in
   `dataset.contract.json.disagreements` (kind `pdf_placement_without_graph_membership`) and count
   into the provenance string; the placement is kept — PDF wins, nothing is silently resolved.
   Conversely, graph-scoped courses without a PDF placement (`graph_membership_without_pdf_placement`,
   50 courses at the reference export) are dropped from the dataset because the schema requires at
   least one placement per course; the drop is logged in `dataset.contract.json`.
4. **Courses.** Course set = the fixture's courses (all carried PDF placements and all exist in the
   graph catalog). Per course: `id`/`code` from the graph (code falls back to id), `name.en` from
   the graph (fixture name as last-resort fallback), `name.fr` from the graph falling back to the
   English name (fallback logged), `discipline` = course code prefix before the first `-`,
   `lastYearOffered` = graph `last_year_offered` (placement `academicYear` as logged fallback).
   Placements are the fixture's own records with `planId` remapped to the graph short, sorted by
   semester axis order then plan id. `topics` = the course's topic catalog indices, `concepts` = [].
5. **Topics.** Catalog = union of the exported courses' neighbourhood categories, one
   `{id, label}` per category, sorted by id. Labels are ontology node names with the slug as
   fallback. Courses without neighbourhood rows keep empty topic lists (coverage disclosed in
   provenance; the GraphAI wikify batch is the Phase-1 fallback, build-time only).
6. **Edges.** Keep score rows whose endpoints are both exported courses, excluding diagonals.
   Aggregate by unordered pair with `MAX` (scores are pair-owned; storage may hold both
   directions), count collapsed duplicates, round to 4 decimals, clamp is unnecessary (source range
   is `(0, 1]`). `sharedTopics` = sorted intersection of the endpoint topic index sets;
   `sharedConcepts` = []. Sort by `(fromIndex, toIndex)`.
7. **Envelope.** `version` = 1, `generatedAt` = UTC generation instant, `provenance` = the four
   disclosure strings (placements, similarities, topics, concepts). Write `studyPlans.json` compact
   UTF-8 with a trailing newline; compute `contentHash` (SHA-256 over exactly those bytes) and write
   `dataset.contract.json` (draft-07 JSON Schema mirroring the app's Zod schema, plus source
   pointers, plan mapping, statistics, notes, and the full disagreement/drop logs).

## App dataset shape (studyPlans.json)

Top level:

```json
{
  "version": 1,
  "generatedAt": "2026-12-18T14:26:06+00:00",
  "plans": [],
  "semesters": ["BA1", "BA2", "BA3", "BA4", "BA5", "BA6", "MA1", "MA2", "MA3", "MA4"],
  "topics": [],
  "concepts": [],
  "courses": [],
  "edges": [],
  "provenance": { "placements": "", "similarities": "", "topics": "", "concepts": "" }
}
```

The authoritative contract is the app's Zod schema (`src/schemas/studyPlan.ts`);
`dataset.contract.json` mirrors it as JSON Schema (draft-07). Key objects:

- **Plan**: `{ id, name: {en, fr}, level }` — ids are graph plan shorts; `name` carries the
  localized display names, so no user-facing label is lost by the id switch.
- **Course**: `{ id, code, name: {en, fr}, discipline, lastYearOffered, placements, topics, concepts }`
  — `discipline` is the code prefix (`BIO` for `BIO-498`); `lastYearOffered` is the first calendar
  year of the course's latest graph membership year; `topics`/`concepts` are index arrays into the
  top-level catalogs.
- **Placement**: `{ planId, semester, credits, instructors, group, requirement, academicYear,
  sourcePage }` — `semester` from the fixed 10-value axis, `requirement` is `mandatory` or `option`;
  all values PDF-derived and carried over unchanged apart from `planId`.
- **Edge tuple**: `[fromIndex, toIndex, score, sharedTopicIndices, sharedConceptIndices]` — indices
  refer to array positions in the final `courses[]`, not course ids; score in `[0, 1]` rounded to
  four decimals; missing relationships are absent, never zero-scored.

## Deterministic ordering

- Plans, courses, and the topic catalog are sorted by id; courses' `placements` by semester-axis
  order then plan id; `topics`/`sharedTopics` index arrays ascending; edges by `(fromIndex, toIndex)`.
- `courses[index]` position defines the index space used by `topics` and `edges`; filtering and
  reindexing must happen before edges are built.
- Re-runs with unchanged inputs differ only in `generatedAt` (and therefore `contentHash`).

## Regeneration checklist

1. Resolve the schema placeholders in `formula.study_plan_explorer.sql` and execute every statement
   sequentially on one connection against the test/replica environment (tables are dropped and
   rebuilt; the intermediate `Membership_LY` helper is dropped at the end).
2. Snapshot the four analytics tables into `data/apps/study-plan-explorer/<YYYY-MM-DD>/sql/`
   (gzip `similarities.json`).
3. Run `convert_to_app_dataset.py --export-dir <dated folder>` to produce `studyPlans.json` and
   `dataset.contract.json`.
4. Validate: `studyPlans.json` against the app's Zod schema, against the contract JSON Schema, and
   re-check the recorded `contentHash` (the reference validator used for the 2026-12-18 export ran
   the app's `ExplorerDatasetSchema` via Node type stripping plus ajv draft-07).

## Validation checklist

Before publishing an export, verify:

- `studyPlans.json` parses and passes the app's Zod schema (including the cross-reference
  `superRefine` rules: unique course ids, placements referencing known plans, edge endpoints in
  range and non-diagonal, topic/concept indices in range, scores within `[0, 1]`).
- The dataset passes the contract JSON Schema, and the SHA-256 recorded in
  `dataset.contract.json.contentHash` matches the file bytes.
- Every plan id in `placements[].planId` is a top-level `plans[].id` (graph shorts only).
- `disagreements` is empty, or every entry is disclosed in the placements provenance string.
- Topic and edge counts against the raw snapshot are consistent (edges = aggregated unordered pairs
  with both endpoints exported; topics = neighbourhood rows of exported courses).
- The app's quality gates still pass after swapping the fixture in (`npm run lint`,
  `npx tsc --noEmit`, `npx vitest run`, `npm run build` inside the app directory).

## Reference export (2026-12-18)

| Metric | Value |
|---|---|
| Plans | 7 |
| Courses | 178 |
| Placements | 248 (PDF-derived, carried over) |
| Edges | 2,629 |
| Topics | 372 (102/178 courses covered) |
| Graph-scoped courses in the 7 plans | 228 (50 dropped: no PDF placement) |
| Membership disagreements | 0 |
| Duplicate directed score rows collapsed | 0 |

Counts are observations, not schema constants; future refreshes change them naturally.
