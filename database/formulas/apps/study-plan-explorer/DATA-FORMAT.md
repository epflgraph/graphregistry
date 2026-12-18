# Study-plan-explorer data format

## Purpose

The study-plan-explorer export powers Raphael's Graph Vibes Study Plan Explorer app. Its runtime
matrix stays fixture-backed: the app never opens a database connection. The dated dataset combines
real graph facts with one immutable snapshot from the existing study-plan integrity scraper:

- **Graph identities and facts:** course and plan IDs, names and levels, memberships and vintages,
  credits, course groups, teaching languages, exam types, teacher assignments, ontological topics,
  course-to-course semantic similarity.
- **Coursebook placement slots:** public `edu.epfl.ch` course pages display each course's assigned
  semester inside each programme. These buttons are scraped once into a versioned input artifact.
  The graph does not store those BA1…BA6 / MA1…MA4 slots, so the web snapshot supplies only them.

Frozen contract decisions (owner, 2026-12-18):

1. **Scope:** the app's 7 chemistry/physics plans. Expansion to every regular program with an
   honest BA/MA slot is possible, but not part of this export. Minors, exchanges, Passerelle and
   doctoral programs do not have a fixed semester enum value and are never guessed.
2. **Semesters:** coursebook buttons only, matched by exact course ID and full study-plan vintage.
   Legacy PDF placements are retained only as an optional offline agreement check, not as input.
3. **Other placement facts:** graph fields win. Credits and vacuums stay at zero/absent and logged
   when the graph has no value; values are never fabricated.
4. **Plan IDs and concepts:** graph plan shorts; the synthetic concept sampling stays dropped.

## Export layout

Dated exports live at:

```text
data/apps/study-plan-explorer/<YYYY-MM-DD>/
  studyPlans.json                  app-ready merged dataset
  dataset.contract.json            JSON Schema + contentHash + provenance + stats + logs
  scrape/
    studyplan_web_placements.json  immutable coursebook placement snapshot
  sql/
    courses.json                   raw StudyPlanExplorer_Courses rows
    plan_memberships.json          raw memberships plus graph placement fields
    instructors.json               raw course-teacher rows per assignment year
    topics.json                    raw StudyPlanExplorer_Topics rows
    similarities.json.gz           raw StudyPlanExplorer_Similarities rows (gzip)
```

The app copies `studyPlans.json`; everything else is the provenance and regeneration trail.

## Source and build sequence

### Graph formula

`formula.study_plan_explorer.sql` uses these schema placeholders:

| Placeholder | Schema |
|---|---|
| `[[registry]]` | `graph_registry` |
| `[[graph_cache]]` | `graph_cache` |
| `[[analytics]]` | `graph_analytics` |
| `[[search]]` | `graphsearch_prod_mirror` |
| `[[ontology]]` | `graph_ontology` |

All sources are on the test/replica environment (`coresrv_env`); the production server is never
contacted. Execute every statement sequentially on one connection. The formula rebuilds:

1. `StudyPlanExplorer_Membership_LY`: the latest academic year for each `(course_id, plan_short)`.
   The intermediate table is dropped at the end.
2. `StudyPlanExplorer_PlanMemberships`: expanded memberships with plan names, English level, and
   the live edge custom fields for `credits`, `course_group`, `course_language`, `exam_type`, and
   `studyplan_assignment_year`, all under context `coursebook`.
3. `StudyPlanExplorer_Courses`: one row per placed course with code, localized names, and first
   calendar year of its latest membership year.
4. `StudyPlanExplorer_Topics`: the GraphSearch ontological neighbourhood. It mirrors
   `graphsearch_ui/src/models/ontologicalNeighbourhood.ts`: depth-4 SEM leaves with
   `semantic_score >= 1/4`, grouped through the depth-3/depth-2 hierarchy, group sum >= 1/3,
   top 3 leaves per group, top 3 depth-3 groups per depth-2. One row per displayed category,
   including depth-2/depth-3 ancestors, with ontology display names.
5. `StudyPlanExplorer_Instructors`: live `Course -> Person` edges with context `teacher` and the
   person's names plus `teaching_assignment_year`. A placement accepts only teachers whose
   `academic_year` equals that membership vintage.
6. `StudyPlanExplorer_Similarities`: directed course-to-course semantic scores whose endpoints are
   both in the exported course set, from the Education_AS_RUST cache matrix with `deleted = 0`.

### Coursebook snapshot

`export_studyplan_web_placements.py` produces the placement input. It can normalize a previously
saved integrity check report without network access, or scrape live using the existing checker's SQL
loader and HTML parser. It performs no database writes.

Offline normalization (the reference export's path):

```bash
python database/formulas/apps/study-plan-explorer/export_studyplan_web_placements.py \
  --from-report scripts/integrity_checks/data/studyplan/course_studyplan_check_20261215_130504.json \
  --year 2026-2027 \
  --output data/apps/study-plan-explorer/2026-12-18/scrape/studyplan_web_placements.json
```

For a refresh without `--from-report`, the script defaults to `graph_registry` and uses
`config/environment/config_graphdb.yml`, with an optional `--course` pilot and a default 0.5-second
polite request delay. The venv must provide the existing graphdb-client and graphregistry packages.
It stores a raw report beside the normalized snapshot so live input is independently inspectable.

## Raw graph tables

All JSON snapshots are arrays of row objects, UTF-8, deterministically ordered. Compare the current
files with this section rather than reconstructing joins from the integrity checker yourself.

### `courses.json`

| Column | Type | Meaning |
|---|---|---|
| `course_id` | string | Canonical course code (e.g. `BIO-498`, `CH-109(a)`) |
| `course_code` | string, nullable | Page-profile short code; falls back to `course_id` |
| `course_name_en` | string, nullable | English display name |
| `course_name_fr` | string, nullable | French display name, may be absent |
| `last_year_offered` | integer, nullable | First calendar year of the latest membership vintage |

### `plan_memberships.json`

One row per `(course_id, plan_short)` at that pair's latest year. Membership rows that use non-current
vintages remain in the graph snapshot, but the current website snapshot only accepts its own
`academicYear` matches.

| Column | Type | Meaning |
|---|---|---|
| `course_id` | string | Course identifier |
| `plan_short` | string | Graph plan ID with the year suffix stripped |
| `plan_year` | string | Academic-year suffix `YYYY-YYYY` for this membership |
| `plan_name_en` | string, nullable | Plan display name at that vintage |
| `plan_name_fr` | string, nullable | Localized plan display name at that vintage |
| `plan_level` | string, nullable | English plan level at that vintage |
| `credits` | string, nullable | Official credits value on this plan membership |
| `course_group` | string, nullable | Programme grouping/block/option label |
| `course_language` | string, nullable | EN, FR or EN/FR labels |
| `exam_type` | string, nullable | Official exam/session description |
| `studyplan_assignment_year` | string, nullable | Curriculum vintage; identical to `plan_year` in live rows |

`credits`, group, language and exam type are nullable strings in the raw schema. The converter turns
a missing/non-integer credit cell into zero and logs the pair; it does not invent a substitute.

### `instructors.json`

| Column | Type | Meaning |
|---|---|---|
| `course_id` | string | Course taught by this person |
| `academic_year` | string | Teacher assignment vintage (`YYYY-YYYY`) |
| `person_id` | string | Canonical EPFL person identifier |
| `instructor_name_en` | string, nullable | Full person display name |
| `instructor_name_fr` | string, nullable | French-display alternative, usually equal |

### `topics.json`

| Column | Type | Meaning |
|---|---|---|
| `course_id` | string | Course identifier |
| `category_id` | string | Ontology category slug and app topic ID |
| `category_name` | string, nullable | English category display name; slug is the fallback |
| `category_depth` | integer | Neighbourhood depth 2, 3 or 4 |
| `parent_category_id` | string, nullable | Parent at depth 2 or 3; `NULL` at depth 2 |
| `score` | number | Informational group semantics; unused by the UI index mapping |

### `similarities.json(.gz)`

| Column | Type | Meaning |
|---|---|---|
| `from_course_id` | string | Directed source endpoint |
| `to_course_id` | string | Directed destination endpoint |
| `semantic_score` | number | Pair-owned similarity in `(0, 1]` |

## Scraped-placement snapshot

`studyplan_web_placements.json` has schema ID `studyplan-web-placements/v1`:

```text
metadata: schema, academicYear, normalizedAt, website, sourceMode and source SHA-256
courses[]:
  courseId, courseUrl, fetchError, sectionMissing, parseWarnings
  memberships[]:
    courseId, studyPlanId, planShort, planNameEn, planLevel, match
    webEntries[]:
      programName, details, academicYear, websiteLevel, semester
  websiteOnly[]: unpaired web memberships retained as integrity evidence
summary: graph memberships, matching modes, placements, fetch/parser problems
```

Matching uses normalized program name plus level where the website exposes one (Bachelor semesters
1-2 are `Propedeutics & MAN`, later Bachelor semesters are `Bachelor Cycle`, master semesters are
`Master Cycle`). When no explicit level exists, a plan can match by normalized name alone. Membership
matching never invents an ID from a website label: every accepted pair already exists in the graph.

Semester mapping:

| Website detail | App semester |
|---|---|
| `Bachelor semester N`, N = 1…6 | `BA<N>` |
| `Master semester N`, N = 1…4 | `MA<N>` |
| `Master Project autumn` | `MA3` |
| `Master Project spring` | `MA4` |
| `Autumn semester`, `Spring semester`, doctoral/external labels | unmapped |

The optional suffix such as `5b` currently maps to BA5, matching the legacy BA1…BA6 axis. Duplicate
rows collapsing to the same `(course, plan, semester)` are removed during conversion and logged;
Master Project buttons remain distinct from ordinary semester buttons.

Each graph membership without current-vintage web evidence or a mappable slot is logged in the
contract under `placementDiagnostics.droppedMemberships`. No fallback semester is substituted.

## Conversion to the app dataset

`convert_to_app_dataset.py` is the reference implementation. It consumes files only.

1. **Plan mapping and catalog:** retain the 7 graph plan shorts below, now backed by both the
   membership and the coursebook program-name evidence. Plan display metadata comes from each
   plan's overall latest vintage, not an arbitrary old membership row.

   | Original PDF-plan slug (historic audit) | Graph plan short |
   |---|---|
   | `chimie-propedeutics` | `propedeutics-chemistry-and-chemical-engineering` |
   | `chimie-bachelor` | `bachelor-chemistry-and-chemical-engineering` |
   | `cgc-master` | `master-chemical-engineering-and-biotechnology` |
   | `physique-propedeutics` | `propedeutics-physics` |
   | `physique-bachelor` | `bachelor-physics` |
   | `physique-master` | `master-physics-master-program` |
   | `physique-appliquee-master` | `master-applied-physics` |

2. **Course-plan selection:** for each scoped membership, require the exact graph `(courseId,
   studyPlanId)` in the web snapshot, then accept every mappable semester entry it exposes. There
   may be more than one placement per membership (MA1+MA3 or MA2+MA4). Non-evidenced memberships
   are logged separately and cannot introduce placement-less courses into the app.
3. **Placement merge:** `semester` comes from the web; `credits`, `group`, `requirement`,
   `academicYear` come from the membership row. Same-vintage graph teacher edges supply full
   instructor names. `sourcePage = 1` denotes the one HTML source page and is not a PDF reference.
   A default group `Study plan` marks a missing graph group and is logged.
4. **Requirement rule:** preserve the legacy label heuristic: a `Group`, `Groupe`, `Domaine` or
   `option` occurrence in `course_group` gives `option`, everything else gives `mandatory`. This is
   explicitly an interpretation rule on real labels, not a graph-provided enum field. When a
   legacy fixture is supplied, `legacyPdfComparison.fieldDifferences` discloses every metadata
   change on unchanged slots: group strings are now normalized graph labels, and 60/248 legacy
   slots have a different `requirement` because their source grouping label differs.
5. **Course assembly:** sort by ID. Names, codes, disciplines and last offering years come from the
   graph; identifiers are the disclosed fallbacks only when a profile value is absent. Courses keep
   at least one placement and empty topics/concepts otherwise as appropriate.
6. **Topics and similarities:** assemble the topic catalog from accepted courses (sorted slugs);
   aggregate similarity rows by unordered pair with MAX, round to four decimals, discard diagonals,
   and use the shared topic-index intersection for every edge.
7. **Contract and audit:** generate `studyPlans.json` and `dataset.contract.json`. Compute SHA-256
   over the exact dataset bytes. Include the input snapshot hash, source URLs/mode/year, coverage
   statistics, missing values and drop logs. If `--legacy-fixture` is supplied, also include the PDF
   slot agreement (`legacyPdfComparison`) but never use that fixture as producer input.

## App dataset semantics

The JSON Schema in `dataset.contract.json` mirrors the app's authoritative Zod schema in
`src/schemas/studyPlan.ts`. The top-level shape remains unchanged:

```json
{
  "version": 1,
  "generatedAt": "2026-12-18T16:38:28+00:00",
  "plans": [],
  "semesters": ["BA1", "BA2", "BA3", "BA4", "BA5", "BA6", "MA1", "MA2", "MA3", "MA4"],
  "topics": [],
  "concepts": [],
  "courses": [],
  "edges": [],
  "provenance": {"placements": "", "similarities": "", "topics": "", "concepts": ""}
}
```

An edge tuple remains `[fromIndex, toIndex, score, sharedTopicIndices, sharedConceptIndices]`.
Plans use graph shorts as IDs with localized display names; course topics and shared-topic
references are indices into the final exported arrays, not database IDs or object slugs.

## Deterministic ordering

- Plans and courses are sorted by ID; the topic catalog is sorted by category ID.
- Placements are sorted by semester-axis order then plan ID.
- Topic and shared-topic indexes are ascending; edges are ordered by final (fromIndex, toIndex).
- Repeat merges differ only in `generatedAt`/contentHash when the input files are unchanged.

## Regeneration checklist

1. Resolve schema placeholders and execute all statements in the SQL formula on test/replica.
2. Snapshot the five graph tables into `sql/`, gzipping the large similarity matrix.
3. Produce `scrape/studyplan_web_placements.json` using the scraper producer shown above. Pin its
   source report or live report and preserve its embedded source hash.
4. Run `convert_to_app_dataset.py --export-dir <dated folder>`.
5. Validate the dataset against the app's Zod schema and the contract JSON Schema, and recompute
   the SHA-256 in `dataset.contract.json`.
6. Optionally pass `--legacy-fixture <old studyPlans.json>` to check that every previous PDF-derived
   slot remains present. This is only an audit, not a dependency of the new producer.

## Validation checklist

Before publishing, verify:

- The dataset passes the app Zod schema including cross-reference validation, and the contract's
  JSON Schema validates. `contentHash` matches the file bytes exactly.
- Every placement semester comes from a web button at the exact academic vintage, every placement
  plan ID exists in the plan catalog, and no course lacks placements.
- Every omitted membership appears in `droppedMemberships` with a reason; discrepancies are never
  silently resolved. Missing graph credits/default groups are logged rather than guessed.
- Teacher assignments belong to the placement vintage; semester tuple duplicates are collapsed
  explicitly, not accidentally.
- App quality gates pass after swapping the fixture: `npm run lint`, `npx tsc --noEmit`,
  `npx vitest run`, `npm run build`.

## Reference hybrid export (2026-12-18, scrape source 2026-12-15)

| Metric | Value |
|---|---|
| Plans | 7 |
| Courses | 178 |
| Placements | **410** (248 legacy slots retained + 162 additional per-term slots) |
| Legacy slots missing in the merge | **0** |
| Valid course-plan memberships with placement evidence | 240 |
| Topics | 372 (102/178 courses covered) |
| Graph similarity edges | 2,629 |
| Placement memberships dropped and logged | 74 (58 other-vintage misses; 16 without mappable slots) |
| Missing graph credits (kept zero and logged) | 2 |

Global snapshot measurements are also recorded in `scrape/studyplan_web_placements.json`: 1,990
scraped courses, 4,820 graph memberships in 2026-27, 2,884 memberships with mappable semesters,
and 4,934 placement slots across all regular programs. The file is therefore ready for a future
controlled plan-scope expansion, but this export retains the seven-plan contract.
