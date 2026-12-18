-- =============================================================================
-- Formula: study-plan-explorer app export
-- Target app: Graph Vibes 'study-plan-explorer' (fixture-backed Next.js app)
-- Scope: app-shaped projection of the real graph for the app's build step:
--          1. StudyPlanExplorer_Courses         one row per placed course
--          2. StudyPlanExplorer_PlanMemberships latest-year course-to-plan rows
--          3. StudyPlanExplorer_Topics          GraphSearch ontological neighbourhood
--          4. StudyPlanExplorer_Instructors     course-to-teacher rows per year
--          5. StudyPlanExplorer_Similarities    course-to-course semantic scores
--        Program slots are absent from the graph: they come from an independent
--        versioned scrape of public edu.epfl.ch course pages. Credits, course
--        group, teaching language, exam type and academic year below are live
--        per-membership graph fields, so places no longer depend on plan PDFs.
-- Run: resolve schema placeholders, then execute every statement sequentially
--      on one connection. Tables are dropped and rebuilt on every run.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Latest-year course-to-plan memberships (one row per course + plan short id)
-- -----------------------------------------------------------------------------
  DROP TABLE IF EXISTS [[analytics]].StudyPlanExplorer_Membership_LY;
CREATE TABLE [[analytics]].StudyPlanExplorer_Membership_LY (KEY course_id (course_id), KEY plan_short (plan_short)) AS
      SELECT e.from_object_id AS course_id,
             REGEXP_REPLACE(e.to_object_id, '-[0-9]{4}-[0-9]{4}$', '') AS plan_short,
             MAX(REGEXP_SUBSTR(e.to_object_id, '[0-9]{4}-[0-9]{4}$')) AS plan_year
        FROM [[registry]].Edges_N_Object_N_Object_T_ChildToParent e
       WHERE (e.from_object_type, e.to_object_type) = ('Course', 'StudyPlan')
         AND e.record_deleted = 0
    GROUP BY e.from_object_id, REGEXP_REPLACE(e.to_object_id, '-[0-9]{4}-[0-9]{4}$', '');

-- -----------------------------------------------------------------------------
-- 2. Expanded memberships: study-plan display names and level at that vintage,
--    joined to the coursebook placement facts already populated on the edge
-- -----------------------------------------------------------------------------

  DROP TABLE IF EXISTS [[analytics]].StudyPlanExplorer_PlanMemberships;
CREATE TABLE [[analytics]].StudyPlanExplorer_PlanMemberships (KEY course_id (course_id), KEY plan_short (plan_short)) AS
      SELECT m.course_id,
             m.plan_short,
             m.plan_year,
             p.name_en_value AS plan_name_en,
             p.name_fr_value AS plan_name_fr,
             c.field_value AS plan_level,
             credits.field_value AS credits,
             course_group.field_value AS course_group,
             course_language.field_value AS course_language,
             exam_type.field_value AS exam_type,
             assignment.field_value AS studyplan_assignment_year
        FROM [[analytics]].StudyPlanExplorer_Membership_LY m
   LEFT JOIN [[registry]].Data_N_Object_T_PageProfile p
          ON ('StudyPlan', CONCAT(m.plan_short, '-', m.plan_year)) = (p.object_type, p.object_id)
   LEFT JOIN [[registry]].Data_N_Object_T_CustomFields c
          ON (c.object_type, c.object_id) = ('StudyPlan', CONCAT(m.plan_short, '-', m.plan_year))
         AND c.field_language = 'en'
         AND c.field_name = 'level'
   LEFT JOIN [[registry]].Data_N_Object_N_Object_T_CustomFields credits
          ON (credits.from_object_type, credits.from_object_id, credits.to_object_type, credits.to_object_id) =
             ('Course', m.course_id, 'StudyPlan', CONCAT(m.plan_short, '-', m.plan_year))
         AND credits.context = 'coursebook'
         AND credits.field_name = 'credits'
   LEFT JOIN [[registry]].Data_N_Object_N_Object_T_CustomFields course_group
          ON (course_group.from_object_type, course_group.from_object_id,
              course_group.to_object_type, course_group.to_object_id) =
             ('Course', m.course_id, 'StudyPlan', CONCAT(m.plan_short, '-', m.plan_year))
         AND course_group.context = 'coursebook'
         AND course_group.field_name = 'course_group'
   LEFT JOIN [[registry]].Data_N_Object_N_Object_T_CustomFields course_language
          ON (course_language.from_object_type, course_language.from_object_id,
              course_language.to_object_type, course_language.to_object_id) =
             ('Course', m.course_id, 'StudyPlan', CONCAT(m.plan_short, '-', m.plan_year))
         AND course_language.context = 'coursebook'
         AND course_language.field_name = 'course_language'
   LEFT JOIN [[registry]].Data_N_Object_N_Object_T_CustomFields exam_type
          ON (exam_type.from_object_type, exam_type.from_object_id, exam_type.to_object_type, exam_type.to_object_id) =
             ('Course', m.course_id, 'StudyPlan', CONCAT(m.plan_short, '-', m.plan_year))
         AND exam_type.context = 'coursebook'
         AND exam_type.field_name = 'exam_type'
   LEFT JOIN [[registry]].Data_N_Object_N_Object_T_CustomFields assignment
          ON (assignment.from_object_type, assignment.from_object_id,
              assignment.to_object_type, assignment.to_object_id) =
             ('Course', m.course_id, 'StudyPlan', CONCAT(m.plan_short, '-', m.plan_year))
         AND assignment.context = 'coursebook'
         AND assignment.field_name = 'studyplan_assignment_year';

-- -----------------------------------------------------------------------------
-- 3. Course catalog: display names and latest academic year per placed course
-- -----------------------------------------------------------------------------
  DROP TABLE IF EXISTS [[analytics]].StudyPlanExplorer_Courses;
CREATE TABLE [[analytics]].StudyPlanExplorer_Courses (KEY course_id (course_id)) AS
      SELECT m.course_id,
             p.short_code AS course_code,
             p.name_en_value AS course_name_en,
             p.name_fr_value AS course_name_fr,
             CAST(SUBSTRING(MAX(m.plan_year), 1, 4) AS UNSIGNED) AS last_year_offered
        FROM [[analytics]].StudyPlanExplorer_PlanMemberships m
   LEFT JOIN [[registry]].Data_N_Object_T_PageProfile p
          ON ('Course', m.course_id) = (p.object_type, p.object_id)
    GROUP BY m.course_id, p.short_code, p.name_en_value, p.name_fr_value;

-- -----------------------------------------------------------------------------
-- 4. Topics: GraphSearch 'ontological neighbourhood' rendered for a course
--    (depth-4 SEM leaves with semantic_score >= 1/4, grouped through the
--    depth-3/depth-2 category hierarchy, group sum >= 1/3, top 3x3 displayed;
--    one output row per displayed category: leaves + their depth-3/depth-2
--    ancestors). Mirrors graphsearch_ui/src/models/ontologicalNeighbourhood.ts.
-- -----------------------------------------------------------------------------
  DROP TABLE IF EXISTS [[analytics]].StudyPlanExplorer_Topics;
CREATE TABLE [[analytics]].StudyPlanExplorer_Topics (KEY course_id (course_id), KEY category_id (category_id)) AS
WITH sem_leaves AS (
      SELECT e0.doc_id AS course_id,
             e2.link_id AS category_id_2,
             e1.link_id AS category_id_3,
             e0.link_id AS category_id_4,
             e0.semantic_score AS leaf_score
        FROM [[search]].Index_D_Course_L_Category_T_SEM e0
  INNER JOIN [[analytics]].StudyPlanExplorer_Courses fc
          ON fc.course_id = e0.doc_id
  INNER JOIN [[search]].Index_D_Category_L_Category_T_ORG e1
          ON e0.link_id = e1.doc_id AND e1.depth = 3
  INNER JOIN [[search]].Index_D_Category_L_Category_T_ORG e2
          ON e1.link_id = e2.doc_id AND e2.depth = 2
       WHERE e0.depth = 4
         AND e0.semantic_score >= 1/4
),
category_groups AS (
      SELECT course_id, category_id_2, category_id_3,
             SUM(leaf_score) AS sum_score,
             SUBSTRING_INDEX(GROUP_CONCAT(category_id_4 ORDER BY leaf_score DESC SEPARATOR ';'), ';', 3) AS top_leaves
        FROM sem_leaves
    GROUP BY course_id, category_id_2, category_id_3
      HAVING sum_score >= 1/3
),
totals AS (
      SELECT g.*, MAX(sum_score) OVER (PARTITION BY course_id, category_id_2) AS total_score_2
        FROM category_groups g
),
ranked AS (
      SELECT t.*,
             DENSE_RANK() OVER (PARTITION BY course_id ORDER BY total_score_2 DESC) AS rank_2,
             ROW_NUMBER() OVER (PARTITION BY course_id, category_id_2 ORDER BY sum_score DESC, category_id_3) AS rank_3
        FROM totals t
),
displayed AS (
      SELECT course_id, category_id_2, category_id_3, top_leaves, sum_score, total_score_2
        FROM ranked
       WHERE rank_2 <= 3
         AND rank_3 <= 3
)
SELECT d.course_id,
       leaves.category_id_4 AS category_id,
       nc4.name AS category_name,
       4 AS category_depth,
       d.category_id_3 AS parent_category_id,
       d.sum_score AS score
  FROM displayed d
 INNER JOIN JSON_TABLE(CONCAT('["', REPLACE(d.top_leaves, ';', '","'), '"]'),
                       '$[*]' COLUMNS (category_id_4 VARCHAR(255) PATH '$')) leaves
 LEFT JOIN [[ontology]].Nodes_N_Category nc4
        ON nc4.object_id = leaves.category_id_4
UNION ALL
SELECT d.course_id, d.category_id_3, nc3.name, 3, d.category_id_2, d.sum_score
  FROM displayed d
 LEFT JOIN [[ontology]].Nodes_N_Category nc3
        ON nc3.object_id = d.category_id_3
UNION ALL
SELECT d.course_id, d.category_id_2, nc2.name, 2, NULL, d.total_score_2
  FROM displayed d
 LEFT JOIN [[ontology]].Nodes_N_Category nc2
        ON nc2.object_id = d.category_id_2;

-- -----------------------------------------------------------------------------
-- 5. Instructors: course-to-teacher relationships, one row per person and year.
--    The assignment year is edge-scoped; conversion only accepts teachers from
--    the same vintage as each placement rather than inventing assignments.
-- -----------------------------------------------------------------------------
  DROP TABLE IF EXISTS [[analytics]].StudyPlanExplorer_Instructors;
CREATE TABLE [[analytics]].StudyPlanExplorer_Instructors (KEY course_id (course_id), KEY academic_year (academic_year)) AS
      SELECT e.from_object_id AS course_id,
             y.field_value AS academic_year,
             e.to_object_id AS person_id,
             p.name_en_value AS instructor_name_en,
             p.name_fr_value AS instructor_name_fr
        FROM [[registry]].Edges_N_Object_N_Object_T_ChildToParent e
  INNER JOIN [[registry]].Data_N_Object_N_Object_T_CustomFields y
          ON (y.from_object_type, y.from_object_id, y.to_object_type, y.to_object_id, y.context) =
             (e.from_object_type, e.from_object_id, e.to_object_type, e.to_object_id, e.context)
         AND y.field_name = 'teaching_assignment_year'
   LEFT JOIN [[registry]].Data_N_Object_T_PageProfile p
          ON ('Person', e.to_object_id) = (p.object_type, p.object_id)
       WHERE (e.from_object_type, e.to_object_type, e.context) = ('Course', 'Person', 'teacher')
         AND e.record_deleted = 0
         AND y.field_value IS NOT NULL;

-- -----------------------------------------------------------------------------
-- 6. Similarities: directed course-to-course semantic scores, both endpoints
--    inside the exported course set (storage holds one direction per pair)
-- -----------------------------------------------------------------------------
  DROP TABLE IF EXISTS [[analytics]].StudyPlanExplorer_Similarities;
CREATE TABLE [[analytics]].StudyPlanExplorer_Similarities (KEY from_course_id (from_course_id), KEY to_course_id (to_course_id)) AS
      SELECT m.from_object_id AS from_course_id,
             m.to_object_id AS to_course_id,
             m.score AS semantic_score
        FROM [[graph_cache]].Edges_N_Object_N_Object_T_ScoresMatrix_Education_AS_RUST m
  INNER JOIN [[analytics]].StudyPlanExplorer_Courses c1
          ON m.from_object_id = c1.course_id
  INNER JOIN [[analytics]].StudyPlanExplorer_Courses c2
          ON m.to_object_id = c2.course_id
       WHERE (m.from_object_type, m.to_object_type) = ('Course', 'Course')
         AND m.deleted = 0;

-- -----------------------------------------------------------------------------
-- 7. Cleanup: drop the intermediate latest-year helper table
-- -----------------------------------------------------------------------------
  DROP TABLE IF EXISTS [[analytics]].StudyPlanExplorer_Membership_LY;
