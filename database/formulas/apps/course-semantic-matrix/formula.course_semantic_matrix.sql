
  DROP TABLE [[analytics]].Traversal_Course_StudyPlan_NO_LY;
CREATE TABLE [[analytics]].Traversal_Course_StudyPlan_NO_LY (KEY course_id (course_id), KEY study_plan_id (study_plan_id), KEY study_plan_short (study_plan_short)) AS
      SELECT e.from_object_id AS course_id,
             p1.name_en_value AS course_name,
             e.to_object_id AS study_plan_id,
             REGEXP_REPLACE(to_object_id, '-[0-9]{4}-[0-9]{4}$', '') AS study_plan_short,
             REGEXP_SUBSTR( to_object_id,  '[0-9]{4}-[0-9]{4}$'    ) AS study_plan_year,
             p2.name_en_value AS study_plan_name,
             c.field_value AS study_plan_level
        FROM [[registry]].Edges_N_Object_N_Object_T_ChildToParent e
   LEFT JOIN [[registry]].Data_N_Object_T_CustomFields c
          ON e.to_object_id = c.object_id
   LEFT JOIN [[registry]].Data_N_Object_T_PageProfile p1
          ON ('Course', e.from_object_id) = (p1.object_type, p1.object_id)
   LEFT JOIN [[registry]].Data_N_Object_T_PageProfile p2
          ON ('StudyPlan', e.to_object_id) = (p2.object_type, p2.object_id)
       WHERE (e.from_object_type, e.to_object_type) = ('Course', 'StudyPlan')
         AND c.object_type = 'StudyPlan'
         AND c.field_language = 'en'
         AND c.field_name = 'level';

  DROP TABLE [[analytics]].Traversal_Course_StudyPlan_LY;
CREATE TABLE [[analytics]].Traversal_Course_StudyPlan_LY (KEY course_id (course_id), KEY study_plan_short (study_plan_short)) AS
      SELECT course_id, study_plan_short, MAX(study_plan_year) AS study_plan_year_latest
        FROM [[analytics]].Traversal_Course_StudyPlan_NO_LY
    GROUP BY course_id, study_plan_short;

  DROP TABLE [[analytics]].Traversal_Course_StudyPlan;
CREATE TABLE [[analytics]].Traversal_Course_StudyPlan (KEY course_id (course_id), KEY study_plan_short (study_plan_short)) AS
      SELECT n.course_id, course_name, n.study_plan_short, l.study_plan_year_latest, study_plan_name, study_plan_level
        FROM [[analytics]].Traversal_Course_StudyPlan_NO_LY n
  INNER JOIN [[analytics]].Traversal_Course_StudyPlan_LY l
          ON n.course_id = l.course_id
         AND n.study_plan_short = l.study_plan_short
         AND n.study_plan_year = l.study_plan_year_latest;

  DROP TABLE [[analytics]].Course_to_Course_Matrix;
CREATE TABLE [[analytics]].Course_to_Course_Matrix (
             KEY from_course_code (from_course_code),
             KEY from_study_plan_name (from_study_plan_name),
             KEY to_course_code (to_course_code),
             KEY to_study_plan_name (to_study_plan_name)
           ) AS
SELECT DISTINCT m.from_object_id            AS from_course_code,
             t1.course_name              AS from_course_name,
             t1.study_plan_name          AS from_study_plan_name,
             t1.study_plan_year_latest   AS from_study_plan_latest_year,
             t1.study_plan_level         AS from_study_plan_level,
             m.to_object_id              AS to_course_code,
             t2.course_name              AS to_course_name,
             t2.study_plan_name          AS to_study_plan_name,
             t2.study_plan_year_latest   AS to_study_plan_latest_year,
             t2.study_plan_level         AS to_study_plan_level,
             m.score                     AS semantic_score
        FROM [[graph_cache]].Edges_N_Object_N_Object_T_ScoresMatrix_Education_AS_RUST m
   LEFT JOIN [[analytics]].Traversal_Course_StudyPlan t1
          ON m.from_object_id = t1.course_id
   LEFT JOIN [[analytics]].Traversal_Course_StudyPlan t2
          ON m.to_object_id = t2.course_id
       WHERE (m.from_object_type, m.to_object_type) = ('Course', 'Course');
