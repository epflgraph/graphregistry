-- Insert source-only materialized page profiles with object keys and source payload.
INSERT INTO [[graphsearch_prod_mirror]].Data_N_Object_T_PageProfile
            ([[insert_columns]])
      SELECT [[select_columns]]
        FROM [[graphsearch_test]].Data_N_Object_T_PageProfile t
   LEFT JOIN [[graphsearch_prod_mirror]].Data_N_Object_T_PageProfile p
       USING (object_type, object_id)
       WHERE p.object_id IS NULL;
