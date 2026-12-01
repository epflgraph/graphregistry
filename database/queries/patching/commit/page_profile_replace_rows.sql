-- Update only common business payload on materialized page profiles with matching object keys.
UPDATE [[graphsearch_prod_mirror]].Data_N_Object_T_PageProfile p
INNER JOIN [[graphsearch_test]].Data_N_Object_T_PageProfile t
    USING (object_type, object_id)
       SET [[update_set_clause]]
     WHERE [[changed_condition]];
