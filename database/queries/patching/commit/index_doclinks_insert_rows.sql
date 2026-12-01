-- Insert source-only document links, including all business-key components.
INSERT INTO [[graphsearch_prod_mirror]].Index_D_[[doc_type]]_L_[[link_type]]_T_[[sem_or_org]][[special_suffix]]
            ([[insert_columns]])
      SELECT [[select_columns]]
        FROM [[graphsearch_test]].Index_D_[[doc_type]]_L_[[link_type]]_T_[[sem_or_org]][[special_suffix]] t
   LEFT JOIN [[graphsearch_prod_mirror]].Index_D_[[doc_type]]_L_[[link_type]]_T_[[sem_or_org]][[special_suffix]] p
       USING (doc_type, doc_id, link_type, link_subtype, link_id)
       WHERE p.doc_id IS NULL;
