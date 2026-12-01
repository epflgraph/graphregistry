-- Insert source-only documents, including their business keys and source payload.
INSERT INTO [[graphsearch_prod_mirror]].Index_D_[[doc_type]]
            ([[insert_columns]])
      SELECT [[select_columns]]
        FROM [[graphsearch_test]].Index_D_[[doc_type]] t
   LEFT JOIN [[graphsearch_prod_mirror]].Index_D_[[doc_type]] p
       USING (doc_type, doc_id)
       WHERE p.doc_id IS NULL;
