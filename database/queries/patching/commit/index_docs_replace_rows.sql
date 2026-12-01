-- Update only common business payload on documents with matching business keys.
UPDATE [[graphsearch_prod_mirror]].Index_D_[[doc_type]] p
INNER JOIN [[graphsearch_test]].Index_D_[[doc_type]] t
    USING (doc_type, doc_id)
       SET [[update_set_clause]]
     WHERE [[changed_condition]];
