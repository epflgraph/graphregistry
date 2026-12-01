-- Update only common business payload on document links with matching full keys.
UPDATE [[graphsearch_prod_mirror]].Index_D_[[doc_type]]_L_[[link_type]]_T_[[sem_or_org]][[special_suffix]] p
INNER JOIN [[graphsearch_test]].Index_D_[[doc_type]]_L_[[link_type]]_T_[[sem_or_org]][[special_suffix]] t
    USING (doc_type, doc_id, link_type, link_subtype, link_id)
       SET [[update_set_clause]]
     WHERE [[changed_condition]];
