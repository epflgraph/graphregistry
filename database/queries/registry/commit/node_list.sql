    -- List one deterministic, bounded page of non-deleted registry nodes.
    -- The caller requests one lookahead row to determine whether another page exists.
SELECT object_type, object_id
  FROM [[registry]].Nodes_N_Object
 WHERE object_type = '[[object_type]]'
   AND object_id LIKE '[[id_pattern]]'
   AND record_deleted = 0
 ORDER BY object_id
 LIMIT [[limit]] OFFSET [[offset]];
