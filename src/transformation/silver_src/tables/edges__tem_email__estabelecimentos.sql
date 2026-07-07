SELECT DISTINCT
    xxhash64(CONCAT_WS('_', node_id, correio_eletronico)) AS edge_hash_id,
    CONCAT_WS('_', node_id, correio_eletronico) AS edge_id,
    'tem_email' AS edge_type,
    
    node_id AS src_node_id,
    hash_id AS src_hash_id,
    'estabelecimento' AS src_type,
    
    CONCAT_WS('_','tem_email', correio_eletronico, 'email') AS tgt_node_id,
    xxhash64(CONCAT_WS('_','tem_email', correio_eletronico, 'email')) AS tgt_hash_id,
    'email' AS tgt_type,
    
    CAST('{safra_atual}-01' AS DATE) AS safra_dados,
    current_timestamp() AS updated_at
FROM vw_bronze_estabelecimentos
WHERE correio_eletronico IS NOT NULL AND TRIM(correio_eletronico) != ''