WITH telefones_unificados AS (
    SELECT 
        node_id, 
        hash_id, 
        -- Junta o DDD e o Telefone, tratando nulos e espaços vazios
        CONCAT(COALESCE(TRIM(ddd_1), ''), COALESCE(TRIM(telefone_1), '')) AS telefone, 
        'primario' AS tipo_telefone
    FROM vw_bronze_estabelecimentos 
    WHERE telefone_1 IS NOT NULL AND TRIM(telefone_1) != ''
    
    UNION ALL
    
    SELECT 
        node_id, 
        hash_id, 
        -- Faz o mesmo para o telefone secundário
        CONCAT(COALESCE(TRIM(ddd_2), ''), COALESCE(TRIM(telefone_2), '')) AS telefone, 
        'secundario' AS tipo_telefone
    FROM vw_bronze_estabelecimentos 
    WHERE telefone_2 IS NOT NULL AND TRIM(telefone_2) != ''
),
telefones_deduplicados AS (
    SELECT 
        node_id, 
        hash_id, 
        telefone, 
        tipo_telefone,
        -- Prioriza o 'primario' se o mesmo número aparecer duas vezes para a mesma empresa
        ROW_NUMBER() OVER(PARTITION BY node_id, telefone ORDER BY tipo_telefone ASC) as rn
    FROM telefones_unificados 
)   
SELECT 
    -- ID unificado da aresta
    xxhash64(CONCAT_WS('_', 'tem_telefone', node_id, telefone)) AS edge_hash_id,
    CONCAT_WS('_', 'tem_telefone', node_id, telefone) AS edge_id,
    'tem_telefone' AS edge_type,
    tipo_telefone,
    
    -- Source (O Estabelecimento)
    node_id AS src_node_id,
    hash_id AS src_hash_id,
    'estabelecimento' AS src_type,
    
    -- Target (O Telefone)
    CONCAT_WS('_', telefone, 'telefone') AS tgt_node_id,
    xxhash64(CONCAT_WS('_', telefone, 'telefone')) AS tgt_hash_id,
    'telefone' AS tgt_type,
    
    CAST('{safra_atual}-01' AS DATE) AS safra_dados,
    current_timestamp() AS updated_at
FROM telefones_deduplicados
WHERE rn = 1