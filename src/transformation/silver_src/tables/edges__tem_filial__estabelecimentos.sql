SELECT 
    -- ID unificado da aresta (Aqui o 0001 faz sentido se você quiser garantir unicidade usando o ID do estabelecimento, mas o ideal é usar o node_id do destino direto)
    xxhash64(CONCAT_WS('_', 'tem_filial', cnpj_basico, node_id)) AS edge_hash_id,
    CONCAT_WS('_', 'tem_filial', cnpj_basico, node_id) AS edge_id,
    'tem_filial' AS edge_type,
    
    -- Source (A Pessoa Jurídica / CNPJ Raiz - CORRIGIDO!)
    CONCAT_WS('_', cnpj_basico, 'pessoa_juridica') AS src_node_id,
    xxhash64(CONCAT_WS('_', cnpj_basico, 'pessoa_juridica')) AS src_hash_id,
    'pessoa_juridica' AS src_type,
    
    -- Target (O Estabelecimento específico)
    node_id AS tgt_node_id,
    hash_id AS tgt_hash_id,
    'estabelecimento' AS tgt_type,
    
    CAST('{safra_atual}-01' AS DATE) AS safra_dados,
    current_timestamp() AS updated_at
FROM vw_bronze_estabelecimentos