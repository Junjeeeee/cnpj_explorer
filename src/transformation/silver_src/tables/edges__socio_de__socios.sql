WITH pre_processamento AS (
    SELECT 
        -- 1. Determina o tipo exato do sócio
        CASE 
            WHEN identificador_socio = '2' THEN 'pessoa_fisica'
            ELSE 'pessoa_juridica'
        END AS src_type,
        
        -- 2. Resolução de Entidade: Se o CNPJ do sócio tiver 14 dígitos, extrai a raiz (8 dígitos)
        CASE 
            WHEN length(cnpj_cpf_socio) = 14 THEN substring(cnpj_cpf_socio, 1, 8)
            ELSE coalesce(cnpj_cpf_socio, concat(cnpj_basico, nome_socio_razao_social))
        END AS resolved_origin_id,
        
        cnpj_basico,
        qualificacao_socio,
        data_entrada_sociedade,
        faixa_etaria
    FROM vw_bronze_socios
),
arestas_unicas AS (
    SELECT
        -- Construção segura dos IDs dos Nós com base na origem resolvida
        concat(resolved_origin_id, '_', src_type) AS src_node_id,
        xxhash64(concat(resolved_origin_id, '_', src_type)) AS src_hash_id,
        src_type,
        
        -- Target (Apenas o CNPJ Raiz de 8 dígitos)
        concat(cnpj_basico, '_', 'pessoa_juridica') AS tgt_node_id,
        xxhash64(concat(cnpj_basico, '_', 'pessoa_juridica')) AS tgt_hash_id,
        'pessoa_juridica' AS tgt_type,
        
        qualificacao_socio,
        data_entrada_sociedade,
        faixa_etaria,
        
        -- Dedup por relacionamento único entre a origem tratada e o destino
        ROW_NUMBER() OVER(
            PARTITION BY concat(resolved_origin_id, '_', cnpj_basico) 
            ORDER BY data_entrada_sociedade DESC
        ) as rn
    FROM pre_processamento
)
SELECT 
    -- 3. ID da Aresta derivado dos nós finais, evitando nós órfãos
    xxhash64(concat('socio_de_', src_node_id, '_', tgt_node_id)) AS edge_hash_id,
    concat('socio_de_', src_node_id, '_', tgt_node_id) AS edge_id,
    'socio_de' AS edge_type,
    src_node_id,
    src_hash_id,
    src_type,
    tgt_node_id,
    tgt_hash_id,
    tgt_type,
    qualificacao_socio,
    TO_DATE(NULLIF(data_entrada_sociedade,'00000000'),'yyMMdd') as data_entrada_sociedade,
    faixa_etaria,
    CAST('{safra_atual}-01' AS DATE) AS safra_dados,
    current_timestamp() AS updated_at
FROM arestas_unicas 
WHERE rn = 1
