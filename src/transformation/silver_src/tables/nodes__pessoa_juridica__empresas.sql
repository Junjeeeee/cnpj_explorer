SELECT 
    origin_id,
    node_id,
    hash_id,
    'pessoa_juridica' AS node_type,
    razao_social,
    natureza_juridica,
    qualificacao_responsavel,
    
    -- Pega tudo antes da vírgula e converte para Inteiro
    CAST(SPLIT(capital_social, ',')[0] AS INT) AS capital_social,
    
    porte_empresa,
    
    -- Reservando colunas tributárias com os tipos corretos
    CAST(NULL AS BOOLEAN) AS opcao_pelo_simples,
    CAST(NULL AS DATE) AS data_opcao_simples,
    CAST(NULL AS DATE) AS data_exclusao_simples,
    CAST(NULL AS BOOLEAN) AS opcao_pelo_mei,
    CAST(NULL AS DATE) AS data_opcao_mei,
    CAST(NULL AS DATE) AS data_exclusao_mei,
    
    CAST('{safra_atual}-01' AS DATE) AS safra_dados,
    current_timestamp() AS updated_at
FROM vw_bronze_empresas