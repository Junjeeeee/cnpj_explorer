WITH pf_distintos AS (
    -- 1. Garante uma única linha por Pessoa Física e limpa o nome
    SELECT DISTINCT
        CASE 
            WHEN length(cnpj_cpf_socio) = 14 THEN substring(cnpj_cpf_socio, 1, 8)
            ELSE coalesce(cnpj_cpf_socio, concat(cnpj_basico, nome_socio_razao_social))
        END AS resolved_origin_id,
        upper(trim(nome_socio_razao_social)) AS nome_limpo
    FROM vw_bronze_socios
    WHERE identificador_socio = '2'
),
pf_contagem_homonimos AS (
    -- 2. Conta quantas pessoas físicas diferentes compartilham o mesmo nome
    SELECT 
        resolved_origin_id,
        nome_limpo,
        COUNT(*) OVER(PARTITION BY nome_limpo) as qtd_pessoas_com_esse_nome
    FROM pf_distintos
),
pf_unicos AS (
    -- 3. Filtra apenas os nomes que não possuem homônimos na base de sócios
    SELECT 
        concat(resolved_origin_id, '_pessoa_fisica') AS src_node_id,
        xxhash64(concat(resolved_origin_id, '_pessoa_fisica')) AS src_hash_id,
        'pessoa_fisica' AS src_type,
        nome_limpo
    FROM pf_contagem_homonimos
    WHERE qtd_pessoas_com_esse_nome = 1
),

mei_distintos AS (
    -- 4. Extrai os MEIs limpando o CPF do final da Razão Social
    SELECT DISTINCT
        e.cnpj_basico,
        REGEXP_REPLACE(upper(trim(e.razao_social)), '\\s*[0-9]+$', '') AS nome_limpo
    FROM vw_bronze_empresas e
    INNER JOIN vw_bronze_simples s 
        ON e.origin_id = s.origin_id
    WHERE s.opcao_pelo_mei = 'S'
),
mei_contagem_homonimos AS (
    -- 5. Conta quantos MEIs diferentes compartilham o mesmo nome limpo
    SELECT 
        cnpj_basico,
        nome_limpo,
        COUNT(*) OVER(PARTITION BY nome_limpo) as qtd_meis_com_esse_nome
    FROM mei_distintos
),
mei_unicos AS (
    -- 6. Filtra apenas os MEIs sem repetição de nomes
    SELECT 
        concat(cnpj_basico, '_pessoa_juridica') AS tgt_node_id,
        xxhash64(concat(cnpj_basico, '_pessoa_juridica')) AS tgt_hash_id,
        'pessoa_juridica' AS tgt_type,
        nome_limpo
    FROM mei_contagem_homonimos
    WHERE qtd_meis_com_esse_nome = 1
),

arestas_mei AS (
    -- 7. O Match Seguro: Liga a PF Única ao MEI Único
    SELECT
        pf.src_node_id,
        pf.src_hash_id,
        pf.src_type,
        mei.tgt_node_id,
        mei.tgt_hash_id,
        mei.tgt_type,
        '49' AS qualificacao_socio, -- Código padrão da RFB para Sócio-Administrador
        CAST(NULL AS DATE) AS data_entrada_sociedade,
        CAST(NULL AS STRING) AS faixa_etaria
    FROM pf_unicos pf
    INNER JOIN mei_unicos mei 
        ON pf.nome_limpo = mei.nome_limpo
)

-- 8. Projeção Final alinhada com o schema edges__socio_de
SELECT 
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
    data_entrada_sociedade,
    faixa_etaria,
    CAST('{safra_atual}-01' AS DATE) AS safra_dados,
    current_timestamp() AS updated_at
FROM arestas_mei;
