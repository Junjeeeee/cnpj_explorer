WITH socios_unicos AS (
    SELECT 
        origin_id,
        node_id,
        hash_id,
        nome_socio_razao_social AS nome,
        faixa_etaria,
        representante_legal,
        nome_representante,
        qualificacao_representante_legal,
        
        -- Ignora nulos, vazios e a máscara de asteriscos da Receita
        CASE 
            WHEN representante_legal IS NOT NULL 
                 AND TRIM(representante_legal) != '' 
                 AND representante_legal != '***000000**' 
            THEN TRUE 
            ELSE FALSE 
        END AS menor_de_idade,
        
        ROW_NUMBER() OVER(PARTITION BY node_id ORDER BY data_entrada_sociedade DESC) as rn
    FROM vw_bronze_socios
    WHERE identificador_socio = '2'
)
SELECT 
    origin_id,
    node_id,
    hash_id,
    'pessoa_fisica' AS node_type,
    nome,
    faixa_etaria,
    representante_legal,
    nome_representante,
    qualificacao_representante_legal,
    menor_de_idade,
    CAST('{safra_atual}-01' AS DATE) AS safra_dados,
    current_timestamp() AS updated_at
FROM socios_unicos
WHERE rn = 1