MERGE INTO delta.`{caminho_silver_cnpj_raiz}` AS tgt
USING vw_bronze_simples AS src
ON tgt.origin_id = src.origin_id
WHEN MATCHED THEN
  UPDATE SET 
    tgt.opcao_pelo_simples = CASE WHEN src.opcao_pelo_simples = 'S' THEN TRUE WHEN src.opcao_pelo_simples = 'N' THEN FALSE ELSE NULL END,
    tgt.data_opcao_simples = to_date(NULLIF(src.data_opcao_simples, '00000000'), 'yyyyMMdd'),
    tgt.data_exclusao_simples = to_date(NULLIF(src.data_exclusao_simples, '00000000'), 'yyyyMMdd'),
    tgt.opcao_pelo_mei = CASE WHEN src.opcao_pelo_mei = 'S' THEN TRUE WHEN src.opcao_pelo_mei = 'N' THEN FALSE ELSE NULL END,
    tgt.data_opcao_mei = to_date(NULLIF(src.data_opcao_mei, '00000000'), 'yyyyMMdd'),
    tgt.data_exclusao_mei = to_date(NULLIF(src.data_exclusao_mei, '00000000'), 'yyyyMMdd'),
    tgt.updated_at = current_timestamp()