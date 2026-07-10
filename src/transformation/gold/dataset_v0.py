import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from dotenv import load_dotenv

load_dotenv()
DATA_PATH = os.getenv("DATA_PATH", "./dados")
STG_NODES_PATH = f"{DATA_PATH}/silver/silver_stg/nodes"
STG_EDGES_PATH = f"{DATA_PATH}/silver/silver_stg/edges"
SILVER_SRC_PATH = f"{DATA_PATH}/silver/silver_src"
GOLD_FEATURES_PATH = f"{DATA_PATH}/gold/abt_falencias_empresas"

def criar_features_topologicas():
    print(f"{'='*50}\n🧠 INICIANDO FEATURE ENGINEERING (GOLD)\n{'='*50}")

    spark = SparkSession.builder \
        .appName("Graph_Feature_Engineering_Gold") \
        .config("spark.driver.memory", "8g") \
        .config("spark.executor.memory", "8g") \
        .config("spark.sql.shuffle.partitions", "100") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    # TODO: Trocar para a safra real que estiveres a usar na hora de correr
    safra_alvo = "2024-01-01"
    safra_date = F.to_date(F.lit(safra_alvo))

    print(f"🎯 Safra Alvo: {safra_alvo}")

    df_nodes_full = spark.read.format("delta").load(STG_NODES_PATH)
    df_nodes = df_nodes_full.filter(F.col("safra_dados") == safra_alvo)
    df_edges = spark.read.format("delta").load(STG_EDGES_PATH).filter(F.col("safra_dados") == safra_alvo)

    pj_src = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_juridica").filter(F.col("safra_dados") == safra_alvo)
    pf_src = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_fisica").filter(F.col("safra_dados") == safra_alvo)
    estab_src = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/estabelecimento").filter(F.col("safra_dados") == safra_alvo)

    # =========================================================================
    # CÓDIGOS DE FALÊNCIA / BAIXA NEGATIVA (Baseado no dicionário RFB Oficial)
    # =========================================================================
    MOTIVOS_FALENCIA_BAIXA = [
        "01", "05", "06", "10",  # Falências e Liquidações (Fim definitivo)
        "13", "14", "15",        # Omissões e Inexistência de facto
        "61", "63", "64", "66"   # Fraudes, Inaptidões, Desaparecimento
    ]
    # Obs: Ignoramos 02, 03, 04, 07 pois são M&A e Reestruturações saudáveis.
    # Obs 2: Removidos 71, 73 e 74 por delay administrativo da Receita (Prevenção de Data Leakage)

    # -------------------------------------------------------------------------
    # INFRAESTRUTURA BÁSICA E CONTATOS (Partilhado para todos os grupos)
    # -------------------------------------------------------------------------
    filiais = df_edges.filter(F.col("edge_type") == "tem_filial") \
        .select(F.col("src").alias("empresa_id"), F.col("dst").alias("estab_id"))

    estab_status = estab_src.withColumnRenamed("hash_id", "estab_id") \
        .select("estab_id", "matriz", "situacao_cadastral", "motivo_situacao_cadastral", "data_situacao_cadastral", "data_inicio_atividade", "cnae_fiscal_principal", "municipio", "bairro")

    matrizes_attr = filiais.join(estab_status, on="estab_id", how="inner") \
        .filter(F.col("matriz") == True) \
        .select("empresa_id", "situacao_cadastral", "motivo_situacao_cadastral", "data_situacao_cadastral", "data_inicio_atividade", "cnae_fiscal_principal", "municipio", "bairro")

    pj_base_info = pj_src.withColumnRenamed("hash_id", "empresa_id").select(
        "empresa_id", "natureza_juridica", "capital_social", "porte_empresa",
        "opcao_pelo_simples", "data_opcao_simples", "data_exclusao_simples",
        "opcao_pelo_mei", "data_opcao_mei", "data_exclusao_mei"
    )
    
    # Pré-cálculo dos Contatos Diretos (Será usado no G1, G2 e G3)
    contatos_diretos = df_edges.filter(F.col("edge_type").isin(["tem_telefone", "tem_email", "tem_cep"])) \
        .select(F.col("src").alias("estab_id"), F.col("dst").alias("contato_id"), F.col("edge_type")) \
        .join(filiais, on="estab_id", how="inner") \
        .join(df_nodes.withColumnRenamed("id", "contato_id").select("contato_id", "degree"), on="contato_id", how="inner")

    empresa_metricas_contato = contatos_diretos.groupBy("empresa_id").agg(
        F.avg(F.when(F.col("edge_type") == "tem_telefone", F.col("degree"))).alias("grau_medio_telefone"),
        F.avg(F.when(F.col("edge_type") == "tem_cep", F.col("degree"))).alias("grau_medio_cep"),
        F.avg(F.when(F.col("edge_type") == "tem_email", F.col("degree"))).alias("grau_medio_email")
    )

    # TARGET E ATRIBUTOS DA EMPRESA
    df_matrizes = df_nodes.filter(F.col("node_type") == "pessoa_juridica").select(F.col("id").alias("empresa_id")) \
        .join(matrizes_attr, on="empresa_id", how="left") \
        .join(pj_base_info, on="empresa_id", how="left") \
        .select(
            "empresa_id",
            F.when(F.col("motivo_situacao_cadastral").isin(MOTIVOS_FALENCIA_BAIXA), 1).otherwise(0).alias("y_falencia"),
            F.col("capital_social").alias("empresa_capital_social"),
            F.col("porte_empresa").alias("empresa_porte"),
            F.col("cnae_fiscal_principal").alias("empresa_cnae"),
            F.col("municipio").alias("empresa_municipio"),
            F.col("bairro").alias("empresa_bairro"),
            F.col("natureza_juridica").alias("empresa_natureza_juridica"),
            F.round(F.months_between(safra_date, F.coalesce(F.to_date(F.col("data_inicio_atividade"), "yyyyMMdd"), F.to_date(F.col("data_inicio_atividade"), "yyyy-MM-dd"))), 1).alias("empresa_meses_fundacao"),
            F.col("opcao_pelo_simples").alias("empresa_opcao_simples"),
            F.round(F.months_between(safra_date, F.col("data_opcao_simples")), 1).alias("empresa_meses_opcao_simples"),
            F.when(F.col("data_exclusao_simples").isNotNull(), True).otherwise(False).alias("empresa_optou_sair_simples"),
            F.round(F.months_between(safra_date, F.col("data_exclusao_simples")), 1).alias("empresa_meses_exclusao_simples"),
            F.col("opcao_pelo_mei").alias("empresa_opcao_mei"),
            F.round(F.months_between(safra_date, F.col("data_opcao_mei")), 1).alias("empresa_meses_opcao_mei"),
            F.when(F.col("data_exclusao_mei").isNotNull(), True).otherwise(False).alias("empresa_optou_sair_mei"),
            F.round(F.months_between(safra_date, F.col("data_exclusao_mei")), 1).alias("empresa_meses_exclusao_mei")
        )

    # -------------------------------------------------------------------------
    # MÓDULO A: GRUPO 2 (Nó original e Estabelecimentos/Sócios Diretos)
    # -------------------------------------------------------------------------
    print("⏳ Simulando BFS: Extraindo Grupo 2 (Distância 0/1)...")
    socios_diretos = df_edges.filter(F.col("edge_type") == "socio_de") \
        .select(F.col("dst").alias("empresa_id"), F.col("src").alias("socio_id"), F.col("qualificacao").alias("qualificacao_socio"))

    stg_socios = df_nodes.withColumnRenamed("id", "socio_id").select("socio_id", "node_type")
    pf_age = pf_src.withColumnRenamed("hash_id", "socio_id").select("socio_id", F.col("faixa_etaria").cast("int"))

    socios_attr = socios_diretos.join(stg_socios, on="socio_id", how="inner").join(pf_age, on="socio_id", how="left")

    g2_features = socios_attr.groupBy("empresa_id").agg(
        F.sum(F.when(F.col("node_type") == "pessoa_fisica", 1).otherwise(0)).alias("g2_qtd_socios_pf"),
        F.sum(F.when(F.col("node_type") == "pessoa_juridica", 1).otherwise(0)).alias("g2_qtd_socios_pj"),
        F.expr("percentile_approx(faixa_etaria, 0.5)").alias("g2_idade_mediana_socios"),
        F.sum(F.when(F.col("faixa_etaria").isin([1, 2]), 1).otherwise(0)).alias("g2_qtd_menores_idade"),
        F.first(F.when(F.col("qualificacao_socio").isin(["05", "16", "49"]), F.col("faixa_etaria")), ignorenulls=True).alias("g2_idade_socio_admin"),
        F.first(F.when(F.col("qualificacao_socio").isin(["05", "16", "49"]), F.col("qualificacao_socio")), ignorenulls=True).alias("g2_qualificacao_socio_admin")
    )

    filiais_attr = filiais.join(estab_status, on="estab_id", how="inner")
    
    g2_filiais_agg = filiais_attr.groupBy("empresa_id").agg(
        F.sum(F.when(F.col("motivo_situacao_cadastral").isin(MOTIVOS_FALENCIA_BAIXA), 1).otherwise(0)).alias("g2_qtd_filiais_falidas")
    )

    g2_contatos = empresa_metricas_contato.select(
        F.col("empresa_id"),
        F.col("grau_medio_telefone").alias("g2_grau_medio_telefone"),
        F.col("grau_medio_cep").alias("g2_grau_medio_cep"),
        F.col("grau_medio_email").alias("g2_grau_medio_email")
    )
    
    g2_final = g2_features.join(g2_contatos, on="empresa_id", how="left").join(g2_filiais_agg, on="empresa_id", how="left")

    # -------------------------------------------------------------------------
    # MÓDULO B: GRUPO 1 (Expansão até 4 Hops via Joins para simular a BFS)
    # -------------------------------------------------------------------------
    print("⏳ Simulando BFS: Extraindo Grupo 1 (Empresa Dist<3, Socio Dist<4)...")
    
    l1_socios = socios_diretos.select(F.col("empresa_id").alias("emp_origem"), F.col("socio_id").alias("socio_l1"))
    
    l2_empresas = l1_socios.join(socios_diretos, F.col("socio_l1") == F.col("socio_id"), "inner") \
        .select("emp_origem", F.col("empresa_id").alias("emp_l2")) \
        .filter(F.col("emp_origem") != F.col("emp_l2")).distinct()
        
    l3_socios = l2_empresas.join(socios_diretos, F.col("emp_l2") == F.col("empresa_id"), "inner") \
        .select("emp_origem", F.col("socio_id").alias("socio_l3")).distinct()
        
    l4_empresas = l3_socios.join(socios_diretos, F.col("socio_l3") == F.col("socio_id"), "inner") \
        .select("emp_origem", F.col("empresa_id").alias("emp_l4")) \
        .filter(F.col("emp_origem") != F.col("emp_l4")).distinct()

    g1_todas_empresas = l2_empresas.select("emp_origem", F.col("emp_l2").alias("emp_grupo")) \
        .union(l4_empresas.select("emp_origem", F.col("emp_l4").alias("emp_grupo"))).distinct()
        
    g1_todos_socios = l1_socios.select("emp_origem", F.col("socio_l1").alias("socio_grupo")) \
        .union(l3_socios.select("emp_origem", F.col("socio_l3").alias("socio_grupo"))).distinct()

    pj_base_attr = pj_src.withColumnRenamed("hash_id", "emp_grupo").select("emp_grupo", "opcao_pelo_mei", "opcao_pelo_simples", "porte_empresa", "capital_social")
    pj_attr = pj_base_attr.join(matrizes_attr.withColumnRenamed("empresa_id", "emp_grupo"), on="emp_grupo", how="left")
    empresas_grupo_attr = g1_todas_empresas.join(pj_attr, on="emp_grupo", how="inner")

    is_falida = F.col("motivo_situacao_cadastral").isin(MOTIVOS_FALENCIA_BAIXA)
    
    data_situacao_valida = F.coalesce(
        F.to_date(F.col("data_situacao_cadastral"), "yyyyMMdd"),
        F.to_date(F.col("data_situacao_cadastral"), "yyyy-MM-dd")
    )
    meses_desde_falencia = F.months_between(safra_date, data_situacao_valida)

    g1_features = empresas_grupo_attr.groupBy("emp_origem").agg(
        F.countDistinct("emp_grupo").alias("g1_qtd_empresas"),
        F.sum(F.when(is_falida, 1).otherwise(0)).alias("g1_qtd_falencias"),
        F.sum(F.when(is_falida & (meses_desde_falencia <= 6) & (meses_desde_falencia >= 0), 1).otherwise(0)).alias("g1_qtd_falencias_6m"),
        F.sum(F.when(is_falida & (meses_desde_falencia <= 12) & (meses_desde_falencia >= 0), 1).otherwise(0)).alias("g1_qtd_falencias_12m"),
        F.sum(F.when(F.col("opcao_pelo_mei") == True, 1).otherwise(0)).alias("g1_qtd_mei"),
        F.sum(F.when(F.col("opcao_pelo_simples") == True, 1).otherwise(0)).alias("g1_qtd_simples"),
        F.sum(F.when((F.col("opcao_pelo_mei") != True) & (F.col("opcao_pelo_simples") != True), 1).otherwise(0)).alias("g1_qtd_nem_mei_nem_simples"),
        F.expr("percentile_approx(CAST(porte_empresa AS DOUBLE), 0.5)").alias("g1_porte_mediano"),
        F.sum("capital_social").alias("g1_capital_social_soma"),
        F.avg("capital_social").alias("g1_capital_social_medio"),
        F.expr("percentile_approx(capital_social, 0.5)").alias("g1_capital_social_mediano"),
        F.sum(F.when((~is_falida) & (~F.col("situacao_cadastral").isin(["02", "04"])), 1).otherwise(0)).alias("g1_qtd_sit_dif_normal_falencia")
    )

    g1_socios_attr = g1_todos_socios.join(pf_age, g1_todos_socios.socio_grupo == pf_age.socio_id, "inner")
    g1_pessoas = g1_socios_attr.groupBy("emp_origem").agg(
        F.countDistinct("socio_grupo").alias("g1_qtd_pessoas_fisicas"),
        F.expr("percentile_approx(faixa_etaria, 0.5)").alias("g1_idade_mediana_pessoas"),
        F.sum(F.when(F.col("faixa_etaria").isin([1, 2]), 1).otherwise(0)).alias("g1_qtd_menores_idade")
    )

    g1_contatos_agg = g1_todas_empresas.join(empresa_metricas_contato, g1_todas_empresas.emp_grupo == empresa_metricas_contato.empresa_id, "inner") \
        .groupBy("emp_origem").agg(
            F.avg("grau_medio_telefone").alias("g1_grau_medio_telefone"),
            F.avg("grau_medio_cep").alias("g1_grau_medio_cep"),
            F.avg("grau_medio_email").alias("g1_grau_medio_email")
        )

    g1_conexoes_externas = l1_socios.join(socios_diretos, F.col("socio_l1") == F.col("socio_id"), "inner") \
        .filter(F.col("emp_origem") != F.col("empresa_id"))
        
    g1_ciclos_agg = g1_conexoes_externas.groupBy("emp_origem", "empresa_id") \
        .agg(F.countDistinct("socio_l1").alias("qtd_socios_compartilhados")) \
        .filter(F.col("qtd_socios_compartilhados") > 1) \
        .groupBy("emp_origem") \
        .agg(F.sum(F.col("qtd_socios_compartilhados") - 1).alias("g1_ciclos_societarios"))

    g1_final = g1_features.join(g1_ciclos_agg, on="emp_origem", how="left") \
                          .join(g1_pessoas, on="emp_origem", how="left") \
                          .join(g1_contatos_agg, on="emp_origem", how="left")

    # -------------------------------------------------------------------------
    # MÓDULO C: GRUPO 3 (Grafo de Contatos com Filtro <= 10 e Ciclos Refinados)
    # -------------------------------------------------------------------------
    print("⏳ Simulando BFS: Extraindo Grupo 3 (Regras Específicas Operacionais)...")

    contatos_limpos = df_nodes.filter(F.col("node_type").isin(["telefone", "email", "cep"])) \
        .filter(F.col("degree") <= 10).select(F.col("id").alias("contato_id"))

    estab_contato = df_edges.filter(F.col("edge_type").isin(["tem_telefone", "tem_email", "tem_cep"])) \
        .select(F.col("src").alias("estab_id"), F.col("dst").alias("contato_id")) \
        .join(contatos_limpos, on="contato_id", how="inner")

    empresa_estab = filiais.select("empresa_id", "estab_id")
    empresa_contato = empresa_estab.join(estab_contato, on="estab_id", how="inner").select("empresa_id", "contato_id").distinct()

    g3_conexoes_contato = empresa_contato.withColumnRenamed("empresa_id", "emp_origem") \
        .join(empresa_contato.withColumnRenamed("empresa_id", "emp_risco"), on="contato_id", how="inner") \
        .filter(F.col("emp_origem") != F.col("emp_risco"))

    todas_empresas_g3 = g1_todas_empresas.select("emp_origem", F.col("emp_grupo").alias("emp_alvo")) \
        .union(g3_conexoes_contato.select("emp_origem", F.col("emp_risco").alias("emp_alvo"))).distinct()

    pj_attr_g3 = pj_base_attr.join(matrizes_attr.withColumnRenamed("empresa_id", "emp_grupo"), on="emp_grupo", how="left") \
        .withColumnRenamed("emp_grupo", "emp_alvo")
    
    empresas_g3_attr = todas_empresas_g3.join(pj_attr_g3, on="emp_alvo", how="inner")

    g3_features = empresas_g3_attr.groupBy("emp_origem").agg(
        F.countDistinct("emp_alvo").alias("g3_qtd_empresas"),
        F.sum("capital_social").alias("g3_capital_social_soma"),
        F.sum(F.when(is_falida, 1).otherwise(0)).alias("g3_qtd_falencias"),
        F.sum(F.when(is_falida & (meses_desde_falencia <= 6) & (meses_desde_falencia >= 0), 1).otherwise(0)).alias("g3_qtd_falencias_6m"),
        F.sum(F.when(is_falida & (meses_desde_falencia <= 12) & (meses_desde_falencia >= 0), 1).otherwise(0)).alias("g3_qtd_falencias_12m"),
        F.sum(F.when(F.col("opcao_pelo_mei") == True, 1).otherwise(0)).alias("g3_qtd_mei"),
        F.sum(F.when(F.col("opcao_pelo_simples") == True, 1).otherwise(0)).alias("g3_qtd_simples"),
        F.sum(F.when((F.col("opcao_pelo_mei") != True) & (F.col("opcao_pelo_simples") != True), 1).otherwise(0)).alias("g3_qtd_nem_mei_nem_simples"),
        F.expr("percentile_approx(CAST(porte_empresa AS DOUBLE), 0.5)").alias("g3_porte_mediano"),
        F.avg("capital_social").alias("g3_capital_social_medio"),
        F.expr("percentile_approx(capital_social, 0.5)").alias("g3_capital_social_mediano"),
        F.sum(F.when((~is_falida) & (~F.col("situacao_cadastral").isin(["02", "04"])), 1).otherwise(0)).alias("g3_qtd_sit_dif_normal_falencia")
    )

    g3_todos_socios = todas_empresas_g3.join(socios_diretos.withColumnRenamed("empresa_id", "emp_alvo"), on="emp_alvo", how="inner")
    g3_socios_attr = g3_todos_socios.join(pf_age, on="socio_id", how="inner")
    
    g3_pessoas = g3_socios_attr.groupBy("emp_origem").agg(
        F.countDistinct("socio_id").alias("g3_qtd_pessoas_fisicas"),
        F.expr("percentile_approx(faixa_etaria, 0.5)").alias("g3_idade_mediana_pessoas"),
        F.sum(F.when(F.col("faixa_etaria").isin([1, 2]), 1).otherwise(0)).alias("g3_qtd_menores_idade")
    )

    g3_contatos_agg = todas_empresas_g3.join(empresa_metricas_contato, todas_empresas_g3.emp_alvo == empresa_metricas_contato.empresa_id, "inner") \
        .groupBy("emp_origem").agg(
            F.avg("grau_medio_telefone").alias("g3_grau_medio_telefone"),
            F.avg("grau_medio_cep").alias("g3_grau_medio_cep"),
            F.avg("grau_medio_email").alias("g3_grau_medio_email")
        )

    conexoes_societarias = g1_conexoes_externas.select("emp_origem", F.col("empresa_id").alias("emp_risco")).distinct()
    conexoes_operacionais = g3_conexoes_contato.select("emp_origem", "emp_risco").distinct()
    
    g3_ciclos_agg = conexoes_societarias.join(conexoes_operacionais, on=["emp_origem", "emp_risco"], how="inner") \
        .groupBy("emp_origem") \
        .agg(F.count("emp_risco").alias("g3_ciclos_operacionais"))

    g3_final = g3_features.join(g3_ciclos_agg, on="emp_origem", how="left") \
                          .join(g3_pessoas, on="emp_origem", how="left") \
                          .join(g3_contatos_agg, on="emp_origem", how="left")

    # -------------------------------------------------------------------------
    # CONSOLIDAÇÃO FINAL DA ABT
    # -------------------------------------------------------------------------
    print("⏳ Unificando Analytical Base Table (ABT)...")
    abt_mestre = df_matrizes \
        .join(g2_final, on="empresa_id", how="left") \
        .join(g1_final.withColumnRenamed("emp_origem", "empresa_id"), on="empresa_id", how="left") \
        .join(g3_final.withColumnRenamed("emp_origem", "empresa_id"), on="empresa_id", how="left")

    abt_mestre = abt_mestre.fillna(0)
    abt_mestre = abt_mestre.fillna("DESCONHECIDO", subset=["empresa_cnae", "empresa_municipio", "empresa_bairro", "empresa_natureza_juridica", "g2_qualificacao_socio_admin"])

    print("🧹 Filtrando dataset: Removendo empresas isoladas (0 sócios no G2)...")
    abt_mestre = abt_mestre.filter((F.col("g2_qtd_socios_pf") > 0) | (F.col("g2_qtd_socios_pj") > 0))

    # =========================================================================
    # CORREÇÃO DEFINITIVA: Adiciona a coluna da safra antes de salvar e particionar
    # =========================================================================
    abt_mestre = abt_mestre.withColumn("safra_dados", safra_date)

    print(f"💾 Salvando ABT (Gold) em {GOLD_FEATURES_PATH} para a safra {safra_alvo}...")
    abt_mestre.write.format("delta").mode("overwrite").option("replaceWhere", f"safra_dados = '{safra_alvo}'").save(GOLD_FEATURES_PATH)

    print(f"{'='*50}\n✅ FEATURE ENGINEERING CONCLUÍDA!\n{'='*50}")
    
    spark.stop()

if __name__ == "__main__":
    criar_features_topologicas()