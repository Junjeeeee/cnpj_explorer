import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from dotenv import load_dotenv

load_dotenv()
DATA_PATH = os.getenv("DATA_PATH", "./dados")
GOLD_ABT_PATH = f"{DATA_PATH}/gold/abt_falencias_empresas"
STG_EDGES_PATH = f"{DATA_PATH}/silver/silver_stg/edges"
SILVER_SRC_ESTAB_PATH = f"{DATA_PATH}/silver/silver_src/nodes/estabelecimento"

# Caminho do novo dataset final focado no modelo de ML
GOLD_TRAIN_PATH = f"{DATA_PATH}/gold/dataset_treino_2024_2026"

def criar_dataset_treino_ml():
    print(f"{'='*50}\n🎯 INICIANDO CRIAÇÃO DO DATASET DE TREINO (MACHINE LEARNING)\n{'='*50}")

    spark = SparkSession.builder \
        .appName("Geracao_Dataset_Treino_ML") \
        .config("spark.driver.memory", "8g") \
        .config("spark.executor.memory", "8g") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    # Definição das janelas de tempo
    safra_base = "2024-01-01"   # Onde tiramos a "foto" das features
    safra_futura = "2026-01-01" # Onde tiramos a "foto" do futuro (Target Y)

    print(f"-> 📸 Janela de Features: {safra_base}")
    print(f"-> 🔮 Janela do Target (Previsão): {safra_futura}")

    # =========================================================================
    # 1. CARREGAR A ABT E FILTRAR SOBREVIVENTES
    # =========================================================================
    print("⏳ Carregando safra base e isolando empresas operantes...")
    df_abt = spark.read.format("delta").load(GOLD_ABT_PATH)
    
    # CORREÇÃO: Verificação de segurança caso a coluna safra_dados não exista na ABT
    if "safra_dados" in df_abt.columns:
        safra_base_date = F.to_date(F.lit(safra_base))
        df_abt = df_abt.filter(F.col("safra_dados") == safra_base_date)
    
    # REGRA DE OURO: O modelo não pode prever a falência de quem já estava falido em 2024!
    df_vivas = df_abt.filter(F.col("y_falencia") == 0)
    
    # Removemos a coluna Y antiga para não gerar "Data Leakage" acidental no seu Jupyter
    df_features = df_vivas.drop("y_falencia")

    # =========================================================================
    # 2. CARREGAR O FUTURO (SITUAÇÃO EM 2026) E CRUZAR COM AS MATRIZES
    # =========================================================================
    print("⏳ Viajando no tempo para capturar status cadastral na safra alvo...")
    safra_futura_date = F.to_date(F.lit(safra_futura))
    try:
        df_estab_futuro = spark.read.format("delta").load(SILVER_SRC_ESTAB_PATH).filter(F.col("safra_dados") == safra_futura_date)
    except Exception as e:
        print(f"❌ ERRO: Dados de {safra_futura} não encontrados na Silver SRC.")
        print("Certifique-se de ter processado a Bronze -> Silver SRC para o mês alvo!")
        spark.stop()
        return

    # Pegamos apenas a situação das Matrizes no futuro
    estab_status_futuro = df_estab_futuro.withColumnRenamed("hash_id", "estab_id") \
        .filter(F.col("matriz") == True) \
        .select("estab_id", "situacao_cadastral", "motivo_situacao_cadastral")

    # Para unir com segurança o PJ com o Estabelecimento, usamos os "túneis" (arestas) que mapeamos em 2024
    safra_base_date = F.to_date(F.lit(safra_base))
    df_edges_base = spark.read.format("delta").load(STG_EDGES_PATH).filter(F.col("safra_dados") == safra_base_date)
    filiais_base = df_edges_base.filter(F.col("edge_type") == "tem_filial") \
        .select(F.col("src").alias("empresa_id"), F.col("dst").alias("estab_id"))

    # Cruza a empresa da base -> Matriz correspondente -> Situação da Matriz em 2026
    matrizes_futuro = filiais_base.join(estab_status_futuro, on="estab_id", how="inner")

    # =========================================================================
    # 3. CRIAR O NOVO Y (Target Futuro)
    # =========================================================================
    print("⏳ Computando quem quebrou na janela de 2 anos...")
    MOTIVOS_FALENCIA_BAIXA = [
        "01", "05", "06", "10",  # Falências e Liquidações
        "13", "14", "15",        # Omissões e Inexistência
        "61", "63", "64", "66"   # Fraudes e Inaptidões
    ]

    # Se na "foto" de 2026 ela tem um desses motivos, significa que faliu entre 2024 e 2026!
    y_futuro = matrizes_futuro.select(
        "empresa_id",
        F.when(F.col("motivo_situacao_cadastral").isin(MOTIVOS_FALENCIA_BAIXA), 1).otherwise(0).alias("y_falencia_futura"),
        F.col("motivo_situacao_cadastral").alias("y_motivo_2026")
    )

    # =========================================================================
    # 4. ACOPLAR TARGET NAS FEATURES E FINALIZAR DATASET
    # =========================================================================
    df_treino = df_features.join(y_futuro, on="empresa_id", how="left")
    
    # Se a empresa não consta mais na base de 2026 ou o left join falhou, assumimos como "Não Falida Formalmente" (0)
    #df_treino = df_treino.fillna({"y_falencia_futura": 0, "y_motivo_2026": "SEM_ALTERACAO"})
    df_treino = df_treino.dropna(subset=['y_falencia_futura'])
    
    print(f"💾 Salvando dataset em {GOLD_TRAIN_PATH}...")
    df_treino.write.format("delta").mode("overwrite").save(GOLD_TRAIN_PATH)

    # Gera um pequeno resumo analítico para você visualizar antes de ir pro Jupyter
    print("\n📊 DISTRIBUIÇÃO DO Y (y_falencia_futura):")
    df_treino.groupBy("y_falencia_futura").count().show()

    print(f"{'='*50}\n✅ DATASET DE TREINO GERADO COM SUCESSO!\n{'='*50}")
    spark.stop()

if __name__ == "__main__":
    criar_dataset_treino_ml()