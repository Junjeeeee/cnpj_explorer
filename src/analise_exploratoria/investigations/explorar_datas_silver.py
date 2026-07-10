import os
from pyspark.sql import SparkSession
from dotenv import load_dotenv

# Carregamento de Caminhos
load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
SILVER_SRC_PATH = os.path.join(DATA_PATH_ROOT, "silver/silver_src")

def iniciar_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("Exploracao_Silver_Datas") \
        .config("spark.driver.memory", "4g") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def explorar_datas_silver():
    print(f"{'='*50}\n🔍 INVESTIGAÇÃO DE DATAS DE FALÊNCIA NA SILVER SRC\n{'='*50}")
    
    spark = iniciar_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    # Safra alvo baseada no que você estava rodando na Gold
    safra_alvo = "2024-01-01"
    
    # Carrega a tabela de estabelecimentos da Silver
    caminho_estab = os.path.join(SILVER_SRC_PATH, "nodes", "estabelecimento")
    
    if not os.path.exists(caminho_estab):
        print(f"❌ Caminho não encontrado: {caminho_estab}")
        return
        
    df_estab = spark.read.format("delta").load(caminho_estab).filter(f"safra_dados = '{safra_alvo}'")
    
    # Cria uma view temporária para rodarmos SQL puro
    df_estab.createOrReplaceTempView("vw_estabelecimento")
    
    # -------------------------------------------------------------------------
    # QUERY 1: O "Raio-X" dos Motivos de Baixa/Inaptidão
    # -------------------------------------------------------------------------
    print("\n📊 QUERY 1: Qual o volume e o intervalo de datas de cada motivo de baixa?")
    spark.sql("""
        SELECT 
            motivo_situacao_cadastral,
            COUNT(*) as qtd_empresas,
            MIN(data_situacao_cadastral) as data_mais_antiga,
            MAX(data_situacao_cadastral) as data_mais_recente
        FROM vw_estabelecimento
        WHERE motivo_situacao_cadastral IN ('08', '70', '71', '73')
        GROUP BY motivo_situacao_cadastral
        ORDER BY qtd_empresas DESC
    """).show(truncate=False)

    # -------------------------------------------------------------------------
    # QUERY 2: A "Fotografia das Ondas" (Distribuição por Ano)
    # -------------------------------------------------------------------------
    print("\n🌊 QUERY 2: Em que anos a Receita Federal mais inativou empresas (Efeito Lote)?")
    spark.sql("""
        SELECT 
            YEAR(data_situacao_cadastral) as ano_baixa,
            motivo_situacao_cadastral,
            COUNT(*) as qtd_empresas
        FROM vw_estabelecimento
        WHERE motivo_situacao_cadastral IN ('08', '70', '71', '73')
          AND data_situacao_cadastral IS NOT NULL
        GROUP BY ano_baixa, motivo_situacao_cadastral
        ORDER BY ano_baixa DESC, qtd_empresas DESC
    """).show(30, truncate=False)

    # -------------------------------------------------------------------------
    # QUERY 3: A Lupa nos Últimos 12 Meses (da Safra)
    # -------------------------------------------------------------------------
    print(f"\n🔎 QUERY 3: Quantas empresas realmente caíram nos 12 meses antes de {safra_alvo}?")
    spark.sql(f"""
        SELECT 
            motivo_situacao_cadastral,
            COUNT(*) as qtd_empresas_ultimos_12m
        FROM vw_estabelecimento
        WHERE motivo_situacao_cadastral IN ('08', '70', '71', '73')
          AND data_situacao_cadastral >= (CAST('{safra_alvo}' AS DATE) - INTERVAL 12 MONTHS)
          AND data_situacao_cadastral <= CAST('{safra_alvo}' AS DATE)
        GROUP BY motivo_situacao_cadastral
        ORDER BY qtd_empresas_ultimos_12m DESC
    """).show(truncate=False)

    spark.stop()
    print(f"{'='*50}\n✅ INVESTIGAÇÃO CONCLUÍDA!\n{'='*50}")

if __name__ == "__main__":
    explorar_datas_silver()