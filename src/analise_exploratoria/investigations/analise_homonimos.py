import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from dotenv import load_dotenv

def analisar_risco_homonimos():
    print(f"{'='*60}\n🕵️ INVESTIGAÇÃO DE HOMÔNIMOS FOCADA EM MEIs (COM NOME LIMPO)\n{'='*60}")

    load_dotenv()
    DATA_PATH = os.getenv("DATA_PATH", "./dados")
    SILVER_SRC_PATH = f"{DATA_PATH}/silver/silver_src"
    safra_alvo = "2026-05-01"

    spark = SparkSession.builder \
        .appName("Analise_Homonimos_MEI") \
        .config("spark.driver.memory", "8g") \
        .config("spark.sql.shuffle.partitions", "100") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    print("⏳ Carregando tabelas da Silver SRC...")
    
    # REGEX para remover os números no final da string (o CPF do MEI) e espaços extras
    regex_remover_cpf = r'\s*[0-9]+$'

    # 1. Tabela de Sócios (Mantemos todos para cruzar com os MEIs)
    df_socios = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_fisica") \
        .filter(F.col("safra_dados") == safra_alvo) \
        .select(
            F.upper(F.trim(F.regexp_replace(F.col("nome"), regex_remover_cpf, ''))).alias("nome_limpo")
        )

    # 2. Tabela de Empresas (FILTRADO APENAS PARA MEIs)
    df_empresas = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_juridica") \
        .filter((F.col("safra_dados") == safra_alvo) & (F.col("opcao_pelo_mei") == True)) \
        .select(
            F.upper(F.trim(F.regexp_replace(F.col("razao_social"), regex_remover_cpf, ''))).alias("nome_limpo")
        )

    print("⏳ Consolidando universo de nomes (Sócios + MEIs)...")
    df_nomes_total = df_socios.union(df_empresas).filter(F.col("nome_limpo").isNotNull() & (F.col("nome_limpo") != ""))

    df_nomes_total.cache()
    total_registros = df_nomes_total.count()

    print(f"📊 Total de registros de nomes analisados: {total_registros}")

    print("⏳ Calculando volumetria de colisões (O verdadeiro Efeito João Silva)...")
    df_frequencia = df_nomes_total.groupBy("nome_limpo") \
        .agg(F.count("*").alias("frequencia")) \
        .orderBy(F.col("frequencia").desc())

    total_nomes_unicos = df_frequencia.count()
    df_colisoes = df_frequencia.filter(F.col("frequencia") > 1)
    total_nomes_com_colisao = df_colisoes.count()
    total_registros_afetados = df_colisoes.agg(F.sum("frequencia")).first()[0] or 0

    pct_nomes_afetados = (total_nomes_com_colisao * 100.0) / total_nomes_unicos if total_nomes_unicos > 0 else 0
    pct_registros_afetados = (total_registros_afetados * 100.0) / total_registros if total_registros > 0 else 0

    print("\n📈 RESULTADOS DA ANÁLISE DE COLISÃO:")
    print(f"  - Qtd de Nomes Únicos na base             : {total_nomes_unicos}")
    print(f"  - Qtd de Nomes que possuem Homônimos      : {total_nomes_com_colisao} ({pct_nomes_afetados:.2f}% dos nomes únicos)")
    print(f"  - Total de Linhas afetadas por homônimos  : {total_registros_afetados} ({pct_registros_afetados:.2f}% de toda a base analisada)")

    print("\n🏆 TOP 20 NOMES MAIS COMUNS entre MEIs:")
    df_frequencia.withColumn("percentual_do_total_base", (F.col("frequencia") * 100.0) / total_registros) \
        .show(20, truncate=False)

    df_nomes_total.unpersist()
    spark.stop()

if __name__ == "__main__":
    analisar_risco_homonimos()