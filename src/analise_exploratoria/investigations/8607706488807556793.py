from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("Investigacao_Fantasma_Viacao") \
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
mes = "2025-04-01"

print("🔍 Investigando conexões da VIACAO LTDA e ELZA MACHADO...")

# Carrega as tabelas necessárias
df_socios = spark.read.format("delta").load("./dados/silver/silver_src/edges/socio_de").filter(col("safra_dados") == mes)
df_pj = spark.read.format("delta").load("./dados/silver/silver_src/nodes/pessoa_juridica").filter(col("safra_dados") == mes)
df_pf = spark.read.format("delta").load("./dados/silver/silver_src/nodes/pessoa_fisica").filter(col("safra_dados") == mes)

# 1. Acha a Viação LTDA (CNPJ 28509164) e puxa quem são os sócios dela
viacao = df_pj.filter(col("origin_id").like("28509164%")).select(col("hash_id").alias("viacao_hash"), col("razao_social"))
socios_da_viacao = df_socios.join(viacao, df_socios.tgt_hash_id == viacao.viacao_hash, "inner")

print("\n--- Quem são os sócios da VIACAO LTDA (28509164)? ---")
# A coluna src_node_id vai nos mostrar a string original (o CNPJ ou CPF do sócio)
socios_da_viacao.select("src_node_id", "qualificacao_socio", "razao_social").show(truncate=False)

# 2. Acha a Elza Machado e puxa de quais empresas ela é sócia
elza = df_pf.filter(col("nome").like("%ELZA MACHADO%")).select(col("hash_id").alias("elza_hash"), col("nome"))
sociedades_da_elza = df_socios.join(elza, df_socios.src_hash_id == elza.elza_hash, "inner")

print("\n--- De quem a ELZA MACHADO é sócia? ---")
# A coluna tgt_node_id vai mostrar os CNPJs das empresas dela
sociedades_da_elza.select("tgt_node_id", "qualificacao_socio", "nome").show(truncate=False)

spark.stop()