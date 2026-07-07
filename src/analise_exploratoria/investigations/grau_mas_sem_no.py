from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1. Inicializa o Spark com os pacotes e extensões do Delta Lake
spark = SparkSession.builder \
    .appName("Investigacao_Fantasma_MariaMendes") \
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Suprime os logs INFO/WARN padrão do Spark para limpar o terminal
spark.sparkContext.setLogLevel("ERROR")

mes = "2025-04-01"

print("🔍 Iniciando investigação...")

# 2. Carrega as arestas de sociedade
df_socios = spark.read.format("delta").load("./dados/silver/silver_src/edges/socio_de").filter(col("safra_dados") == mes)

# 3. Carrega as Pessoas Físicas para achar a Maria Mendes
df_pf = spark.read.format("delta").load("./dados/silver/silver_src/nodes/pessoa_fisica").filter(col("safra_dados") == mes)

# Filtra pela Maria Mendes
maria_mendes = df_pf.filter(col("nome").like("%MARIA MENDES%")).select(col("hash_id").alias("src_maria"))

# 4. Descobre com quem ela se relaciona
conexoes = df_socios.join(maria_mendes, df_socios.src_hash_id == maria_mendes.src_maria, "inner")

print("\nRelacionamentos encontrados:")
conexoes.select("src_hash_id", "tgt_node_id", "tgt_hash_id", "qualificacao_socio").show(truncate=False)

spark.stop()