from pyspark.sql import SparkSession
from pyspark.sql.functions import col, length

# 1. Inicializa o Spark
spark = SparkSession.builder \
    .appName("Investigacao_PKs_Receita") \
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
mes = "2025-04-01"

print("🔍 PERFILAMENTO DE CHAVES PRIMÁRIAS (PKs) E TIPOS DE NÓS\n")

# 2. Carrega as tabelas
pj = spark.read.format("delta").load("./dados/silver/silver_src/nodes/pessoa_juridica").filter(col("safra_dados") == mes)
estab = spark.read.format("delta").load("./dados/silver/silver_src/nodes/estabelecimento").filter(col("safra_dados") == mes)
socios = spark.read.format("delta").load("./dados/silver/silver_src/edges/socio_de").filter(col("safra_dados") == mes)

# 3. Qual o tamanho da PK na tabela oficial de Empresas (Pessoa Jurídica)?
print("--- 🏢 Tamanho do origin_id na tabela PESSOA_JURIDICA (Esperado: 8) ---")
pj.groupBy(length(col("origin_id")).alias("qtd_caracteres")).count().orderBy("qtd_caracteres").show()

# 4. Qual o tamanho da PK na tabela oficial de Estabelecimentos?
print("--- 🏪 Tamanho do origin_id na tabela ESTABELECIMENTO (Esperado: 14) ---")
estab.groupBy(length(col("origin_id")).alias("qtd_caracteres")).count().orderBy("qtd_caracteres").show()

# 5. O que a Receita manda na tabela de Sócios?
print("--- 🤝 Anatomia da Aresta SOCIO_DE ---")
print("Exemplos de como a string está sendo montada:")
socios.select("src_node_id", "tgt_node_id").show(10, truncate=False)

spark.stop()