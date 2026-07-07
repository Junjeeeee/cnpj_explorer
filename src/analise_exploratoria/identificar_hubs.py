import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc
from graphframes import GraphFrame

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
SILVER_STG_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_stg")
SILVER_SRC_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_src")

def iniciar_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("MineracaoReceita_GraphFrames_Hubs") \
        .config("spark.driver.memory", "6g") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0,graphframes:graphframes:0.8.3-spark3.5-s_2.12") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def investigar_hubs_grafo(spark: SparkSession, mes: str):
    print(f"{'='*60}\n🔍 INVESTIGANDO SUPER-NÓS DO GRAFO | SAFRA: {mes}\n{'='*60}")
    
    # 1. Carrega a Topologia do Grafo (Silver STG)
    v = spark.read.format("delta").load(f"{SILVER_STG_PATH}/vertices") \
        .filter(col("safra_dados") == mes)
    
    e = spark.read.format("delta").load(f"{SILVER_STG_PATH}/edges") \
        .filter(col("safra_dados") == mes)

    # 2. Instancia o GraphFrame
    print("-> Instanciando GraphFrame...")
    g = GraphFrame(v, e)
    
    # 3. Pega os Top 10 Maiores Nós baseados no grau já calculado
    top_hubs = g.vertices.orderBy(desc("degree")).limit(10)
    
    print("\n-> Cruzando IDs com a base rica (Silver SRC) para revelar os nomes...\n")
    
    # Lendo as tabelas originais para pegar o nome real do que é esse hub
    df_pj = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_juridica").select(col("hash_id"), col("razao_social").alias("nome_real"))
    df_pf = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_fisica").select(col("hash_id"), col("nome").alias("nome_real"))
    # Para o estabelecimento, vamos pegar o município como nome para referência
    df_estab = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/estabelecimento").select(col("hash_id"), col("municipio").alias("nome_real"))
    
    # Unificando os dicionários de nomes
    df_dicionario = df_pj.unionByName(df_pf, allowMissingColumns=True) \
                         .unionByName(df_estab, allowMissingColumns=True)
    
    # Fazendo o Join para revelar a identidade
    resultado_final = top_hubs.join(df_dicionario, top_hubs.id == df_dicionario.hash_id, "left") \
        .select("node_type", "degree", "nome_real") \
        .orderBy(desc("degree"))
        
    resultado_final.show(truncate=False)

if __name__ == "__main__":
    spark_sess = iniciar_spark()
    spark_sess.sparkContext.setLogLevel("ERROR")
    investigar_hubs_grafo(spark_sess, "2025-04-01")
    spark_sess.stop()