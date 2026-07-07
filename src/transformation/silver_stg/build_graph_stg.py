import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, coalesce

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
SILVER_SRC_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_src")
SILVER_STG_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_stg")

def iniciar_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("MineracaoReceita_SilverSTG_Topology_Graph") \
        .config("spark.driver.memory", "6g") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def construir_esqueleto_grafo(spark: SparkSession, mes: str):
    print(f"{'='*60}\n⚙️ PROCESSANDO TOPOLOGIA DO GRAFO - SAFRA: {mes}\n{'='*60}")
    
    # -----------------------------------------------------------------
    # 1. CONSOLIDAR ARESTAS (EDGES)
    # -----------------------------------------------------------------
    print("-> Carregando e unificando arestas...")
    
    def carregar_aresta(nome_tabela):
        return spark.read.format("delta").load(f"{SILVER_SRC_PATH}/edges/{nome_tabela}") \
            .filter(col("safra_dados") == mes)

    # Aresta de Sócios (contém a propriedade de qualificação relevante para o BFS)
    e_socio = carregar_aresta("socio_de").select(
        col("src_hash_id").alias("src"),
        col("tgt_hash_id").alias("dst"),
        col("edge_hash_id"),
        col("edge_type"),
        col("qualificacao_socio").alias("qualificacao"),
        col("safra_dados")
    )
    
    # Outras arestas estruturais (sem propriedades adicionais)
    tabelas_arestas_simples = ["tem_filial", "tem_telefone", "tem_email", "tem_cep"]
    dfs_arestas = [e_socio]
    
    for tab in tabelas_arestas_simples:
        df_simples = carregar_aresta(tab).select(
            col("src_hash_id").alias("src"),
            col("tgt_hash_id").alias("dst"),
            col("edge_hash_id"),
            col("edge_type"),
            col("safra_dados")
        )
        dfs_arestas.append(df_simples)
        
    # Unifica todas as arestas preenchendo 'qualificacao' com NULL onde não existir
    df_edges_final = dfs_arestas[0]
    for df in dfs_arestas[1:]:
        df_edges_final = df_edges_final.unionByName(df, allowMissingColumns=True)
        
    # Cache temporário para não recomputar a unificação no cálculo do grau
    df_edges_final.cache()

    # -----------------------------------------------------------------
    # 2. CÁLCULO NATIVO DE GRAU (DEGREE = IN + OUT)
    # -----------------------------------------------------------------
    print("-> Calculando métricas de grau (in + out degree)...")
    
    # Graus de Saída (Out-Degree)
    out_degrees = df_edges_final.groupBy("src").count().withColumnRenamed("count", "out_degree")
    
    # Graus de Entrada (In-Degree)
    in_degrees = df_edges_final.groupBy("dst").count().withColumnRenamed("count", "in_degree")
    
    # Consolida os graus mapeando para o ID do nó
    df_degrees = out_degrees.withColumnRenamed("src", "id") \
        .join(in_degrees.withColumnRenamed("dst", "id"), on="id", how="outer") \
        .select(
            col("id"),
            (coalesce(col("out_degree"), lit(0)) + coalesce(col("in_degree"), lit(0))).alias("degree")
        )

    # -----------------------------------------------------------------
    # 3. CONSOLIDAR VÉRTICES (NODES)
    # -----------------------------------------------------------------
    print("-> Carregando nós principais e inferindo nós de contato...")
    
# 3.1 Carrega os nós explícitos (Adicionando o raw_id)
    def carregar_no(nome_tabela):
        return spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/{nome_tabela}") \
            .filter(col("safra_dados") == mes) \
            .select(
                col("hash_id").alias("id"), 
                col("node_id").alias("raw_id"), # <-- NOVA COLUNA
                col("node_type"), 
                col("safra_dados")
            )

    v_pj = carregar_no("pessoa_juridica")
    v_estab = carregar_no("estabelecimento")
    v_pf = carregar_no("pessoa_fisica")
    
# 3.2 Infere os nós de contato (Resgatando o contato bruto)
    def extrair_nos_contato(nome_tabela_aresta, tipo_no):
        return spark.read.format("delta").load(f"{SILVER_SRC_PATH}/edges/{nome_tabela_aresta}") \
            .filter(col("safra_dados") == mes) \
            .select(
                col("tgt_hash_id").alias("id"), 
                col("tgt_node_id").alias("raw_id"), # <-- NOVA COLUNA
                lit(tipo_no).alias("node_type"), 
                col("safra_dados")
            ).distinct()

    v_tel = extrair_nos_contato("tem_telefone", "telefone")
    v_email = extrair_nos_contato("tem_email", "email")
    v_cep = extrair_nos_contato("tem_cep", "cep")
    
    # 3.3 Une toda a topologia atômica do grafo
    df_vertices_base = v_pj.unionByName(v_estab).unionByName(v_pf) \
        .unionByName(v_tel).unionByName(v_email).unionByName(v_cep)
    
    # 3.4 Acopla o grau calculado na estrutura final do nó
    df_vertices_final = df_vertices_base.join(df_degrees, on="id", how="left") \
        .fillna(0, subset=["degree"])

    # -----------------------------------------------------------------
    # 4. ESCRITA NA CAMADA SILVER STG
    # -----------------------------------------------------------------
    print("-> Gravando tabelas topológicas na camada silver_stg...")
    
    # Salva Vértices
    df_vertices_final.write.format("delta").mode("overwrite") \
        .option("replaceWhere", f"safra_dados = '{mes}'") \
        .save(f"{SILVER_STG_PATH}/vertices")
        
    # Salva Arestas
    df_edges_final.write.format("delta").mode("overwrite") \
        .option("replaceWhere", f"safra_dados = '{mes}'") \
        .save(f"{SILVER_STG_PATH}/edges")
        
    # Limpa o cache da memória
    df_edges_final.unpersist()
    print(f"✅ Grafo topológico da safra {mes} concluído com sucesso!")

if __name__ == "__main__":
    spark_sess = iniciar_spark()
    spark_sess.sparkContext.setLogLevel("ERROR")
    
    # Executa para a safra alvo
    construir_esqueleto_grafo(spark_sess, "2025-04-01")
    
    spark_sess.stop()