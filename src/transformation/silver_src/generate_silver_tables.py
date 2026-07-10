import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# Carregamento de Caminhos
load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
BRONZE_PATH = os.path.join(DATA_PATH_ROOT, "bronze")
SILVER_PATH = os.path.join(DATA_PATH_ROOT, "silver/silver_src")

# Pega a pasta onde este script python está rodando e aponta para a subpasta 'tables'
TABLES_DIR = os.path.join(os.path.dirname(__file__), "tables")

def iniciar_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("MineracaoReceita_Silver") \
        .config("spark.driver.memory", "6g") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def processar_mes_silver(spark: SparkSession, mes: str):
    """Lê os SQLs e processa um mês específico da Bronze para a Silver."""
    
    # 1. Registra as Views da Bronze APENAS para os dados do mês atual
    tabelas_bronze = ["empresas", "estabelecimentos", "simples", "socios"]
    for tab in tabelas_bronze:
        caminho_bronze = os.path.join(BRONZE_PATH, mes, tab)
        if os.path.exists(caminho_bronze):
            df = spark.read.format("delta").load(caminho_bronze)
            df.createOrReplaceTempView(f"vw_bronze_{tab}")

    # 2. Define a ordem de execução para respeitar dependências
    # A raiz da pessoa_juridica (empresas) DEVE existir antes do MERGE (simples) e das arestas
    arquivos_sql_ordenados = [
        "nodes__pessoa_juridica__empresas.sql",
        "nodes__pessoa_juridica__simples.sql",
        "nodes__estabelecimento__estabelecimento.sql", 
        "nodes__pessoa_fisica__socios.sql",
        "edges__tem_filial__estabelecimentos.sql",
        "edges__socio_de__socios.sql",
        "edges__socio_de__meis_enriquecido.sql", # <--- SCRIPT DE ENRIQUECIMENTO ADICIONADO AQUI
        "edges__tem_email__estabelecimentos.sql",
        "edges__tem_cep__estabelecimentos.sql",
        "edges__tem_telefone__estabelecimentos.sql"
    ]

    caminho_silver_cnpj_raiz = os.path.join(SILVER_PATH, "nodes", "pessoa_juridica")

    for nome_arquivo in arquivos_sql_ordenados:
        caminho_sql = os.path.join(TABLES_DIR, nome_arquivo)
        
        if not os.path.exists(caminho_sql):
            print(f"   [Aviso] Arquivo {nome_arquivo} não encontrado na pasta tables.")
            continue

        # Lê o SQL
        with open(caminho_sql, "r", encoding="utf-8") as f:
            query_bruta = f.read()

        # Injeta os parâmetros necessários no SQL usando o .format() do Python
        query = query_bruta.format(
            safra_atual=mes,
            caminho_silver_cnpj_raiz=caminho_silver_cnpj_raiz
        )

        # Quebra o nome do arquivo para descobrir onde salvar (ex: nodes__pessoa_juridica__empresas.sql)
        partes_nome = nome_arquivo.replace(".sql", "").split("__")
        tipo_entidade = partes_nome[0] # 'nodes' ou 'edges'
        nome_entidade = partes_nome[1] # 'pessoa_juridica', 'socio_de', etc.
        
        caminho_destino = os.path.join(SILVER_PATH, tipo_entidade, nome_entidade)

        if query.strip().upper().startswith("MERGE"):
            # MERGEs alteram a tabela direto no disco, não precisam ser salvos novamente
            spark.sql(query)
        else:
            # Queries de SELECT normais geram um dataframe que precisa ser adicionado à Silver
            df_resultado = spark.sql(query)
            
            # 3. Lógica condicional para o Enriquecimento
            if nome_arquivo == "edges__socio_de__meis_enriquecido.sql":
                # Faz APPEND, pois a tabela de 'socio_de' já foi recriada (overwrite) no passo anterior
                df_resultado.write \
                    .format("delta") \
                    .mode("append") \
                    .save(caminho_destino)
                print(f"   [Sucesso] Arestas extras anexadas a {nome_entidade} via {nome_arquivo}")
            else:
                # O padrão original: Overwrite na partição do mês para garantir idempotência
                df_resultado.write \
                    .format("delta") \
                    .mode("overwrite") \
                    .option("replaceWhere", f"safra_dados = '{mes}'") \
                    .save(caminho_destino)

if __name__ == "__main__":
    # Teste rápido se você rodar este arquivo diretamente (Processa apenas o primeiro mês)
    spark_sess = iniciar_spark()
    spark_sess.sparkContext.setLogLevel("ERROR")
    processar_mes_silver(spark_sess, "2025-04") 
    spark_sess.stop()
    print("✅ Teste do motor Silver finalizado para o mês 2025-04.")