import os
from dotenv import load_dotenv
from tqdm import tqdm
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

# 1. Carregamento estrito do .env no caminho especificado
ENV_PATH = "/home/Junj/Documents/Repos/mineracao_receita/.env"
load_dotenv(dotenv_path=ENV_PATH)

# Configuração de caminhos baseando-se no .env
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
DATA_LAKE_PATH = os.path.join(DATA_PATH_ROOT, "data_lake")
BRONZE_PATH = os.path.join(DATA_PATH_ROOT, "bronze")

def iniciar_spark() -> SparkSession:
    """Inicializa o Spark forçando o download do JAR do Delta Lake via Maven."""
    return SparkSession.builder \
        .appName("MineracaoReceita_Bronze") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def processar_arquivo_bronze(spark: SparkSession, caminho_csv: str, caminho_destino_delta: str, tipo_tabela: str, mes_ingestao: str):
    """Lê o CSV, aplica regras da Bronze e salva como Delta Table."""

    # Leitura do CSV (Herdando o encoding iso-8859-1 e separador ; do seu script de extração)
    df = spark.read.csv(caminho_csv, sep=";", header=True, encoding="iso-8859-1")

    # 1. inserted_at (mês da ingestão)
    df = df.withColumn("inserted_at", F.lit(mes_ingestao))

    # 2 e 3. origin_id e node_type
    if tipo_tabela == "EMPRESA":
        df = df.withColumn("origin_id", F.col("cnpj_basico"))
        df = df.withColumn("node_type", F.lit("pessoa_juridica"))

    elif tipo_tabela == "ESTABELE":
        # O CNPJ completo precisa dos 3 campos concatenados! (8 + 4 + 2 = 14)
        df = df.withColumn(
            "origin_id", 
            F.concat(F.col("cnpj_basico"), F.col("cnpj_ordem"), F.col("cnpj_dv"))
        )
        df = df.withColumn("node_type", F.lit("estabelecimento"))

    elif tipo_tabela == "SIMPLES":
        df = df.withColumn("origin_id", F.col("cnpj_basico"))
        df = df.withColumn("node_type", F.lit("pessoa_juridica"))

    elif tipo_tabela == "SOCIO":
        # 1. Ajuste do Identificador Base (Extraindo a raiz do CNPJ)
        # Se for um CNPJ (14 dígitos), pegamos apenas os 8 primeiros. Caso contrário, mantemos o CPF mascarado/nome.
        df = df.withColumn(
            "origin_id",
            F.when(F.length(F.col("cnpj_cpf_socio")) == 14, F.substring(F.col("cnpj_cpf_socio"), 1, 8))
             .otherwise(F.coalesce(F.col("cnpj_cpf_socio"), F.concat(F.col("cnpj_basico"), F.col("nome_socio_razao_social"))))
        )
        
        # 2. Definição do Tipo de Nó
        df = df.withColumn(
            "node_type",
            F.when(F.length(F.col("cnpj_cpf_socio")) == 14, F.lit("pessoa_juridica"))
             .when(F.col("cnpj_cpf_socio").contains("***"), F.lit("pessoa_fisica"))
             .otherwise(F.lit("pessoa_fisica"))
        )

    # 4. node_id (id + type)
    df = df.withColumn("node_id", F.concat_ws("_", F.col("origin_id"), F.col("node_type")))

    # 5. hash_id (Criptografia para Otimização de Joins em Grafos)
    df = df.withColumn("hash_id", F.xxhash64(F.col("node_id")))

    # Escrita final em formato Delta (Overwrite garante idempotência caso você rode de novo o mesmo mês)
    df.write \
      .format("delta") \
      .mode("overwrite") \
      .save(caminho_destino_delta)

def executar_pipeline_bronze():
    print(f"{'='*50}\n--- INICIANDO PIPELINE CAMADA BRONZE ---\n{'='*50}")
    print(f"-> Lendo Data Lake em: {DATA_LAKE_PATH}")
    print(f"-> Salvando Bronze em: {BRONZE_PATH}")

    if not os.path.exists(DATA_LAKE_PATH):
        print(f"❌ Erro: Diretório {DATA_LAKE_PATH} não encontrado.")
        return

    spark = iniciar_spark()
    spark.sparkContext.setLogLevel("ERROR") # Suprime logs verbosos do Spark no terminal

    # Mapeamento dos prefixos dos arquivos para a regra de negócio
    tabelas_config = {
        "empresas": "EMPRESA",
        "estabelecimentos": "ESTABELE",
        "simples": "SIMPLES",
        "socios": "SOCIO"
    }

    # Busca todas as pastas de meses no data_lake
    meses = sorted([d for d in os.listdir(DATA_LAKE_PATH) if os.path.isdir(os.path.join(DATA_LAKE_PATH, d))])

    if not meses:
        print("Nenhuma pasta de mês encontrada no Data Lake.")
        return

    total_tarefas = len(meses) * len(tabelas_config)

    # Execução com barra de progresso
    with tqdm(total=total_tarefas, desc="Processando Camada Bronze", unit="arquivo") as pbar:
        for mes in meses:
            pasta_mes_origem = os.path.join(DATA_LAKE_PATH, mes)
            pasta_mes_destino = os.path.join(BRONZE_PATH, mes)

            # Garante que a pasta do mês exista no destino
            os.makedirs(pasta_mes_destino, exist_ok=True)

            for prefixo, tipo_tabela in tabelas_config.items():
                nome_arquivo = f"{prefixo}_{mes}.csv"
                caminho_csv = os.path.join(pasta_mes_origem, nome_arquivo)

                # Salvando cada tabela em sua respectiva subpasta Delta dentro do mês
                caminho_delta = os.path.join(pasta_mes_destino, prefixo)

                pbar.set_postfix({"Mês": mes, "Alvo": prefixo})

                if os.path.exists(caminho_csv):
                    processar_arquivo_bronze(spark, caminho_csv, caminho_delta, tipo_tabela, mes)

                pbar.update(1)

    print(f"\n{'='*50}\n✅ CAMADA BRONZE FINALIZADA COM SUCESSO!\n{'='*50}")
    spark.stop()

if __name__ == "__main__":
    executar_pipeline_bronze()
