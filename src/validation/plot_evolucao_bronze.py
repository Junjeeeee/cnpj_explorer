import os
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
BRONZE_PATH = os.path.join(DATA_PATH_ROOT, "bronze")

def iniciar_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("Analise_Evolucao_Tabelas_Bronze") \
        .config("spark.driver.memory", "6g") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def gerar_grafico_evolucao_tabelas():
    print(f"{'='*50}\n📈 INICIANDO VOLUMETRIA POR TABELA (BRONZE)\n{'='*50}")
    
    spark = iniciar_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    tabelas = ["empresas", "estabelecimentos", "simples", "socios"]
    dados_plot = []
    
    meses = sorted([d for d in os.listdir(BRONZE_PATH) if os.path.isdir(os.path.join(BRONZE_PATH, d))])
    
    if not meses:
        print("Nenhum mês encontrado no diretório bronze.")
        return

    for mes in meses:
        print(f"-> Processando mês: {mes}...")
        for tab in tabelas:
            caminho_tabela = os.path.join(BRONZE_PATH, mes, tab)
            
            if os.path.exists(caminho_tabela):
                try:
                    df_spark = spark.read.format("delta").load(caminho_tabela)
                    # O count() no Delta Lake é quase instantâneo pois lê do transaction log
                    total = df_spark.count()
                    
                    dados_plot.append({
                        "mes": mes,
                        "tabela": tab,
                        "count": total
                    })
                except Exception as e:
                    print(f"   [Aviso] Falha ao ler {tab} em {mes}: {e}")

    spark.stop()
    
    if not dados_plot:
        print("Nenhum dado encontrado para plotar.")
        return

    df_plot = pd.DataFrame(dados_plot)

    # ==========================================
    # PLOTAGEM DO GRÁFICO (SEABORN)
    # ==========================================
    plt.figure(figsize=(14, 7))
    sns.set_theme(style="whitegrid")
    
    ax = sns.lineplot(
        data=df_plot, 
        x="mes", 
        y="count", 
        hue="tabela",
        marker="o",
        linewidth=2.5,
        markersize=8,
        palette="tab10"
    )
    
    plt.title("Evolução Mensal da Volumetria por Tabela Fìsica (Camada Bronze)", fontsize=16, pad=15)
    plt.xlabel("Mês de Referência", fontsize=12)
    plt.ylabel("Quantidade de Registros", fontsize=12)
    
    plt.xticks(rotation=45)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, loc: "{:,}".format(int(x)).replace(',', '.')))
    plt.legend(title="Tabela de Origem", bbox_to_anchor=(1.05, 1), loc='upper left')
    
    plt.tight_layout()
    caminho_imagem = "assets/evolucao_tabelas_bronze.png"
    plt.savefig(caminho_imagem, dpi=300, bbox_inches='tight')
    print(f"\n✅ Gráfico gerado e salvo com sucesso em: {os.path.abspath(caminho_imagem)}")

if __name__ == "__main__":
    gerar_grafico_evolucao_tabelas()
