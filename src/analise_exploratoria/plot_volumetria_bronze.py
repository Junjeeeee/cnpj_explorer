import os
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# Carregamento do .env
load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
BRONZE_PATH = os.path.join(DATA_PATH_ROOT, "bronze")

def iniciar_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("Analise_Volumetria_Bronze") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def gerar_grafico_volumetria():
    print(f"{'='*50}\n📊 INICIANDO CÁLCULO DE VOLUMETRIA DA BRONZE\n{'='*50}")
    
    spark = iniciar_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    tabelas = ["empresas", "estabelecimentos", "simples", "socios"]
    lista_contagens = []
    
    # Lista todas as pastas de meses dentro de dados/bronze
    meses = [d for d in os.listdir(BRONZE_PATH) if os.path.isdir(os.path.join(BRONZE_PATH, d))]
    
    for tab in tabelas:
        print(f"-> Agregando dados de: {tab}...")
        for mes in meses:
            caminho_tabela = os.path.join(BRONZE_PATH, mes, tab)
            
            if os.path.exists(caminho_tabela):
                try:
                    df_spark = spark.read.format("delta").load(caminho_tabela)
                    df_agregado = df_spark.groupBy("node_type").count().toPandas()
                    lista_contagens.append(df_agregado)
                except Exception as e:
                    print(f"   [Aviso] Falha ao ler {tab} em {mes}: {e}")

    spark.stop()
    
    if not lista_contagens:
        print("Nenhum dado encontrado para plotar.")
        return

    # Consolida os DataFrames do Pandas e soma os node_types iguais
    df_final = pd.concat(lista_contagens, ignore_index=True)
    df_plot = df_final.groupby("node_type")["count"].sum().reset_index()
    
    # Ordena do maior para o menor
    df_plot = df_plot.sort_values(by="count", ascending=False)
    
    print("\nResumo da Volumetria:")
    print(df_plot.to_string(index=False))

    # ==========================================
    # PLOTAGEM DO GRÁFICO (SEABORN)
    # ==========================================
    plt.figure(figsize=(10, 6))
    sns.set_theme(style="whitegrid")
    
    ax = sns.barplot(
        data=df_plot, 
        x="node_type", 
        y="count", 
        hue="node_type",
        palette="viridis",
        legend=False
    )
    
    plt.title("Volumetria de Entidades (Nós) na Camada Bronze", fontsize=16, pad=15)
    plt.xlabel("Tipo de Nó (node_type)", fontsize=12)
    plt.ylabel("Quantidade de Registros", fontsize=12)
    
    for p in ax.patches:
        ax.annotate(
            format(int(p.get_height()), ',').replace(',', '.'), 
            (p.get_x() + p.get_width() / 2., p.get_height()), 
            ha='center', va='center', 
            xytext=(0, 9), 
            textcoords='offset points',
            fontsize=11
        )
    
    plt.tight_layout()
    caminho_imagem = "assets/volumetria_bronze.png"
    plt.savefig(caminho_imagem, dpi=300)
    print(f"\n✅ Gráfico gerado e salvo com sucesso em: {os.path.abspath(caminho_imagem)}")

if __name__ == "__main__":
    gerar_grafico_volumetria()