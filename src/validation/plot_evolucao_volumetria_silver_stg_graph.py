import os
import duckdb
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from dotenv import load_dotenv

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
SILVER_STG_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_stg")

def gerar_grafico_evolucao_stg():
    print(f"{'='*50}\n📈 INICIANDO VOLUMETRIA POR TIPO (SILVER_STG - DUCKDB)\n{'='*50}")
    
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    
    dfs_coletados = []
    
    # 1. Processar a Tabela Única de Nós (Vértices)
    caminho_nodes = os.path.join(SILVER_STG_PATH, "nodes")
    if os.path.exists(caminho_nodes):
        try:
            print("-> Processando Vértices (nodes)...")
            # Agrupa dinamicamente pelo node_type que está salvo dentro da tabela
            query_nodes = f"""
                SELECT 
                    node_type || ' (Nó)' AS tabela,
                    strftime(safra_dados, '%Y-%m') AS mes,
                    COUNT(*) AS quantidade
                FROM delta_scan('{caminho_nodes}')
                GROUP BY 1, 2
            """
            df_nodes = con.sql(query_nodes).df()
            dfs_coletados.append(df_nodes)
        except Exception as e:
            print(f"   [Aviso] Falha ao consultar Nós: {e}")

    # 2. Processar a Tabela Única de Arestas (Relacionamentos)
    caminho_edges = os.path.join(SILVER_STG_PATH, "edges")
    if os.path.exists(caminho_edges):
        try:
            print("-> Processando Relacionamentos (edges)...")
            # Agrupa dinamicamente pelo edge_type
            query_edges = f"""
                SELECT 
                    edge_type || ' (Aresta)' AS tabela,
                    strftime(safra_dados, '%Y-%m') AS mes,
                    COUNT(*) AS quantidade
                FROM delta_scan('{caminho_edges}')
                GROUP BY 1, 2
            """
            df_edges = con.sql(query_edges).df()
            dfs_coletados.append(df_edges)
        except Exception as e:
            print(f"   [Aviso] Falha ao consultar Arestas: {e}")

    con.close()
    
    if not dfs_coletados:
        print("Nenhum dado encontrado para plotar. Verifique o caminho da silver_stg.")
        return

    # Consolida os dataframes (Nós + Arestas) em um só e ordena cronologicamente
    df_plot = pd.concat(dfs_coletados, ignore_index=True)
    df_plot = df_plot.sort_values(by="mes")

    # ==========================================
    # PLOTAGEM DO GRÁFICO (SEABORN)
    # ==========================================
    plt.figure(figsize=(16, 8))
    sns.set_theme(style="whitegrid")
    
    cores = sns.color_palette("tab10", len(df_plot['tabela'].unique()))
    
    ax = sns.lineplot(
        data=df_plot, 
        x="mes", 
        y="quantidade", 
        hue="tabela",
        marker="o",
        linewidth=2.5,
        markersize=8,
        palette=cores
    )
    
    plt.title("Evolução Mensal da Volumetria - Topologia Consolidada (Camada Silver STG)", fontsize=16, pad=15)
    plt.xlabel("Safra de Referência", fontsize=12)
    plt.ylabel("Quantidade de Registros (Nós e Arestas)", fontsize=12)
    
    plt.xticks(rotation=45)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, loc: "{:,}".format(int(x)).replace(',', '.')))
    
    # Legenda fora do gráfico
    plt.legend(title="Entidades da STG", bbox_to_anchor=(1.01, 1), loc='upper left')
    
    plt.tight_layout()
    os.makedirs("assets", exist_ok=True)
    caminho_imagem = "assets/evolucao_tabelas_silver_stg.png"
    plt.savefig(caminho_imagem, dpi=300, bbox_inches='tight')
    print(f"\n✅ Gráfico gerado e salvo com sucesso em: {os.path.abspath(caminho_imagem)}")

if __name__ == "__main__":
    gerar_grafico_evolucao_stg()