import os
import duckdb
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from dotenv import load_dotenv

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
SILVER_SRC_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_src")

def gerar_grafico_evolucao_silver():
    print(f"{'='*50}\n📈 INICIANDO VOLUMETRIA POR TABELA (SILVER_SRC)\n{'='*50}")
    
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    
    entidades = {
        "Nós": ["pessoa_juridica", "estabelecimento", "pessoa_fisica"],
        "Arestas": ["tem_filial", "socio_de", "tem_email", "tem_cep", "tem_telefone"]
    }
    
    dfs_coletados = []
    
    for tipo_entidade, tabelas in entidades.items():
        for tab in tabelas:
            caminho_tabela = os.path.join(SILVER_SRC_PATH, "nodes" if tipo_entidade == "Nós" else "edges", tab)
            
            if os.path.exists(caminho_tabela):
                try:
                    print(f"-> Processando {tab} ({tipo_entidade})...")
                    
                    # O DuckDB faz o GROUP BY da tabela particionada direto do disco
                    query = f"""
                        SELECT 
                            '{tab} ({tipo_entidade})' AS tabela,
                            strftime(safra_dados, '%Y-%m') AS mes,
                            COUNT(*) AS quantidade
                        FROM delta_scan('{caminho_tabela}')
                        GROUP BY 2
                    """
                    df_temp = con.sql(query).df()
                    dfs_coletados.append(df_temp)
                except Exception as e:
                    print(f"   [Aviso] Falha ao consultar {tab}: {e}")

    con.close()
    
    if not dfs_coletados:
        print("Nenhum dado encontrado para plotar. Verifique o caminho da silver_src.")
        return

    # Consolida todos os dataframes em um só e ordena pelo tempo
    df_plot = pd.concat(dfs_coletados, ignore_index=True)
    df_plot = df_plot.sort_values(by="mes")

    # ==========================================
    # PLOTAGEM DO GRÁFICO (SEABORN)
    # ==========================================
    plt.figure(figsize=(16, 8))
    sns.set_theme(style="whitegrid")
    
    # Criando uma paleta de cores para diferenciar Nós de Arestas facilmente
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
    
    plt.title("Evolução Mensal da Volumetria - Grafo Relacional (Camada Silver SRC)", fontsize=16, pad=15)
    plt.xlabel("Safra de Referência", fontsize=12)
    plt.ylabel("Quantidade de Registros (Nós e Arestas)", fontsize=12)
    
    plt.xticks(rotation=45)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, loc: "{:,}".format(int(x)).replace(',', '.')))
    
    # Ajustando a legenda para ficar fora do gráfico e não tampar os dados
    plt.legend(title="Entidades do Grafo", bbox_to_anchor=(1.01, 1), loc='upper left')
    
    plt.tight_layout()
    caminho_imagem = "assets/evolucao_tabelas_silver_src.png"
    plt.savefig(caminho_imagem, dpi=300, bbox_inches='tight')
    print(f"\n✅ Gráfico gerado e salvo com sucesso em: {os.path.abspath(caminho_imagem)}")

if __name__ == "__main__":
    gerar_grafico_evolucao_silver()