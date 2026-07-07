import os
import duckdb
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from dotenv import load_dotenv

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
VERTICES_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_stg", "vertices")

def plotar_power_law(safra: str):
    print(f"{'='*60}")
    print(f"📊 ANALISANDO DISTRIBUIÇÃO DE GRAUS | SAFRA: {safra}")
    print(f"{'='*60}\n")
    
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    
    # Agrupa pela quantidade de conexões (degree) e conta quantos nós possuem aquele grau
    # Ignoramos nós com grau 0 (desconectados) pois log(0) é indefinido
    query = f"""
        SELECT 
            degree, 
            COUNT(*) as quantidade_nos
        FROM delta_scan('{VERTICES_PATH}')
        WHERE CAST(safra_dados AS VARCHAR) LIKE '{safra}%'
          AND degree > 0
        GROUP BY degree
        ORDER BY degree
    """
    
    try:
        print("-> Executando query no DuckDB...")
        df_dist = con.sql(query).df()
        
        if df_dist.empty:
            print("Nenhum dado encontrado para plotar.")
            return

        print(f"-> Dados extraídos. Maior grau encontrado: {df_dist['degree'].max()}")
        print("-> Gerando gráfico Log-Log...")

        # Configuração visual do gráfico
        plt.figure(figsize=(12, 7))
        sns.set_theme(style="whitegrid")
        
        # Usamos scatterplot porque linhas conectadas podem ficar confusas na cauda longa
        sns.scatterplot(
            data=df_dist, 
            x='degree', 
            y='quantidade_nos', 
            color='#e74c3c', 
            alpha=0.7, 
            edgecolor=None,
            s=40
        )
        
        # O segredo da Power Law: Escalas logarítmicas em ambos os eixos
        plt.xscale('log')
        plt.yscale('log')
        
        plt.title('Distribuição de Graus do Grafo (Escala Log-Log)\nTeste de Redes Livres de Escala (Power Law)', fontsize=16, pad=15)
        plt.xlabel('Grau do Nó (k) - Escala Log', fontsize=12)
        plt.ylabel('Quantidade de Nós P(k) - Escala Log', fontsize=12)
        
        # Grid auxiliar para facilitar a leitura na escala log
        plt.grid(True, which="both", ls="--", alpha=0.5)
        
        caminho_imagem = "assets/distribuicao_graus_powerlaw.png"
        plt.tight_layout()
        plt.savefig(caminho_imagem, dpi=300)
        
        print(f"✅ Gráfico salvo com sucesso em: {os.path.abspath(caminho_imagem)}")
        
        # Mostra o top 10 maiores nós ("Hubs") no terminal
        print("\n🏆 Top 10 Maiores 'Hubs' da Rede (Super-nós):")
        top_10 = df_dist.tail(10).sort_values(by='degree', ascending=False)
        top_10['quantidade_nos'] = top_10['quantidade_nos'].apply(lambda x: f"{x:,}".replace(",", "."))
        print(top_10.to_string(index=False))

    except Exception as e:
        print(f"Erro: {e}")
    finally:
        con.close()

if __name__ == "__main__":
    plotar_power_law("2025-04")