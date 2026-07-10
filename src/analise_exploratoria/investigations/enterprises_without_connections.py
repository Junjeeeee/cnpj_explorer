import os
import duckdb
import pandas as pd
from dotenv import load_dotenv

def verificar_proporcao_e_grau_estruturas():
    print(f"{'='*80}\n🔍 ANALISANDO PROPORÇÃO E GRAU MÉDIO DAS ESTRUTURAS (ABT GOLD)\n{'='*80}")
    
    load_dotenv()
    DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
    GOLD_FEATURES_PATH = os.path.join(DATA_PATH_ROOT, "gold", "abt_falencias_empresas")

    if not os.path.exists(GOLD_FEATURES_PATH):
        print(f"❌ Erro: O diretório {GOLD_FEATURES_PATH} não foi encontrado.")
        return

    # Inicializa DuckDB e carrega o leitor de Delta Lake
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")

    # Query estendida para calcular a média dos graus de contato por tipo de estrutura
    query = f"""
        SELECT 
            CASE 
                WHEN g2_qtd_socios_pf = 0 AND g2_qtd_socios_pj = 0 THEN 'Empresa Individual (Sem QSA)' 
                ELSE 'Sociedade (Com QSA)' 
            END AS tipo_estrutura,
            COUNT(*) AS qtd_empresas,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS percentual_base,
            ROUND(AVG(g2_grau_medio_telefone), 2) AS grau_med_telefone,
            ROUND(AVG(g2_grau_medio_cep), 2) AS grau_med_cep,
            ROUND(AVG(g2_grau_medio_email), 2) AS grau_med_email
        FROM delta_scan('{GOLD_FEATURES_PATH}')
        GROUP BY 1;
    """
    
    # Executa e exibe o resultado tabulado
    df = con.sql(query).df()
    print("\n📊 DISTRIBUIÇÃO E CONECTIVIDADE NA BASE:")
    print(df.to_string(index=False))
    
    con.close()
    print(f"\n{'='*80}\n✅ ANÁLISE CONCLUÍDA!\n{'='*80}")

if __name__ == "__main__":
    verificar_proporcao_e_grau_estruturas()