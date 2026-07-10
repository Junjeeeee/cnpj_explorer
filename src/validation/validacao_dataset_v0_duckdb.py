import os
import duckdb
import pandas as pd
from dotenv import load_dotenv

def validar_abt_gold():
    load_dotenv()
    DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
    GOLD_FEATURES_PATH = os.path.join(DATA_PATH_ROOT, "gold", "abt_falencias_empresas")

    if not os.path.exists(GOLD_FEATURES_PATH):
        print(f"❌ Erro: O diretório {GOLD_FEATURES_PATH} não foi encontrado.")
        return

    print(f"{'='*60}\n📊 ANALISANDO SAÚDE DA ABT (GOLD)\n{'='*60}")
    
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")

    # 1. Estatísticas de resumo de todas as colunas
    print("⏳ Calculando estatísticas descritivas (min, max, mean, nulls)...")
    
    # O SUMMARIZE retorna: column_name, column_type, min, max, approx_unique, null_percentage, avg, std, count
    query_stats = f"SUMMARIZE SELECT * FROM delta_scan('{GOLD_FEATURES_PATH}')"
    df_stats = con.sql(query_stats).df()

    # Debug: Imprimir colunas caso falhe, para você ver o que está disponível
    print("\n📋 COLUNAS DISPONÍVEIS NO SUMMARIZE:")
    print(df_stats.columns.tolist())

    # Ajustar a exibição do pandas
    pd.set_option('display.max_columns', None)
    pd.set_option('display.width', 2000)

    print("\n📋 ESTATÍSTICAS DESCRITIVAS (Todas as colunas):")
    # Imprime tudo sem tentar filtrar colunas pelo nome, assim não dá KeyError
    print(df_stats.to_string(index=False))

    # 2. Resumo do Target específico
    print("\n\n⏳ Validando balanceamento do Target...")
    query_y = f"""
        SELECT 
            y_falencia, 
            COUNT(*) AS qtd,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct
        FROM delta_scan('{GOLD_FEATURES_PATH}')
        GROUP BY 1
    """
    print(con.sql(query_y).df().to_string(index=False))

    con.close()
    print(f"\n{'='*60}\n✅ VALIDAÇÃO CONCLUÍDA!\n{'='*60}")

if __name__ == "__main__":
    validar_abt_gold()