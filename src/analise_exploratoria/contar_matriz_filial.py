import os
import duckdb
import pandas as pd
from dotenv import load_dotenv

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
CAMINHO_ESTABELECIMENTOS = os.path.join(DATA_PATH_ROOT, "silver", "silver_src", "nodes", "estabelecimento")

def analisar_proporcao_matriz_filial(safra: str):
    print(f"{'='*60}")
    print(f"🏢 PROPORÇÃO MATRIZ VS FILIAL | SAFRA: {safra}")
    print(f"{'='*60}\n")
    
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    
    query = f"""
        SELECT 
            CASE 
                WHEN matriz = TRUE THEN 'Matriz (0001)'
                ELSE 'Filial'
            END AS tipo_estabelecimento,
            COUNT(*) AS quantidade,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS percentual
        FROM delta_scan('{CAMINHO_ESTABELECIMENTOS}')
        WHERE CAST(safra_dados AS VARCHAR) LIKE '{safra}%'
        GROUP BY matriz
        ORDER BY quantidade DESC
    """
    
    try:
        df_resultado = con.sql(query).df()
        
        # Formatação para o terminal ficar limpo
        df_resultado['quantidade'] = df_resultado['quantidade'].apply(lambda x: f"{x:,}".replace(",", "."))
        df_resultado['percentual'] = df_resultado['percentual'].apply(lambda x: f"{x}%")
        
        print(df_resultado.to_string(index=False))
        
    except Exception as e:
        print(f"Erro ao executar a query: {e}")
    finally:
        con.close()

if __name__ == "__main__":
    # Ajuste para a safra que você acabou de processar e validar
    analisar_proporcao_matriz_filial("2025-04")