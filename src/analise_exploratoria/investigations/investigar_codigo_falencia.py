import os
import duckdb
from dotenv import load_dotenv

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
ESTAB_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_src", "nodes", "estabelecimento")

con = duckdb.connect()
con.execute("INSTALL delta; LOAD delta;")

print("🔍 PROFILING DE SITUAÇÃO CADASTRAL E MOTIVOS (Não-Ativas)\n")

query = f"""
    SELECT 
        situacao_cadastral, 
        motivo_situacao_cadastral, 
        COUNT(*) AS quantidade
    FROM delta_scan('{ESTAB_PATH}')
    WHERE situacao_cadastral != '02' -- 02 é ATIVA, vamos ignorar para limpar a tela
    GROUP BY 1, 2
    ORDER BY quantidade DESC
    LIMIT 15
"""

df = con.sql(query).df()
print(df.to_string(index=False))