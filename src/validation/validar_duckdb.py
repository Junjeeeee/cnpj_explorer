import os
import duckdb
from dotenv import load_dotenv

# Garante que estamos puxando o mesmo caminho absoluto usado pelo PySpark
load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
caminho_empresas = os.path.join(DATA_PATH_ROOT, "bronze", "2026-05", "empresas")

# Print rápido só para você confirmar visualmente o caminho que ele montou
print(f"Lendo Delta Table de: {caminho_empresas}\n")

query = f"""
    INSTALL delta;
    LOAD delta;
    
    SELECT origin_id, node_type, razao_social, porte_empresa 
    FROM delta_scan('{caminho_empresas}')
    LIMIT 10;
"""

duckdb.sql(query).show()