import os
import duckdb
import pandas as pd
from dotenv import load_dotenv

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
# Apontando especificamente para a camada STG do Grafo
SILVER_STG_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_stg")

def validar_stg_graph(filtro_tempo: str):
    print(f"{'='*80}")
    print(f"🕸️ VALIDAÇÃO DE DATA QUALITY - GRAFO (SILVER STG) | FILTRO: '{filtro_tempo}'")
    print(f"{'='*80}\n")
    
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    
    pd.set_option('display.max_columns', None)
    pd.set_option('display.width', 2000)
    pd.set_option('display.max_colwidth', 60)
    
    # Estrutura super enxuta do GraphFrames: apenas duas tabelas
    tabelas_grafo = {
        "VÉRTICES (NODES)": {
            "nome_pasta": "vertices",
            "coluna_pk": "id",
            "coluna_tipo": "node_type"
        },
        "ARESTAS (EDGES)": {
            "nome_pasta": "edges",
            "coluna_pk": "edge_hash_id",
            "coluna_tipo": "edge_type"
        }
    }
    
    for categoria, config in tabelas_grafo.items():
        print(f"\n{'-'*35} {categoria} {'-'*35}")
        
        caminho_tabela = os.path.join(SILVER_STG_PATH, config['nome_pasta'])
        
        if not os.path.exists(caminho_tabela):
            print(f"\n⚠️ Tabela '{config['nome_pasta']}' ignorada (diretório não encontrado).")
            continue
            
        try:
            # ---------------------------------------------------------
            # 1. VOLUMETRIA E DISTRIBUIÇÃO INTERNA
            # ---------------------------------------------------------
            query_count = f"""
                SELECT {config['coluna_tipo']} AS tipo, COUNT(*) AS qtd
                FROM delta_scan('{caminho_tabela}')
                WHERE CAST(safra_dados AS VARCHAR) LIKE '{filtro_tempo}%'
                GROUP BY 1
                ORDER BY qtd DESC
            """
            df_count = con.sql(query_count).df()
            
            if df_count.empty:
                print(f"   [ Vazio ] Nenhum registro para '{filtro_tempo}'.")
                continue
            
            total_linhas = df_count['qtd'].sum()
            print(f"   📊 Volumetria Total: {total_linhas:,}".replace(",", "."))
            print("\n   Distribuição por Tipo:")
            df_count['qtd'] = df_count['qtd'].apply(lambda x: f"{x:,}".replace(",", "."))
            print("   " + df_count.to_string(index=False).replace("\n", "\n   "))
            print("")
            
            # ---------------------------------------------------------
            # 2. VALIDAÇÃO DE CHAVE PRIMÁRIA (DUPLICATAS)
            # ---------------------------------------------------------
            query_pk = f"""
                SELECT {config['coluna_pk']}, COUNT(*) as qtd_repeticoes
                FROM delta_scan('{caminho_tabela}')
                WHERE CAST(safra_dados AS VARCHAR) LIKE '{filtro_tempo}%'
                GROUP BY {config['coluna_pk']}
                HAVING COUNT(*) > 1
                LIMIT 5
            """
            df_pk = con.sql(query_pk).df()
            
            if df_pk.empty:
                print(f"   🔑 Primary Key ({config['coluna_pk']}): OK (0 duplicatas)")
            else:
                print(f"   ❌ ALERTA: Duplicatas encontradas na PK '{config['coluna_pk']}'!")
                print("   " + df_pk.to_string(index=False).replace("\n", "\n   "))
            
            # ---------------------------------------------------------
            # 3. CONTAGEM DE NULOS
            # ---------------------------------------------------------
            colunas = con.sql(f"SELECT * FROM delta_scan('{caminho_tabela}') LIMIT 0").columns
            nulos_selects = [f"COUNT(*) - COUNT({c}) AS {c}" for c in colunas]
            query_nulos = f"""
                SELECT {', '.join(nulos_selects)} 
                FROM delta_scan('{caminho_tabela}') 
                WHERE CAST(safra_dados AS VARCHAR) LIKE '{filtro_tempo}%'
            """
            df_nulos = con.sql(query_nulos).df()
            dict_nulos = df_nulos.iloc[0].to_dict()
            colunas_com_nulos = {k: v for k, v in dict_nulos.items() if v > 0}
            
            if not colunas_com_nulos:
                print("   🧊 Completude: 100% preenchido (0 nulos)")
            else:
                print("   🧊 Colunas com Valores Nulos:")
                for col, qtd_nulos in colunas_com_nulos.items():
                    percentual = (qtd_nulos / total_linhas) * 100
                    print(f"      - {col}: {qtd_nulos:,} nulos ({percentual:.1f}%)".replace(",", "."))

            # ---------------------------------------------------------
            # 4. AMOSTRAGEM HEAD
            # ---------------------------------------------------------
            print("\n   🔍 Amostra de Dados (Limit 3):")
            query_head = f"""
                SELECT * FROM delta_scan('{caminho_tabela}')
                WHERE CAST(safra_dados AS VARCHAR) LIKE '{filtro_tempo}%'
                LIMIT 3
            """
            df_head = con.sql(query_head).df()
            print("   " + df_head.to_string(index=False).replace("\n", "\n   "))
            
        except Exception as e:
            print(f"   [Erro] Falha ao processar {config['nome_pasta']}: {e}")
            
    con.close()
    print(f"\n{'='*80}")
    print("✅ VALIDAÇÃO DO GRAFO CONCLUÍDA")
    print(f"{'='*80}\n")

if __name__ == "__main__":
    ano_ou_mes_alvo = "2025-04" 
    validar_stg_graph(ano_ou_mes_alvo)