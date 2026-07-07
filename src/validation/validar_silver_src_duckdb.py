import os
import duckdb
import pandas as pd
from dotenv import load_dotenv

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
SILVER_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_src") # Apontando para silver_src

def validar_camada_silver(filtro_tempo: str):
    print(f"{'='*80}")
    print(f"🔎 VALIDAÇÃO DE DATA QUALITY - SILVER | FILTRO: '{filtro_tempo}'")
    print(f"{'='*80}\n")
    
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    
    # Configurações do Pandas para exibição completa no terminal
    pd.set_option('display.max_columns', None)
    pd.set_option('display.width', 2000)
    pd.set_option('display.max_colwidth', 50)
    
    entidades = {
        "NÓS (NODES)": [
            ("nodes", "pessoa_juridica", "node_type", "node_id"),
            ("nodes", "estabelecimento", "node_type", "node_id"),
            ("nodes", "pessoa_fisica", "node_type", "node_id")
        ],
        "ARESTAS (EDGES)": [
            ("edges", "tem_filial", "edge_type", "edge_id"),
            ("edges", "socio_de", "edge_type", "edge_id"),
            ("edges", "tem_email", "edge_type", "edge_id"),
            ("edges", "tem_cep", "edge_type", "edge_id"),
            ("edges", "tem_telefone", "edge_type", "edge_id")
        ]
    }
    
    for categoria, lista_tabelas in entidades.items():
        print(f"\n{'-'*35} {categoria} {'-'*35}")
        
        for pasta_camada, nome_tabela, coluna_tipo, coluna_pk in lista_tabelas:
            caminho_tabela = os.path.join(SILVER_PATH, pasta_camada, nome_tabela)
            
            if not os.path.exists(caminho_tabela):
                print(f"\n⚠️ Tabela '{nome_tabela}' ignorada (não encontrada).")
                continue
            
            print(f"\n▶ TABELA: {nome_tabela.upper()}")
            
            try:
                # ---------------------------------------------------------
                # 1. VOLUMETRIA BÁSICA (Adicionado CAST no WHERE)
                # ---------------------------------------------------------
                query_count = f"""
                    SELECT {coluna_tipo} AS tipo, COUNT(*) AS qtd
                    FROM delta_scan('{caminho_tabela}')
                    WHERE CAST(safra_dados AS VARCHAR) LIKE '{filtro_tempo}%'
                    GROUP BY 1
                """
                df_count = con.sql(query_count).df()
                
                if df_count.empty:
                    print(f"   [ Vazio ] Nenhum registro para '{filtro_tempo}'.")
                    continue
                
                total_linhas = df_count['qtd'].sum()
                print(f"   📊 Volumetria Total: {total_linhas:,}".replace(",", "."))
                
                # ---------------------------------------------------------
                # 2. VALIDAÇÃO DE CHAVE PRIMÁRIA (Adicionado CAST no WHERE)
                # ---------------------------------------------------------
                query_pk = f"""
                    SELECT {coluna_pk}, COUNT(*) as qtd_repeticoes
                    FROM delta_scan('{caminho_tabela}')
                    WHERE CAST(safra_dados AS VARCHAR) LIKE '{filtro_tempo}%'
                    GROUP BY {coluna_pk}
                    HAVING COUNT(*) > 1
                    LIMIT 5
                """
                df_pk = con.sql(query_pk).df()
                
                if df_pk.empty:
                    print(f"   🔑 Primary Key ({coluna_pk}): OK (0 duplicatas)")
                else:
                    print(f"   ❌ ALERTA: Duplicatas encontradas na PK '{coluna_pk}'!")
                    print("   " + df_pk.to_string(index=False).replace("\n", "\n   "))
                
                # ---------------------------------------------------------
                # 3. CONTAGEM DE NULOS POR COLUNA (Adicionado CAST no WHERE)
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
                # 4. AMOSTRAGEM HEAD (Adicionado CAST no WHERE e trocado por Pandas)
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
                print(f"   [Erro] Falha ao processar {nome_tabela}: {e}")
                
    con.close()
    print(f"\n{'='*80}")
    print("✅ VALIDAÇÃO CONCLUÍDA")
    print(f"{'='*80}\n")

if __name__ == "__main__":
    ano_ou_mes_alvo = "2025-04" 
    validar_camada_silver(ano_ou_mes_alvo)