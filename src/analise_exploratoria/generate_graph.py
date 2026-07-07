import sys
import os

# Adiciona a raiz do projeto no PYTHONPATH em tempo de execução
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from graphframes import GraphFrame

from lib.graph_utils import pegar_no_aleatorio, extrair_ego_graph_com_poda,visualizar_e_salvar_grafo_interativo

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
SILVER_STG_PATH = os.path.join(DATA_PATH_ROOT, "silver", "silver_stg")

def iniciar_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("MineracaoReceita_Graph_Interactive") \
        .config("spark.driver.memory", "6g") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0,graphframes:graphframes:0.8.3-spark3.5-s_2.12") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def carregar_grafo_stg(spark: SparkSession, safra: str) -> GraphFrame:
    print(f"\n⏳ Carregando o Grafo da Safra '{safra}' na memória...")
    try:
        v = spark.read.format("delta").load(f"{SILVER_STG_PATH}/vertices").filter(col("safra_dados") == safra)
        e = spark.read.format("delta").load(f"{SILVER_STG_PATH}/edges").filter(col("safra_dados") == safra)
        return GraphFrame(v, e)
    except Exception as err:
        print(f"❌ Erro ao carregar a safra '{safra}'. Verifique se os dados existem. ({err})")
        return None

def limpar_tela():
    os.system('cls' if os.name == 'nt' else 'clear')

def menu_interativo():
    limpar_tela()
    print(f"{'='*60}")
    print("🕵️‍♂️  GERADOR INTERATIVO DE EGO-GRAPHS (RECEITA FEDERAL)")
    print(f"{'='*60}")
    
    # 1. Definição da Safra Dinâmica
    safra_alvo = input("📅 Digite a Safra para análise [Padrão: 2025-04-01]: ").strip() or "2025-04-01"
    
    spark = iniciar_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    g = carregar_grafo_stg(spark, safra_alvo)
    if not g:
        spark.stop()
        return

    limpar_tela()
    
    while True:
        print(f"{'='*60}")
        print(f"🕸️  GRAFO ATIVO | SAFRA: {safra_alvo}")
        print(f"{'='*60}")
        print("1. 🎯 Inserir um Nó Específico (Por ID ou Tipo/CNPJ)")
        print("2. 🎲 Sortear um Nó Aleatório")
        print("3. ❌ Sair")
        print(f"{'-'*60}")
        
        escolha = input("Escolha uma opção (1, 2 ou 3): ").strip()
        
        if escolha == '3':
            print("Encerrando o Spark e saindo... Até a próxima!")
            break
            
        elif escolha not in ['1', '2']:
            print("Opção inválida! Tente novamente.\n")
            continue

        root_id = None
        nome_arquivo_base = "ego_graph"
        
        # ==========================================
        # OPÇÃO 1: NÓ ESPECÍFICO
        # ==========================================
        if escolha == '1':
            print("\nComo deseja buscar o nó raiz?")
            print("  A) Por Hash ID exato (ex: -6494854869406208784)")
            print("  B) Por Tipo e ID do Negócio (ex: pessoa_juridica + 24102209)")
            sub_escolha = input("Opção (A/B): ").strip().upper()
            
            if sub_escolha == 'A':
                try:
                    root_id = int(input("   👉 Digite o Hash ID exato: ").strip())
                    nome_arquivo_base = f"ego_{root_id}"
                except ValueError:
                    print("   ❌ ID inválido. Deve ser um número inteiro.")
                    continue
                    
            elif sub_escolha == 'B':
                tipo = input("   Tipo (pessoa_juridica, estabelecimento, pessoa_fisica): ").strip()
                id_base = input("   ID Base (CNPJ8, CNPJ14 ou CPF mascarado ***000000**): ").strip()
                
                # Monta a string do node_id exatamente como foi modelado na Silver SRC
                if tipo == 'pessoa_fisica':
                    string_node = f"{id_base}_socio"
                else:
                    string_node = f"{id_base}_{tipo}"
                
                # Delega ao motor C/JVM do Spark a função de gerar o xxhash64 idêntico
                root_id = spark.sql(f"SELECT xxhash64('{string_node}')").collect()[0][0]
                print(f"   [!] String montada: '{string_node}'")
                print(f"   [!] Hash gerado pelo Spark: {root_id}")
                
                nome_arquivo_base = f"ego_{tipo}_{id_base}"
                
            else:
                print("   ❌ Opção inválida.")
                continue

        # ==========================================
        # OPÇÃO 2: NÓ ALEATÓRIO
        # ==========================================
        elif escolha == '2':
            print("\n⚙️  Parâmetros do Sorteio (Deixe em branco para ignorar):")
            target_type = input("   Tipo de Nó (pessoa_juridica, estabelecimento, pessoa_fisica, telefone, cep, email): ").strip() or None
            raw_degree = input("   Grau exato (ex: 5): ").strip()
            target_degree = int(raw_degree) if raw_degree.isdigit() else None
            
            print("\n🎲 Sorteando nó no Spark...")
            no_sorteado = pegar_no_aleatorio(g, target_type, target_degree)
            
            if not no_sorteado:
                print("Voltando ao menu inicial...\n")
                continue
                
            root_id = no_sorteado['id']
            nome_arquivo_base = f"ego_random_{root_id}"

        # ==========================================
        # PARÂMETROS DA TRAVESSIA (PODA E PROFUNDIDADE)
        # ==========================================
        print(f"\n📏 Configurações do Ego-Graph para o Hash: {root_id}")
        raw_depth = input("   Profundidade da busca [Padrão = 2]: ").strip()
        max_depth = int(raw_depth) if raw_depth.isdigit() else 2
        
        raw_thresh = input("   Trava de Grau (Super-nós) [Padrão = 50]: ").strip()
        max_thresh = int(raw_thresh) if raw_thresh.isdigit() else 50
        
        # ==========================================
        # EXECUÇÃO E GERAÇÃO
        # ==========================================
        print(f"\n🚀 Extraindo subgrafo (Profundidade: {max_depth}, Trava: {max_thresh})...")
        df_nodes, df_edges = extrair_ego_graph_com_poda(
            g=g, 
            root_id=root_id, 
            max_depth=max_depth, 
            max_degree_threshold=max_thresh
        )
        
        qtd_nodes = df_nodes.count()
        if qtd_nodes <= 1:
            print("⚠️ Esse nó não tem vizinhos (ou todos foram bloqueados pela trava de grau). Tente outro!\n")
            input("Pressione [ENTER] para continuar...")
            limpar_tela()
            continue
            
        print(f"✅ Subgrafo extraído! ({qtd_nodes} nós encontrados). Renderizando imagem...")
        
        nome_arquivo = f"{nome_arquivo_base}_d{max_depth}_t{max_thresh}.png"
        caminho_salvo = visualizar_e_salvar_grafo_interativo(df_nodes, df_edges, nome_arquivo)
        
        input("\nPressione [ENTER] para voltar ao menu...")
        limpar_tela()

    spark.stop()

if __name__ == "__main__":
    menu_interativo()