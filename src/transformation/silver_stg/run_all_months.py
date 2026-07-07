import os
from dotenv import load_dotenv
from tqdm import tqdm
from build_graph_stg import iniciar_spark, construir_esqueleto_grafo
import shutil

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
BRONZE_PATH =  os.path.join(DATA_PATH_ROOT, "bronze")

def limpar_diretorio_stg():
    # CORRIGIDO: Agora aponta estritamente para a silver_stg
    caminho = os.path.join(DATA_PATH_ROOT, "silver", "silver_stg")
    if os.path.exists(caminho):
        print(f"🧹 Limpando camada Silver STG: {caminho}")
        shutil.rmtree(caminho)

def orquestrar_carga_stg():
    print(f"{'='*50}\n⚙️ INICIANDO CARGA TOTAL DA CAMADA SILVER STG (GRAFOS)\n{'='*50}")

    # Descobre os meses disponíveis olhando para a camada anterior (SRC)
    if not os.path.exists(BRONZE_PATH):
        print(f"❌ Diretório base não encontrado: {BRONZE_PATH}")
        return
        
    meses = sorted([d for d in os.listdir(BRONZE_PATH) if os.path.isdir(os.path.join(BRONZE_PATH, d))])

    if not meses:
        print("Nenhum mês (safra) encontrado na camada BRONZE.")
        return

    # Opcional: Chama a limpeza total da STG antes de começar o full load
    limpar_diretorio_stg()

    spark = iniciar_spark()
    spark.sparkContext.setLogLevel("ERROR")

    # Loop principal encapsulado no tqdm para barra de progresso
    with tqdm(total=len(meses), desc="Safra", unit="mês") as pbar:
        for mes in meses:
            pbar.set_postfix({"Processando": mes})
            
            try:
                # Chama o motor passando o mês do laço
                construir_esqueleto_grafo(spark, mes)
            except Exception as e:
                print(f"\n❌ Erro crítico ao processar o mês {mes}: {e}")
                spark.stop()
                raise e # Força a parada para evitar dados corrompidos
            
            pbar.update(1)

    spark.stop()
    print(f"\n{'='*50}\n✅ CARGA DA CAMADA SILVER STG FINALIZADA COM SUCESSO!\n{'='*50}")

if __name__ == "__main__":
    orquestrar_carga_stg()
