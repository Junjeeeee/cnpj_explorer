import os
from dotenv import load_dotenv
from tqdm import tqdm
from generate_silver_tables import iniciar_spark, processar_mes_silver
import shutil

load_dotenv()
DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
BRONZE_PATH = os.path.join(DATA_PATH_ROOT, "bronze")



def limpar_diretorio_silver():
    caminho = os.path.join(DATA_PATH_ROOT, "silver", "silver_src")
    if os.path.exists(caminho):
        print(f"🧹 Limpando camada Silver SRC: {caminho}")
        shutil.rmtree(caminho)

def orquestrar_carga_silver():
    print(f"{'='*50}\n⚙️ INICIANDO CARGA TOTAL DA CAMADA SILVER\n{'='*50}")

    # Descobre todos os meses que já foram processados na camada Bronze
    meses = sorted([d for d in os.listdir(BRONZE_PATH) if os.path.isdir(os.path.join(BRONZE_PATH, d))])

    if not meses:
        print("Nenhum mês encontrado no diretório bronze.")
        return

    spark = iniciar_spark()
    spark.sparkContext.setLogLevel("ERROR")

    # Loop principal encapsulado no tqdm para barra de progresso
    with tqdm(total=len(meses), desc="Safra", unit="mês") as pbar:
        for mes in meses:
            pbar.set_postfix({"Processando": mes})
            
            try:
                # Chama o motor passando o mês do laço
                processar_mes_silver(spark, mes)
            except Exception as e:
                print(f"\n❌ Erro crítico ao processar o mês {mes}: {e}")
                raise e # Força a parada do código para evitar gravar dados corrompidos
            
            pbar.update(1)

    spark.stop()
    print(f"\n{'='*50}\n✅ CARGA DA CAMADA SILVER FINALIZADA COM SUCESSO!\n{'='*50}")

if __name__ == "__main__":
    orquestrar_carga_silver()