import os
import zipfile
import requests
import pandas as pd
import shutil
import tempfile
from datetime import datetime
from dateutil.relativedelta import relativedelta
import time

# ---------------------------------------------------------
# Configurações do Nextcloud da Receita Federal (WebDAV)
# ---------------------------------------------------------
TOKEN_SHARE = "YggdBLfdninEJX9"
URL_DOWNLOAD_BASE = f"https://arquivos.receitafederal.gov.br/public.php/dav/files/{TOKEN_SHARE}"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
}

CODIGO_NITEROI = "5865"
PASTA_TEMP = "tmp"

os.makedirs(PASTA_TEMP, exist_ok=True)

SCHEMAS_CNPJ = {
    "EMPRESA": [
        "cnpj_basico", "razao_social", "natureza_juridica",
        "qualificacao_responsavel", "capital_social", "porte_empresa",
        "ente_federativo_responsavel"
    ],
    "ESTABELE": [ 
        "cnpj_basico", "cnpj_ordem", "cnpj_dv", "identificador_matriz_filial",
        "nome_fantasia", "situacao_cadastral", "data_situacao_cadastral",
        "motivo_situacao_cadastral", "nome_cidade_exterior", "pais",
        "data_inicio_atividade", "cnae_fiscal_principal", "cnae_fiscal_secundaria",
        "tipo_logradouro", "logradouro", "numero", "complemento", "bairro",
        "cep", "uf", "municipio", "ddd_1", "telefone_1", "ddd_2", "telefone_2",
        "ddd_fax", "fax", "correio_eletronico", "situacao_especial",
        "data_situacao_especial"
    ],
    "SIMPLES": [
        "cnpj_basico", "opcao_pelo_simples", "data_opcao_simples",
        "data_exclusao_simples", "opcao_pelo_mei", "data_opcao_mei",
        "data_exclusao_mei"
    ],
    "SOCIO": [
        "cnpj_basico", "identificador_socio", "nome_socio_razao_social",
        "cnpj_cpf_socio", "qualificacao_socio", "data_entrada_sociedade",
        "pais", "representante_legal", "nome_representante",
        "qualificacao_representante_legal", "faixa_etaria"
    ],
    "PAIS": ["codigo", "descricao"],
    "MUNIC": ["codigo", "descricao"],
    "QUALIF": ["codigo", "descricao"],
    "NATJU": ["codigo", "descricao"],
    "CNAE": ["codigo", "descricao"],
    "MOTIVOS": ["codigo", "descricao"]
}

def gerar_lista_meses(mes_inicio_str, mes_fim_str):
    inicio = datetime.strptime(mes_inicio_str, "%Y-%m")
    fim = datetime.strptime(mes_fim_str, "%Y-%m")
    meses = []
    atual = inicio
    while atual <= fim:
        meses.append(atual.strftime("%Y-%m"))
        atual += relativedelta(months=1)
    return meses

def gerar_links_numerados(diretorio_mes, prefixo, quantidade=10):
    arquivos_urls = []
    for i in range(quantidade):
        nome_arquivo = f"{prefixo}{i}.zip"
        url = f"{URL_DOWNLOAD_BASE}/{diretorio_mes}/{nome_arquivo}"
        arquivos_urls.append((url, nome_arquivo))
    return arquivos_urls

def baixar_e_extrair(url, nome_zip, max_tentativas=5):
    caminho_zip = os.path.join(PASTA_TEMP, nome_zip)
    print(f"  -> A descarregar {nome_zip}")
    
    for tentativa in range(1, max_tentativas + 1):
        try:
            with requests.get(url, stream=True, headers=HEADERS, timeout=(30, 600)) as r:
                r.raise_for_status() 
                content_type = r.headers.get('Content-Type', '')
                if 'text/html' in content_type:
                    raise ValueError("O servidor devolveu uma página HTML em vez de um ficheiro ZIP.")
                    
                with open(caminho_zip, 'wb') as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        if chunk: 
                            f.write(chunk)
            break 
        except Exception as e:
            if tentativa == max_tentativas:
                raise Exception(f"Falha definitiva após {max_tentativas} tentativas. Erro original: {e}")
            print(f"     [!] Falha na rede (Tentativa {tentativa}/{max_tentativas}). Aguardando 10s...")
            time.sleep(10)
            
    print(f"  -> A extrair múltiplos ficheiros de {nome_zip}...")
    arquivos_extraidos = []
    with zipfile.ZipFile(caminho_zip, 'r') as zip_ref:
        zip_ref.extractall(PASTA_TEMP)
        for nome_interno in zip_ref.namelist():
            arquivos_extraidos.append(os.path.join(PASTA_TEMP, nome_interno))
        
    os.remove(caminho_zip)
    return arquivos_extraidos

def processar_estabelecimentos(diretorio_mes, pasta_saida):
    print(f"--- Processando Estabelecimentos ({diretorio_mes}) ---")
    arquivos = gerar_links_numerados(diretorio_mes, "Estabelecimentos")
    dfs_cidade = []
    
    for url, nome_arquivo in arquivos:
        try:
            caminhos_extraidos = baixar_e_extrair(url, nome_arquivo)
            for caminho_arquivo_interno in caminhos_extraidos:
                chunks = pd.read_csv(
                    caminho_arquivo_interno, sep=';', header=None, encoding='latin1', 
                    chunksize=100_000, dtype=str
                )
                for chunk in chunks:
                    chunk_filtrado = chunk[chunk[20] == CODIGO_NITEROI]
                    if not chunk_filtrado.empty:
                        dfs_cidade.append(chunk_filtrado)
                os.remove(caminho_arquivo_interno)
        except Exception as e:
            continue

    if not dfs_cidade:
        print(f"  [AVISO] Nenhum dado encontrado para o mês {diretorio_mes}.")
        return None

    df_final = pd.concat(dfs_cidade)
    caminho_estab = os.path.join(pasta_saida, f"estabelecimentos_{diretorio_mes}.csv")
    caminho_cnpj = os.path.join(pasta_saida, f"cnpj_basico_{diretorio_mes}.csv")
    
    df_final.to_csv(caminho_estab, sep=';', index=False, header=SCHEMAS_CNPJ["ESTABELE"])
    
    cnpjs_basicos_unicos = df_final[0].unique()
    pd.DataFrame(cnpjs_basicos_unicos).to_csv(caminho_cnpj, sep=';', index=False, header=["cnpj_basico"])
    
    return set(cnpjs_basicos_unicos)

def processar_socios(diretorio_mes, pasta_saida, set_cnpjs_basicos):
    print(f"--- Processando Sócios ({diretorio_mes}) ---")
    arquivos = gerar_links_numerados(diretorio_mes, "Socios")
    dfs_socios = []
    
    for url, nome_arquivo in arquivos:
        try:
            caminhos_extraidos = baixar_e_extrair(url, nome_arquivo)
            for caminho_arquivo_interno in caminhos_extraidos:
                chunks = pd.read_csv(
                    caminho_arquivo_interno, sep=';', header=None, encoding='latin1', 
                    chunksize=100_000, dtype=str
                )
                for chunk in chunks:
                    chunk_filtrado = chunk[chunk[0].isin(set_cnpjs_basicos)]
                    if not chunk_filtrado.empty:
                        dfs_socios.append(chunk_filtrado)
                os.remove(caminho_arquivo_interno)
        except Exception as e:
            continue

    if dfs_socios:
        df_final_socios = pd.concat(dfs_socios)
        caminho_socios = os.path.join(pasta_saida, f"socios_{diretorio_mes}.csv")
        df_final_socios.to_csv(caminho_socios, sep=';', index=False, header=SCHEMAS_CNPJ["SOCIO"])

def processar_empresas(diretorio_mes, pasta_saida, set_cnpjs_basicos):
    print(f"--- Processando Empresas ({diretorio_mes}) ---")
    arquivos = gerar_links_numerados(diretorio_mes, "Empresas")
    dfs_empresas = []
    
    for url, nome_arquivo in arquivos:
        try:
            caminhos_extraidos = baixar_e_extrair(url, nome_arquivo)
            for caminho_arquivo_interno in caminhos_extraidos:
                chunks = pd.read_csv(
                    caminho_arquivo_interno, sep=';', header=None, encoding='latin1', 
                    chunksize=100_000, dtype=str
                )
                for chunk in chunks:
                    chunk_filtrado = chunk[chunk[0].isin(set_cnpjs_basicos)]
                    if not chunk_filtrado.empty:
                        dfs_empresas.append(chunk_filtrado)
                os.remove(caminho_arquivo_interno)
        except Exception as e:
            continue

    if dfs_empresas:
        df_final_empresas = pd.concat(dfs_empresas)
        caminho_empresas = os.path.join(pasta_saida, f"empresas_{diretorio_mes}.csv")
        df_final_empresas.to_csv(caminho_empresas, sep=';', index=False, header=SCHEMAS_CNPJ["EMPRESA"])

def processar_simples(diretorio_mes, pasta_saida, set_cnpjs_basicos):
    print(f"--- Processando Simples ({diretorio_mes}) ---")
    url = f"{URL_DOWNLOAD_BASE}/{diretorio_mes}/Simples.zip"
    dfs_simples = []
    
    try:
        caminhos_extraidos = baixar_e_extrair(url, "Simples.zip")
        caminho_arquivo_interno = caminhos_extraidos[0]
        
        chunks = pd.read_csv(
            caminho_arquivo_interno, sep=';', header=None, encoding='latin1', 
            chunksize=100_000, dtype=str
        )
        
        for chunk in chunks:
            # Filtra os CNPJs que pertencem a Niterói usando a coluna 0 (cnpj_basico)
            chunk_filtrado = chunk[chunk[0].isin(set_cnpjs_basicos)]
            if not chunk_filtrado.empty:
                dfs_simples.append(chunk_filtrado)
                
        for lixo in caminhos_extraidos:
            os.remove(lixo)
            
    except Exception as e:
        print(f"  [!] Erro no Simples ou arquivo inexistente no mês: {e}")

    if dfs_simples:
        df_final_simples = pd.concat(dfs_simples)
        caminho_simples = os.path.join(pasta_saida, f"simples_{diretorio_mes}.csv")
        df_final_simples.to_csv(caminho_simples, sep=';', index=False, header=SCHEMAS_CNPJ["SIMPLES"])

def adicionar_header_em_massa(caminho_arquivo, colunas):
    header_string = ";".join(colunas) + "\n"
    temp_fd, temp_path = tempfile.mkstemp(dir=os.path.dirname(caminho_arquivo), text=True)
    try:
        with os.fdopen(temp_fd, 'w', encoding='latin1') as f_out:
            f_out.write(header_string)
            with open(caminho_arquivo, 'r', encoding='latin1') as f_in:
                shutil.copyfileobj(f_in, f_out)
        os.replace(temp_path, caminho_arquivo)
    except Exception as e:
        if os.path.exists(temp_path):
            os.remove(temp_path)

def baixar_tabelas_dominio(diretorio_mes, pasta_saida):
    print(f"--- Baixando Tabelas de Domínio ({diretorio_mes}) ---")
    # 'Simples' foi removido desta lista para evitar download duplicado
    tabelas = ["Motivos", "Municipios", "Naturezas", "Paises", "Qualificacoes"]
    
    for tabela in tabelas:
        nome_arquivo = f"{tabela}.zip"
        url = f"{URL_DOWNLOAD_BASE}/{diretorio_mes}/{nome_arquivo}"
        try:
            caminhos_extraidos = baixar_e_extrair(url, nome_arquivo)
            caminho_csv_temp = caminhos_extraidos[0]
            caminho_final = os.path.join(pasta_saida, f"{tabela.lower()}_{diretorio_mes}.csv")
            shutil.move(caminho_csv_temp, caminho_final)
            
            chave_schema = None
            tabela_upper = tabela.upper()
            if "MUNICIPIO" in tabela_upper: chave_schema = "MUNIC"
            elif "PAIS" in tabela_upper: chave_schema = "PAIS"
            elif "QUALIFICACAO" in tabela_upper: chave_schema = "QUALIF"
            elif "NATUREZA" in tabela_upper: chave_schema = "NATJU"
            elif "MOTIVO" in tabela_upper: chave_schema = "MOTIVOS"
            
            if chave_schema and chave_schema in SCHEMAS_CNPJ:
                adicionar_header_em_massa(caminho_final, SCHEMAS_CNPJ[chave_schema])
            
            for lixo in caminhos_extraidos[1:]:
                os.remove(lixo)
        except Exception as e:
            continue

if __name__ == "__main__":
    print("--- INICIANDO PIPELINE MULTI-MESES ---")
    
    MES_INICIAL = "2025-04"
    MES_FINAL = "2026-06" 
    
    lista_meses = gerar_lista_meses(MES_INICIAL, MES_FINAL)
    
    for mes in lista_meses:
        print(f"\n=========================================")
        print(f" INICIANDO PROCESSAMENTO: ANO/MÊS {mes}")
        print(f"=========================================")
        
        pasta_saida = os.path.join("dados", mes)
        os.makedirs(pasta_saida, exist_ok=True)
        
        try:
            set_cnpjs = processar_estabelecimentos(mes, pasta_saida)
            
            if set_cnpjs is not None:
                processar_socios(mes, pasta_saida, set_cnpjs)
                processar_empresas(mes, pasta_saida, set_cnpjs)
                processar_simples(mes, pasta_saida, set_cnpjs) # Chamada nova!
                baixar_tabelas_dominio(mes, pasta_saida)
                print(f"-> Mês {mes} concluído com sucesso!")
            else:
                print(f"-> Pulando cruzamentos para {mes} por falta de estabelecimentos-base.")
                
        except Exception as e:
            print(f"-> ERRO INESPERADO no mês {mes}: {e}")
            
    print("\n--- PIPELINE FINALIZADO ---")