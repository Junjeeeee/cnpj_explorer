import os
import pandas as pd
import networkx as nx
import matplotlib.pyplot as plt
from pyvis.network import Network
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from graphframes import GraphFrame
from pyspark.sql.functions import col, lit, rand

def pegar_no_aleatorio(g, target_type=None, target_degree=None):
    """
    Retorna um nó aleatório do grafo.
    Permite forçar a busca por um tipo específico (ex: 'pessoa_juridica') 
    e por um grau exato (ex: 5).
    """
    df_v = g.vertices
    
    # Aplica o filtro de tipo de nó, se o usuário pedir
    if target_type:
        df_v = df_v.filter(col("node_type") == target_type)
        
    # Aplica o filtro de grau exato, se o usuário pedir
    if target_degree is not None:
        df_v = df_v.filter(col("degree") == target_degree)
        
    # Ordena aleatoriamente e pega o primeiro da lista
    resultado = df_v.orderBy(rand()).limit(1).collect()
    
    if not resultado:
        print(f"⚠️ Nenhum nó encontrado com os critérios: tipo={target_type}, grau={target_degree}")
        return None
        
    no_sorteado = resultado[0]
    print(f"🎲 Nó Sorteado -> ID: {no_sorteado['id']} | Tipo: {no_sorteado['node_type']} | Grau: {no_sorteado['degree']}")
    
    return no_sorteado


def visualizar_e_salvar_grafo_interativo(df_nodes, df_edges, nome_arquivo="ego_graph.html"):
    os.makedirs("assets", exist_ok=True)
    
    nome_arquivo_html = nome_arquivo.replace(".png", ".html")
    caminho_salvamento = os.path.join("assets", nome_arquivo_html)
    
    pdf_nodes = df_nodes.toPandas()
    pdf_edges = df_edges.toPandas()
    
    net = Network(height="900px", width="100%", bgcolor="#ffffff", font_color="#2c3e50", directed=True)
    
    color_map = {
        "pessoa_juridica": "#3498db",  
        "estabelecimento": "#e67e22",  
        "pessoa_fisica": "#2ecc71",    
        "telefone": "#9b59b6",         
        "email": "#f1c40f",            
        "cep": "#95a5a6",
        "desconhecido": "#34495e"
    }

    # 1. Adicionando Nós com Labels Ricos
    for _, row in pdf_nodes.iterrows():
        n_id = row['id']
        n_type = str(row.get('node_type', 'desconhecido'))
        if pd.isna(row.get('node_type')) or n_type.lower() == 'nan':
            n_type = 'desconhecido'
            
        nome = str(row['nome']) if 'nome' in row and pd.notna(row['nome']) and str(row['nome']).strip() != '' else ''
        cnpj = str(row['cnpj']) if 'cnpj' in row and pd.notna(row['cnpj']) and str(row['cnpj']).strip() != '' else ''
        grau = row.get('degree', 0)
        
        # NOVO: Recuperando o ID original (raw_id) vindo da STG
        raw_id = str(row.get('raw_id', ''))
        has_raw = pd.notna(row.get('raw_id')) and raw_id.strip() != '' and raw_id.lower() != 'nan'
        
        # --- CONSTRUÇÃO DO LABEL VISÍVEL (Como no NetworkX) ---
        label_parts = [n_type.upper()]
        
        if cnpj:
            label_parts.append(f"CNPJ: {cnpj}")
            
        if nome:
            pedacos = nome.split()
            # Pessoas e Empresas: Primeiro e último nome para economizar espaço
            if len(pedacos) > 1 and n_type in ['pessoa_fisica', 'pessoa_juridica']:
                label_parts.append(f"{pedacos[0]} {pedacos[-1]}")
            else:
                label_parts.append(nome)
        
        # Aviso para nós sem dicionário
        if n_type in ['telefone', 'email', 'cep']:
            if has_raw:
                # Remove os prefixos e sufixos em vez de cortar no primeiro '_'
                contato_limpo = str(raw_id)
                sufixo = f"_{n_type}"
                prefixo = f"tem_{n_type}_"
                
                if contato_limpo.endswith(sufixo):
                    contato_limpo = contato_limpo[:-len(sufixo)]
                if contato_limpo.startswith(prefixo):
                    contato_limpo = contato_limpo[len(prefixo):]
                    
                label_parts.append(contato_limpo)
            else:
                label_parts.append("(ID Hasheado)")
                
        label_visivel = "\n".join(label_parts)
        
        # --- CONSTRUÇÃO DO BALÃO DE HOVER ---
        hover_text = f"Tipo: {n_type.upper()}\n"
        if nome: hover_text += f"Razão/Nome: {nome}\n"
        if cnpj: hover_text += f"Documento Base: {cnpj}\n"
        if n_type in ['telefone', 'email', 'cep'] and has_raw:
            # Usa a mesma lógica de limpeza para a janela de hover
            contato_limpo_hover = str(raw_id)
            if contato_limpo_hover.endswith(f"_{n_type}"): 
                contato_limpo_hover = contato_limpo_hover[:-len(f"_{n_type}")]
            if contato_limpo_hover.startswith(f"tem_{n_type}_"): 
                contato_limpo_hover = contato_limpo_hover[len(f"tem_{n_type}_"):]
                
            hover_text += f"Contato: {contato_limpo_hover}\n"
        hover_text += f"Grau de Conexões: {int(grau) if pd.notna(grau) else 0}\n"
        hover_text += f"Hash ID Interno: {n_id}"
        
        # Dimensionamento baseado no grau
        size = 20 + (int(grau) if pd.notna(grau) else 0) * 0.8
        if size > 60: size = 60 # Trava de tamanho máximo
        
        net.add_node(
            n_id, 
            label=label_visivel, 
            title=hover_text, 
            color=color_map.get(n_type, '#34495e'),
            size=size,
            shape="dot",
            font={"size": 12, "multi": "html", "face": "arial"} # Habilita quebra de linha
        )
        
    # 2. Adicionando Arestas
    for _, row in pdf_edges.iterrows():
        tipo_aresta = row['edge_type']
        qualificacao = row.get('qualificacao')
        
        label_aresta = tipo_aresta
        if pd.notna(qualificacao) and str(qualificacao).strip() != '':
            label_aresta += f" (Q:{int(qualificacao)})"
            
        net.add_edge(row['src'], row['dst'], title=label_aresta, label=tipo_aresta, color="#bdc3c7")

    # 3. Física Ajustada para Leitura
    net.force_atlas_2based(gravity=-60, central_gravity=0.005, spring_length=150, spring_strength=0.05, damping=0.5, overlap=0)
    
    # Adiciona botões de controle para você brincar com a gravidade no próprio HTML
    net.show_buttons(filter_=['physics'])
    
    net.write_html(caminho_salvamento)
    
    print(f"🎯 Grafo Interativo salvo com sucesso em: {caminho_salvamento}")
    return caminho_salvamento

def visualizar_e_salvar_grafo_networkx(df_nodes, df_edges, nome_arquivo="ego_graph.png"):
    os.makedirs("assets", exist_ok=True)
    caminho_salvamento = os.path.join("assets", nome_arquivo)
    
    pdf_nodes = df_nodes.toPandas()
    pdf_edges = df_edges.toPandas()
    
    # Dicionário de backup recriado: caso a STG falhe em trazer o node_type, inferimos pela aresta
    inferred_types = {}
    for _, row in pdf_edges.iterrows():
        if row['edge_type'] == 'tem_telefone': inferred_types[row['dst']] = 'telefone'
        elif row['edge_type'] == 'tem_email': inferred_types[row['dst']] = 'email'
        elif row['edge_type'] == 'tem_cep': inferred_types[row['dst']] = 'cep'
        elif row['edge_type'] == 'tem_filial': inferred_types[row['dst']] = 'estabelecimento'

    G = nx.DiGraph()
    
    # 1. Construção dos Nós
    for _, row in pdf_nodes.iterrows():
        n_id = row['id']
        n_type = row.get('node_type')
        
        # O pd.isna() garante que tanto None quanto NaN do Pandas sejam pegos
        if pd.isna(n_type) or str(n_type).lower() == 'nan':
            n_type = inferred_types.get(n_id, 'desconhecido')
            
        G.add_node(
            n_id, 
            node_type=str(n_type),
            degree=row.get('degree', 0),
            nome=str(row['nome']) if 'nome' in row and pd.notna(row['nome']) else '',
            cnpj=str(row['cnpj']) if 'cnpj' in row and pd.notna(row['cnpj']) else ''
        )
        
    # 2. Construção das Arestas
    for _, row in pdf_edges.iterrows():
        G.add_edge(
            row['src'], 
            row['dst'], 
            edge_type=row['edge_type'],
            qualificacao=row.get('qualificacao')
        )
        
    # 3. Configuração Dinâmica Baseada no Tamanho da Rede
    qtd_nos = len(G.nodes)
    is_massive = qtd_nos > 500
    
    plt.figure(figsize=(24, 18) if is_massive else (18, 14))
    pos = nx.kamada_kawai_layout(G)
    
    color_map = {
        "pessoa_juridica": "#3498db",  
        "estabelecimento": "#e67e22",  
        "pessoa_fisica": "#2ecc71",    
        "telefone": "#9b59b6",         
        "email": "#f1c40f",            
        "cep": "#95a5a6",
        "desconhecido": "#34495e"
    }
    
    node_colors = [color_map.get(G.nodes[n].get('node_type'), '#34495e') for n in G.nodes()]
    
    # Se o grafo for enorme, encolhemos os nós e as arestas para não poluir
    tamanho_no = 150 if is_massive else 800
    tamanho_seta = 8 if is_massive else 20
    largura_aresta = 0.5 if is_massive else 1.5
    
    nx.draw_networkx_nodes(G, pos, node_color=node_colors, node_size=tamanho_no, alpha=0.9)
    nx.draw_networkx_edges(G, pos, arrowstyle="->", arrowsize=tamanho_seta, edge_color="#bdc3c7", width=largura_aresta)
    
    # 4. Formatação dos Rótulos dos Nós
    labels = {}
    for n, data in G.nodes(data=True):
        label_parts = [data.get('node_type', '').upper()]
        
        if data.get('cnpj'):
            label_parts.append(f"CNPJ: {data['cnpj']}")
        
        nome_completo = data.get('nome', '')
        if nome_completo:
            pedacos = nome_completo.split()
            if len(pedacos) > 1:
                label_parts.append(f"{pedacos[0]} {pedacos[-1]}")
            else:
                label_parts.append(nome_completo)
                
        grau = data.get('degree', 0)
        if pd.notna(grau) and grau > 0:
            label_parts.append(f"(Grau: {int(grau)})")
            
        labels[n] = "\n".join(label_parts)
        
    nx.draw_networkx_labels(G, pos, labels, font_size=4 if is_massive else 7, font_weight="bold")
    
    # 5. Formatação dos Rótulos das Arestas (Omitidos em grafos densos para legibilidade)
    if not is_massive:
        edge_labels = {}
        for u, v, data in G.edges(data=True):
            tipo_aresta = data.get('edge_type', '')
            qualificacao = data.get('qualificacao')
            if pd.notna(qualificacao):
                edge_labels[(u, v)] = f"{tipo_aresta}\n(Q:{int(qualificacao)})"
            else:
                edge_labels[(u, v)] = tipo_aresta
                
        nx.draw_networkx_edge_labels(G, pos, edge_labels=edge_labels, font_size=6, font_color="#7f8c8d")
        
    plt.title(f"Visualização Enriquecida - {nome_arquivo} | Nós Totais: {qtd_nos}", fontsize=18, pad=20)
    plt.axis('off')
    
    plt.savefig(caminho_salvamento, dpi=300, bbox_inches='tight')
    plt.close()
    
    print(f"🎯 Gráfico salvo com sucesso em: {caminho_salvamento}")
    return caminho_salvamento


def extrair_ego_graph_com_poda(g, root_id, max_depth: int, max_degree_threshold: int):
    """
    Gera um Ego-Graph bidirecional a partir de um nó raiz.
    Garante que super-nós apareçam no gráfico como folhas, mas não sejam expandidos.
    """
    root_id_primitivo = int(root_id)
    
    # Inicia a fronteira e o histórico de visitados com o nó raiz
    fronteira = g.vertices.filter(col("id") == lit(root_id_primitivo)).select("id")
    visitados = fronteira
    
    # Acumulador vazio para as arestas
    df_edges_acumulado = g.edges.limit(0)
    
    for depth in range(1, max_depth + 1):
        # 1. Busca bidirecional: Quem eu aponto (out) + Quem aponta para mim (in)
        # Usamos select("edges.*") para garantir que a coluna 'id' da fronteira não "vaze" para o resultado
        out_edges = g.edges.alias("edges").join(fronteira.alias("f"), col("src") == col("f.id"), "inner").select("edges.*")
        in_edges = g.edges.alias("edges").join(fronteira.alias("f"), col("dst") == col("f.id"), "inner").select("edges.*")
        
        proximas_arestas = out_edges.unionByName(in_edges).distinct()
        
        # Adiciona as novas arestas ao nosso grafo final
        df_edges_acumulado = df_edges_acumulado.unionByName(proximas_arestas, allowMissingColumns=True).distinct()
        df_edges_acumulado = df_edges_acumulado.localCheckpoint()
        
        if depth < max_depth:
            # 2. Descobre quem são os vizinhos encontrados nas pontas dessas arestas
            novos_src = proximas_arestas.select(col("src").alias("id"))
            novos_dst = proximas_arestas.select(col("dst").alias("id"))
            todos_vizinhos_encontrados = novos_src.union(novos_dst).distinct()
            
            # Remove os nós que já exploramos para não dar loop infinito
            vizinhos_ineditos = todos_vizinhos_encontrados.subtract(visitados)
            
            # 3. A REGRA DE PODA: Traz o grau dos vizinhos inéditos
            vizinhos_com_grau = vizinhos_ineditos.join(
                g.vertices.select("id", "degree"), 
                on="id", 
                how="inner"
            )
            
            # A nova fronteira só permite a expansão de nós que respeitam a trava
            fronteira = vizinhos_com_grau.filter(col("degree") <= max_degree_threshold).select("id")
            fronteira = fronteira.localCheckpoint()
            
            # Atualiza a lista de lugares por onde já passamos
            visitados = visitados.union(fronteira).distinct().localCheckpoint()
            
            # Retorna "até onde deu" se não houver mais caminhos válidos
            if fronteira.count() == 0:
                print(f"   ℹ️ Expansão interrompida no nível {depth}. Restaram apenas folhas, super-nós podados ou o fim da rede.")
                break

    # 4. Reconstrói os detalhes dos nós
    ids_nos_no_grafo = df_edges_acumulado.select(col("src").alias("id")) \
        .union(df_edges_acumulado.select(col("dst").alias("id"))) \
        .distinct()
        
    ids_nos_no_grafo = ids_nos_no_grafo.union(g.vertices.filter(col("id") == lit(root_id_primitivo)).select("id")).distinct()
    
    # RIGHT JOIN: Mantém os IDs que existem nas arestas mas que não estão na tabela de vértices STG (os nós fantasmas)
    df_nodes_base = g.vertices.join(ids_nos_no_grafo, on="id", how="right")
    
    # 5. ENRIQUECIMENTO ON-THE-FLY (Buscando Nomes e CNPJs da Silver SRC)
    spark = g.vertices.sparkSession
    import os
    DATA_PATH_ROOT = os.getenv("DATA_PATH", "./dados")
    SILVER_SRC_PATH = f"{DATA_PATH_ROOT}/silver/silver_src"
    
    try:
        # Pega a safra que está sendo processada no momento (com proteção caso o grafo seja vazio)
        row_safra = g.vertices.select("safra_dados").first()
        safra_ativa = row_safra[0] if row_safra else "2025-04-01"
        
        # Puxa os dicionários ricos filtrando APENAS a safra atual
        pj = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_juridica") \
            .filter(col("safra_dados") == safra_ativa) \
            .select(col("hash_id").alias("id"), col("origin_id").alias("cnpj"), col("razao_social").alias("nome"))
            
        pf = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/pessoa_fisica") \
            .filter(col("safra_dados") == safra_ativa) \
            .select(col("hash_id").alias("id"), lit("").alias("cnpj"), col("nome"))
            
        estab = spark.read.format("delta").load(f"{SILVER_SRC_PATH}/nodes/estabelecimento") \
            .filter(col("safra_dados") == safra_ativa) \
            .select(col("hash_id").alias("id"), col("origin_id").alias("cnpj"), col("nome_fantasia").alias("nome"))
            
        dicionario_nomes = pj.unionByName(pf).unionByName(estab)
        
        # Acopla os nomes e CNPJs ao subgrafo e cria a variável df_nodes_final
        df_nodes_final = df_nodes_base.join(dicionario_nomes, on="id", how="left")
        
    except Exception as e:
        print(f"⚠️ Aviso: Não foi possível enriquecer nomes/cnpjs da silver_src ({e})")
        # O salva-vidas: se der erro, devolve os nós originais sem enriquecimento
        df_nodes_final = df_nodes_base
        
    return df_nodes_final, df_edges_acumulado