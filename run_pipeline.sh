#!/bin/bash

# Aborta o script imediatamente se qualquer comando falhar
set -e

echo "================================================================"
echo "🚀 INICIANDO REPROCESSAMENTO DO PIPELINE DE GRAFOS (FULL LOAD)"
echo "⏱️  Início: $(date +'%Y-%m-%d %H:%M:%S')"
echo "================================================================"

echo -e "\n[1/3] 🥉 Processando a camada BRONZE..."
# Substitua pelo nome exato do seu script da Bronze
poetry run python src/transformation/bronze/generate_bronze_tables.py

echo -e "\n[2/3] 🥈 Processando a camada SILVER SRC (Resolução de Entidades)..."
# Substitua pelo nome exato do seu script da Silver SRC
poetry run python src/transformation/silver_src/run_all_months.py 

echo -e "\n[3/3] 🕸️  Processando a camada SILVER STG (Topologia do Grafo)..."
poetry run python src/transformation/silver_stg/run_all_months.py 

echo -e "\n[4/3] 🥇 Processando a camada GOLD..."
poetry run python src/transformation/gold/dataset_v0.py

echo -e "\n================================================================"
echo "✅ PIPELINE CONCLUÍDO COM SUCESSO!"
echo "⏱️  Fim: $(date +'%Y-%m-%d %H:%M:%S')"
echo "================================================================"