#!/bin/bash
# Enchaine les controles et l'export. Usage : export NEO4J_PASSWORD='...' puis bash scripts/run_verif.sh
set -u
cd "$(dirname "$0")/.."
if [ -z "${NEO4J_PASSWORD:-}" ]; then echo "NEO4J_PASSWORD non defini"; exit 1; fi
step() { echo; echo "=== $1"; }
step "1. Comptages Bronze/Silver"
uv run --no-project --with boto3 python scripts/verify_counts.py | tail -3
step "2. Inventaire des tables et types"
uv run --no-project --with boto3 python scripts/verify_lakehouse.py | tail -2
uv run --no-project --with boto3 python scripts/verifier_types.py | tail -2
step "3. Controle global (MinIO, catalogue, Neo4j)"
uv run --no-project --with boto3 --with neo4j python scripts/verif_globale.py 2>&1 | grep -E "ECART|BILAN"
step "4. Liens verifies sur Silver"
uv run --no-project --with neo4j --with duckdb python scripts/verifier_liens_silver.py 2>&1 | sed -n '/== COMPARAISON/,$p'
step "5. Export du graphe"
uv run --no-project --with neo4j python scripts/export_graph_full.py
echo; echo "Etapes manuelles (lourdes) : Spark (spark_lakehouse_s3.py, corrections_lakehouse.py), LLM (concepts_llm.py, colonnes_llm_v2.py)"
