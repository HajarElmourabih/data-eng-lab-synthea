#!/bin/bash
# Enchaine les mesures de qualite. Usage : export NEO4J_PASSWORD='...' puis bash scripts/run_qualite.sh
set -u
cd "$(dirname "$0")/.."
if [ -z "${NEO4J_PASSWORD:-}" ]; then echo "NEO4J_PASSWORD non defini"; exit 1; fi
run() { uv run --no-project --with neo4j --with duckdb python "$@" 2>&1 | tail -15; }
echo "=== 1. Valeurs manquantes";                run scripts/qualite_lakehouse.py
echo "=== 2. Unicite, dates, negatifs";          run scripts/qualite_v2.py --appliquer
echo "=== 3. Chaines vides";                     run scripts/qualite_vides.py --appliquer
echo "=== 4. Valeurs de remplissage (N/A)";      run scripts/qualite_na.py --appliquer
echo "=== 5. Controle global";                   bash scripts/run_verif.sh
