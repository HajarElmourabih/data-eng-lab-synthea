#!/bin/bash
# Enchaine les etapes LLM. Usage : export NEO4J_PASSWORD='...' puis bash scripts/run_llm.sh
set -u
cd "$(dirname "$0")/.."
if [ -z "${NEO4J_PASSWORD:-}" ]; then echo "NEO4J_PASSWORD non defini"; exit 1; fi
if ! curl -s http://localhost:11434/api/tags > /dev/null; then echo "Ollama ne repond pas : ouvre Ollama"; exit 1; fi
export OPENBLAS_NUM_THREADS=1 PYTHONIOENCODING=utf-8
step() { echo; echo "=== $1"; }
step "0. Sauvegarde du graphe avant LLM"
uv run --no-project --with neo4j python scripts/export_graph_full.py
cp data/graph_full.json data/graph_full_avant_llm.json
step "1. Concepts par LLM (29 tables)"
uv run --no-project --with neo4j python scripts/concepts_llm.py | sed -n '/== COMPARAISON/,$p'
step "2. Concept patients (essai cible)"
uv run --no-project --with neo4j python scripts/concepts_llm_patients.py
step "3. Colonnes sensibles par niveaux (239 colonnes)"
uv run --no-project --with neo4j python scripts/colonnes_llm_v2.py | sed -n '/== COMPARAISON/,$p'
step "4. Mesures apres execution"
uv run --no-project --with neo4j python - << 'PY'
import os
from neo4j import GraphDatabase
d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with d.session() as s:
    r = s.run("MATCH (t:LHTable)-[:HAS_CONCEPT]->(c1), (t)-[:HAS_CONCEPT_LLM]->(c2) "
              "RETURN count(t) AS n, sum(CASE WHEN c1=c2 THEN 1 ELSE 0 END) AS a").single()
    print(f"concepts : accord {r['a']}/{r['n']} (avant : 22/29)")
    for ref in ("niveau", "niveau_revu"):
        r = s.run(f"MATCH (k:LHLakeColumn) WHERE k.llm_niveau IN ['direct','quasi'] "
                  f"RETURN count(*) AS m, sum(CASE WHEN k.{ref} IN ['direct','quasi'] THEN 1 ELSE 0 END) AS j").single()
        print(f"colonnes {ref} : {r['j']} justes sur {r['m']} marquages (avant : 28/63 et 37/63)")
    print("invalides :", s.run("MATCH (k:LHLakeColumn) WHERE k.llm_niveau IS NULL RETURN count(k) AS n").single()["n"], "(avant : 5)")
d.close()
PY
step "5. Export du graphe apres LLM"
uv run --no-project --with neo4j python scripts/export_graph_full.py
