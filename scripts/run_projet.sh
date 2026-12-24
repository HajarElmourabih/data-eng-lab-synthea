#!/bin/bash
# Usage : export NEO4J_PASSWORD='...' ; bash scripts/run_projet.sh [verif|graphe|llm|spark|tout]
set -u
cd "$(dirname "$0")/.."
ETAPE="${1:-tout}"
export OPENBLAS_NUM_THREADS=1 PYTHONIOENCODING=utf-8
[ -z "${NEO4J_PASSWORD:-}" ] && { echo "NEO4J_PASSWORD non defini"; exit 1; }
step() { echo; echo "=== $1"; }
fail() { echo "ECHEC : $1"; exit 1; }
run() { "$@" || fail "$*"; }
N4="uv run --no-project --with neo4j python -u"
N4D="uv run --no-project --with neo4j --with duckdb python -u"
B3="uv run --no-project --with boto3 python -u"

services() {
  step "Services"
  netstat -ano | grep -q ":7687.*LISTENING" || fail "Neo4j n'ecoute pas sur 7687 (demarrer l'instance)"
  curl -s "http://localhost:$(grep '^MINIO_PORT=' infra/.env | cut -d= -f2 | tr -d '\r' | grep . || echo 63020)/minio/health/live" >/dev/null 2>&1 \
    || echo "  avertissement : sante MinIO non confirmee (les scripts diront si MinIO manque)"
  echo "  Neo4j : ok"
}
llm_services() {
  curl -s http://localhost:11434/api/tags | grep -q llama3.2 || fail "Ollama ne repond pas ou llama3.2 absent (ollama serve dans un autre terminal)"
  echo "  Ollama : ok"
}

do_verif() { step "Verification et export"; run bash scripts/run_verif.sh; }

do_graphe() {
  step "Lignage Silver/Gold"; run $N4 scripts/ajouter_lakehouse_graphe.py
  step "Concepts (regle)"; run $N4 scripts/concepts_lakehouse.py
  step "Qualite : valeurs manquantes"; run $N4D scripts/qualite_lakehouse.py
  step "Correctif patients/payers"; run $N4D scripts/qualite_fix_zip.py
  step "Correctif patients/payers"; run $N4D scripts/qualite_fix_zip.py
  step "Qualite v2 (unicite, doublons, dates, negatifs)"; run $N4D scripts/qualite_v2.py --appliquer
  step "Liens verifies sur Silver"; run $N4D scripts/verifier_liens_silver.py
}

do_llm() {
  llm_services
  step "Concepts par LLM";        run $N4 scripts/concepts_llm.py
  step "Colonnes sensibles (4 niveaux)"; run $N4 scripts/colonnes_llm_v2.py
  step "Relations proposees + choix force"; run $N4D scripts/llm_valeur_ajoutee.py relations
  step "Qualite proposee par le LLM"; run $N4D scripts/llm_valeur_ajoutee.py qualite
  step "Qualite filtree par les donnees"; run $N4D scripts/qualite_llm_verifiee.py
}

do_spark() {
  step "Spark (Silver, Gold, corrections)"
  KEY=$(grep '^MINIO_ICEBERG_ACCESS_KEY=' infra/.env | cut -d= -f2 | tr -d '\r')
  SECRET=$(grep '^MINIO_ICEBERG_SECRET_KEY=' infra/.env | cut -d= -f2 | tr -d '\r')
  PORT=$(grep '^MINIO_PORT=' infra/.env | cut -d= -f2 | tr -d '\r'); PORT=${PORT:-63020}
  for S in spark_lakehouse_s3.py corrections_lakehouse.py; do
    MSYS_NO_PATHCONV=1 docker run --rm --user root \
      -e MINIO_ENDPOINT=http://host.docker.internal:$PORT -e MINIO_KEY=$KEY -e MINIO_SECRET=$SECRET -e FIX_ZIP=1 \
      -v "$(pwd -W):/work" -v spark-ivy:/tmp/ivy apache/spark:3.5.3-scala2.12-java17-python3-ubuntu \
      /opt/spark/bin/spark-submit --driver-memory 2g --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
      /work/scripts/$S > "spark_$S.log" 2>&1 || fail "spark $S (voir spark_$S.log)"
    echo "  $S : ok"
  done
  step "Export du lakehouse"; run $B3 scripts/lakehouse_io.py export
}

case "$ETAPE" in
  verif)  services; do_verif ;;
  graphe) services; do_graphe ;;
  llm)    services; do_llm ;;
  spark)  do_spark ;;
  tout)   services; do_graphe; do_llm; do_verif ;;
  *) echo "Usage : $0 [verif|graphe|llm|spark|tout]"; exit 1 ;;
esac
echo; echo "=== TERMINE : $ETAPE"
