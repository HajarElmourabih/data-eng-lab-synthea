#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
KEY=$(grep '^MINIO_ICEBERG_ACCESS_KEY=' infra/.env | cut -d= -f2 | tr -d '\r')
SECRET=$(grep '^MINIO_ICEBERG_SECRET_KEY=' infra/.env | cut -d= -f2 | tr -d '\r')
PORT=$(grep '^MINIO_PORT=' infra/.env | cut -d= -f2 | tr -d '\r'); PORT=${PORT:-63020}
HERE=$(pwd -W)

echo "== 1. Metadonnees DICOM"
uv run --no-project --with boto3 --with pydicom python scripts/stage_dicom.py

echo "== 2. Spark : CSV, DNA, FHIR, DICOM -> Iceberg dans MinIO + Gold"
MSYS_NO_PATHCONV=1 docker run --rm --user root \
  -e MINIO_ENDPOINT=http://host.docker.internal:$PORT -e MINIO_KEY=$KEY -e MINIO_SECRET=$SECRET \
  -v "$HERE:/work" apache/spark:3.5.3-scala2.12-java17-python3-ubuntu \
  /opt/spark/bin/spark-submit --driver-memory 2g --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /work/scripts/spark_lakehouse_s3.py > spark_run.log 2>&1
grep -E "TERMINE|lignes" spark_run.log | tail -30

echo "== 3. Controle Bronze = Silver"
uv run --no-project --with boto3 python scripts/verify_counts.py

echo "== 4. Catalogue des metadonnees"
FHIR_SAMPLE=0 uv run --no-project --with boto3 --with pydicom python scripts/catalog_minio.py

echo "== 5. Graphe Neo4j (A COMPLETER : tes scripts de graphe)"
uv run --no-project --with boto3 --with pydicom python scripts/graphe_final.py > resultats.txt
uv run --no-project --with boto3 --with neo4j python scripts/pipeline_graphe.py
uv run --no-project --with neo4j python scripts/charger_doublons.py

echo "== 6. Annotation LLM (Neo4j et Ollama doivent tourner, NEO4J_PASSWORD defini)"
OPENBLAS_NUM_THREADS=1 PYTHONIOENCODING=utf-8 uv run --no-project --with neo4j python scripts/annoter_llm.py
echo "PIPELINE TERMINE"
