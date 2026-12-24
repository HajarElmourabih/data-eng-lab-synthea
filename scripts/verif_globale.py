import json, os, re
from pathlib import Path
import boto3
from botocore.client import Config
from neo4j import GraphDatabase

ROOT = Path(".")
env = {}
for line in (ROOT / "infra/.env").read_text(encoding="utf-8").splitlines():
    m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
    if m:
        env[m.group(1)] = m.group(2).strip()
s3 = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
    aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"], aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
    config=Config(signature_version="s3v4"), region_name="us-east-1")
res = []
def check(nom, val, attendu):
    ok = val == attendu
    res.append(ok)
    print(("OK    " if ok else "ECART ") + f"{nom}: {val} (attendu {attendu})")

def count(bucket, prefix):
    n = 0
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        n += len(p.get("Contents", []))
    return n

print("== MINIO")
for cat, att in (("csv", 16), ("dna", 889), ("fhir", 60), ("dicom", 10)):
    check(f"landing/{cat}", count("landing", f"synthea/{cat}/"), att)
tables = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix="lake/warehouse/")
          for o in p.get("Contents", []) if o["Key"].endswith("/metadata/version-hint.text")]
check("tables Iceberg", len(tables), 30)

print("== CATALOGUE")
txt = Path("data/metadata/synthea_metadata.json").read_text(encoding="utf-8")
check("anciens chemins datasets/synthea", txt.count("datasets/synthea"), 0)
check("schemas_lakehouse.csv existe", Path("schemas_lakehouse.csv").exists(), True)

print("== NEO4J")
d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with d.session() as s:
    q = lambda c: s.run(c).single()[0]
    check("noeuds hors PipelineRun", q("MATCH (n) WHERE NOT n:PipelineRun RETURN count(n)"), 986)
    check("relations total", q("MATCH ()-[r]->() RETURN count(r)"), 1475)
    check("LHDataset", q("MATCH (n:LHDataset) RETURN count(n)"), 38)
    check("LHColumn", q("MATCH (n:LHColumn) RETURN count(n)"), 429)
    check("LHTable", q("MATCH (n:LHTable) RETURN count(n)"), 29)
    check("LHLakeColumn", q("MATCH (n:LHLakeColumn) RETURN count(n)"), 239)
    check("Concept", q("MATCH (n:Concept) RETURN count(n)"), 8)
    check("DISCOVERED_REFERENCE", q("MATCH ()-[r:DISCOVERED_REFERENCE]->() RETURN count(r)"), 45)
    check("REFERENCES (reference main)", q("MATCH ()-[r:REFERENCES]->() RETURN count(r)"), 22)
    check("REFERENCES_TABLE", q("MATCH ()-[r:REFERENCES_TABLE]->() RETURN count(r)"), 33)
    check("tables sans concept", q("MATCH (t:LHTable) WHERE NOT (t)-[:HAS_CONCEPT]->() RETURN count(t)"), 0)
    check("silver sans lien vers le brut", q("MATCH (t:LHTable {layer:'silver'}) WHERE NOT (t)-[:DERIVED_FROM]->() RETURN count(t)"), 0)
    check("datasets avec description LLM", q("MATCH (n:LHDataset) WHERE n.llm_description IS NOT NULL RETURN count(n)"), 38)
    check("patients: lignes", q("MATCH (t:LHTable {name:'synthea.patients'}) RETURN t.rows"), 3539)
    check("payers: lignes", q("MATCH (t:LHTable {name:'synthea.payers'}) RETURN t.rows"), 10)
d.close()
print(f"\n== BILAN : {sum(res)}/{len(res)} controles OK")
