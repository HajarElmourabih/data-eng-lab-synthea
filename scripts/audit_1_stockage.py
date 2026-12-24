import json, re
from collections import defaultdict
from pathlib import Path
import boto3
from botocore.client import Config

ATTENDU_LANDING = {"csv": 16, "dna": 889, "fhir": 60, "dicom": 10}
ATTENDU_LIGNES = {"allergies": 707, "careplans": 14115, "conditions": 35874, "devices": 552, "encounters": 285339,
                  "imaging_studies": 6262, "immunizations": 35500, "medications": 371210, "observations": 1480409,
                  "organizations": 2535, "patients": 3539, "payer_transitions": 16328, "payers": 10,
                  "procedures": 134385, "providers": 13920, "supplies": 0, "dna_variants": 286258,
                  "fhir_resources": 92094, "dicom_metadata": 10}
SUSPECT = re.compile(r"(ZIP|PHONE|SSN|DRIVERS|PASSPORT|POSTAL)", re.I)
NUMERIC = {"int", "long", "float", "double"}


def analyse_table(meta, nb_parquet):
    sid = meta.get("current-snapshot-id")
    snaps = meta.get("snapshots", [])
    cur = next((s for s in snaps if s["snapshot-id"] == sid), None)
    summ = cur["summary"] if cur else {}
    schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
    cols = [(f["name"], f["type"] if isinstance(f["type"], str) else "struct") for f in schema["fields"]]
    return {"records": int(summ.get("total-records", 0)), "data_files": int(summ.get("total-data-files", 0)),
            "parquet": nb_parquet, "snapshots": len(snaps), "cols": cols,
            "risque": [(n, t) for n, t in cols if SUSPECT.search(n) and t in NUMERIC]}


def main():
    ROOT = Path(__file__).resolve().parent.parent
    env = {}
    for line in (ROOT / "infra/.env").read_text(encoding="utf-8").splitlines():
        m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
        if m:
            env[m.group(1)] = m.group(2).strip()
    s3 = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
        aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"], aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
        config=Config(signature_version="s3v4"), region_name="us-east-1")

    print("== BRONZE (bucket landing)")
    comptes = defaultdict(int)
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix="synthea/"):
        for o in p.get("Contents", []):
            parts = o["Key"].split("/")
            if len(parts) > 2:
                comptes[parts[1]] += 1
    for fmt, att in ATTENDU_LANDING.items():
        etat = "OK" if comptes.get(fmt) == att else f"ECART (attendu {att})"
        print(f"  {fmt:8s} {comptes.get(fmt, 0):>5} fichiers  {etat}")
    inconnus = set(comptes) - set(ATTENDU_LANDING)
    if inconnus:
        print("  dossiers inattendus :", sorted(inconnus))

    print("\n== TABLES ICEBERG (bucket lakehouse)")
    prefix = "lake/warehouse/"
    versions, parquet = {}, defaultdict(int)
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=prefix):
        for o in p.get("Contents", []):
            k = o["Key"]
            if k.endswith("/metadata/version-hint.text"):
                versions[k[: -len("/metadata/version-hint.text")]] = k
            elif "/data/" in k and k.endswith(".parquet"):
                parquet[k.split("/data/")[0]] += 1
    problemes = []
    print(f"  {'table':34s} {'lignes':>10s} {'fichiers':>8s} {'parquet':>7s} {'snap':>4s}  verdict")
    for base in sorted(versions):
        v = s3.get_object(Bucket="lakehouse", Key=versions[base])["Body"].read().decode().strip()
        meta = json.loads(s3.get_object(Bucket="lakehouse", Key=f"{base}/metadata/v{v}.metadata.json")["Body"].read())
        a = analyse_table(meta, parquet.get(base, 0))
        nom = base[len(prefix):].replace("/", ".")
        court = nom.split(".")[-1]
        notes = []
        if a["parquet"] > a["data_files"]:
            notes.append(f"{a['parquet'] - a['data_files']} parquet orphelin(s)")
        if nom.startswith("synthea.") and court in ATTENDU_LIGNES and a["records"] != ATTENDU_LIGNES[court]:
            notes.append(f"lignes attendues {ATTENDU_LIGNES[court]}")
        if a["risque"]:
            notes.append("type a risque : " + ", ".join(f"{n}={t}" for n, t in a["risque"]))
        if a["records"] == 0:
            notes.append("table vide")
        print(f"  {nom:34s} {a['records']:>10,} {a['data_files']:>8} {a['parquet']:>7} {a['snapshots']:>4}  "
              f"{'OK' if not notes else '; '.join(notes)}")
        if notes:
            problemes.append((nom, notes))
    print(f"\n{len(versions)} tables, {len(problemes)} avec remarque(s).")


if __name__ == "__main__":
    main()
