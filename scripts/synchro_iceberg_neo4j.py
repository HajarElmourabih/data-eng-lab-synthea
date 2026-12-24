"""Detecte les metadonnees obsoletes : compare les tables Iceberg (MinIO) avec le graphe Neo4j.

Pour chaque table Iceberg (synthea, gold, demo...), lit la version courante dans le registre
(version-hint.text -> vN.metadata.json) : colonnes, types, nombre de lignes, snapshot courant.
Puis compare avec LHTable / LHLakeColumn du graphe et avec le snapshot memorise lors de la
derniere synchronisation.

Statuts : ok | obsolete (avec les raisons) | absente_du_graphe | absente_iceberg
Par defaut : ESSAI, le graphe n'est pas modifie. Avec --appliquer : ecrit sur chaque LHTable
  iceberg_version, iceberg_snapshot_id, sync_status, sync_reason, sync_checked_at.

Usage (depuis data-eng-lab, Neo4j et MinIO demarres) :
    export NEO4J_PASSWORD='...'
    uv run --no-project --with neo4j --with boto3 python scripts/synchro_iceberg_neo4j.py
    uv run --no-project --with neo4j --with boto3 python scripts/synchro_iceberg_neo4j.py --appliquer
"""
import json
import re
import sys
from pathlib import Path

BUCKET = "lakehouse"
WH = "lake/warehouse/"
IGNOREES = {"demo.versions"}   # table de demonstration du versionnement, volontairement hors graphe


def connecter_s3():
    import boto3
    from botocore.client import Config
    root = Path(__file__).resolve().parent.parent
    env = {}
    for line in (root / "infra/.env").read_text(encoding="utf-8").splitlines():
        m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
        if m:
            env[m.group(1)] = m.group(2).strip()
    return boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT', '63020')}",
                        aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"],
                        aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
                        config=Config(signature_version="s3v4"), region_name="us-east-1")


def sous_dossiers(s3, prefix):
    """Noms des sous-dossiers directs d'un prefixe."""
    noms = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, Delimiter="/"):
        for p in page.get("CommonPrefixes", []):
            noms.append(p["Prefix"][len(prefix):].strip("/"))
    return noms


def lire_table(s3, schema, table):
    """Lit le registre Iceberg d'une table. Retourne None si la table n'a pas de registre."""
    base = f"{WH}{schema}/{table}/metadata/"
    try:
        hint = s3.get_object(Bucket=BUCKET, Key=base + "version-hint.text")["Body"].read().decode().strip()
    except Exception:
        return None
    version = int(hint)
    meta = json.load(s3.get_object(Bucket=BUCKET, Key=f"{base}v{version}.metadata.json")["Body"])
    # schema courant : format v2 (schemas + current-schema-id) ou v1 (schema)
    champs = None
    if "schemas" in meta:
        courant = meta.get("current-schema-id")
        for sch in meta["schemas"]:
            if sch.get("schema-id") == courant:
                champs = sch["fields"]
    if champs is None:
        champs = meta.get("schema", {}).get("fields", [])
    colonnes = {c["name"]: (c["type"] if isinstance(c["type"], str) else "complexe") for c in champs}
    snap_id, lignes = meta.get("current-snapshot-id"), None
    for snap in meta.get("snapshots", []):
        if snap["snapshot-id"] == snap_id:
            lignes = int(snap.get("summary", {}).get("total-records", 0))
    return {"version": version, "snapshot": None if snap_id in (None, -1) else str(snap_id),
            "colonnes": colonnes, "lignes": lignes}


def comparer(ice, graphe):
    """ice : dict lu dans Iceberg ; graphe : {'colonnes': {nom: type}, 'lignes': n|None, 'snapshot': str|None}.
    Retourne (statut, [raisons])."""
    raisons = []
    manque_graphe = sorted(set(ice["colonnes"]) - set(graphe["colonnes"]))
    manque_iceberg = sorted(set(graphe["colonnes"]) - set(ice["colonnes"]))
    if manque_graphe:
        raisons.append(f"colonnes absentes du graphe : {manque_graphe}")
    if manque_iceberg:
        raisons.append(f"colonnes du graphe absentes d'Iceberg : {manque_iceberg}")
    for nom in sorted(set(ice["colonnes"]) & set(graphe["colonnes"])):
        t_g = graphe["colonnes"][nom]
        if t_g and str(t_g).lower() != str(ice["colonnes"][nom]).lower():
            raisons.append(f"type different pour {nom} : graphe={t_g} iceberg={ice['colonnes'][nom]}")
    if graphe["lignes"] is not None and ice["lignes"] is not None and graphe["lignes"] != ice["lignes"]:
        raisons.append(f"lignes : graphe={graphe['lignes']} iceberg={ice['lignes']}")
    if graphe["snapshot"] is not None and ice["snapshot"] is not None and graphe["snapshot"] != ice["snapshot"]:
        raisons.append("nouvelle version Iceberg depuis la derniere synchronisation")
    return ("obsolete" if raisons else "ok"), raisons


def lire_graphe(session):
    tables = {r["n"]: {"colonnes": {}, "lignes": r["r"], "snapshot": r["s"]}
              for r in session.run("MATCH (t:LHTable) RETURN t.name AS n, t.rows AS r, "
                                   "t.iceberg_snapshot_id AS s").data()}
    for r in session.run("MATCH (k:LHLakeColumn) RETURN k.id AS id, k.name AS nom, k.type AS type").data():
        suffixe = "." + r["nom"]
        if r["id"].endswith(suffixe) and r["id"][: -len(suffixe)] in tables:
            tables[r["id"][: -len(suffixe)]]["colonnes"][r["nom"]] = r["type"]
    return tables


def main():
    import os
    from neo4j import GraphDatabase
    appliquer = "--appliquer" in sys.argv
    s3 = connecter_s3()
    ice = {}
    for schema in sous_dossiers(s3, WH):
        for table in sous_dossiers(s3, f"{WH}{schema}/"):
            lu = lire_table(s3, schema, table)
            if lu:
                ice[f"{schema}.{table}"] = lu
    driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
    compte = {"ok": 0, "obsolete": 0, "absente_du_graphe": 0, "absente_iceberg": 0}
    with driver.session() as s:
        graphe = lire_graphe(s)
        for nom in sorted(set(ice) | set(graphe)):
            if nom in IGNOREES and nom not in graphe:
                print(f"{nom:36s} IGNOREE (table de demonstration)")
                continue
            if nom not in graphe:
                statut, raisons = "absente_du_graphe", ["table Iceberg sans noeud LHTable"]
            elif nom not in ice:
                statut, raisons = "absente_iceberg", ["noeud LHTable sans table Iceberg"]
            else:
                statut, raisons = comparer(ice[nom], graphe[nom])
            compte[statut] += 1
            marque = "OBSOLETE" if statut != "ok" else "OK"
            print(f"{nom:36s} {marque}" + (f" ({statut}) : {' | '.join(raisons)}" if raisons else ""))
            if appliquer and nom in graphe and nom in ice:
                s.run("MATCH (t:LHTable {name:$n}) SET t.iceberg_version=$v, t.iceberg_snapshot_id=$sn, "
                      "t.sync_status=$st, t.sync_reason=$rs, t.sync_checked_at=datetime()",
                      n=nom, v=ice[nom]["version"], sn=ice[nom]["snapshot"], st=statut, rs=" | ".join(raisons)).consume()
    driver.close()
    print("\n== BILAN :", ", ".join(f"{k}={v}" for k, v in compte.items()))
    print("ECRIT dans le graphe" if appliquer else "ESSAI : rien n'a ete ecrit. Relancer avec --appliquer.")


if __name__ == "__main__":
    main()
