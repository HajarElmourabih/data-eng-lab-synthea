import glob, os
import duckdb
from neo4j import GraphDatabase

UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
NUM = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "FLOAT", "DOUBLE"}
SEUIL_REGLE = 0.20   # regle rejetee si plus de 20 % des valeurs la violent
SEUIL_TYPE = 0.90    # anomalie confirmee si au moins 90 % des valeurs convertibles
files = [f.replace("\\", "/") for f in glob.glob("export_lakehouse/**/*.parquet", recursive=True)]
con = duckdb.connect()
con.execute("PRAGMA memory_limit='1GB'")


def src(n):
    fl = [f for f in files if f"/synthea/{n}/" in f and "/data/" in f]
    if n in ("patients", "payers"):
        fl = [f for f in fl if dict((r[0], r[1]) for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{f}')").fetchall()).get("ZIP") == "VARCHAR"]
    return ("read_parquet([" + ",".join("'" + f + "'" for f in fl) + "])") if fl else None


d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
stat = {"anom_proposees": 0, "anom_confirmees": 0, "regles_proposees": 0, "regles_gardees": 0, "regles_violees": 0}
with d.session() as s:
    rows = s.run("MATCH (k:LHLakeColumn) WHERE k.llm_sens IS NOT NULL "
                 "RETURN k.id AS id, k.name AS col, k.llm_sens AS sens, k.llm_regle AS regle").data()
    for r in rows:
        _, n, _c = r["id"].split(".", 2)[0], r["id"].split(".")[1], r["col"]
        col, sens, regle = r["col"], r["sens"], r["regle"]
        sr = src(n)
        if not sr:
            continue
        q = f'"{col}"'
        typ = dict((x[0], x[1]) for x in con.execute(f"DESCRIBE SELECT * FROM {sr}").fetchall()).get(col)
        nn = con.execute(f"SELECT count({q}) FROM {sr}").fetchone()[0]
        anom, regle_ok, viol = None, None, None
        if nn > 0 and typ == "VARCHAR":
            if sens == "date":
                stat["anom_proposees"] += 1
                ok = con.execute(f"SELECT count(*) FROM {sr} WHERE TRY_CAST({q} AS TIMESTAMP) IS NOT NULL").fetchone()[0]
                if ok / nn >= SEUIL_TYPE:
                    anom = "date_en_texte"
            elif sens in ("montant", "nombre"):
                stat["anom_proposees"] += 1
                ok = con.execute(f"SELECT count(*) FROM {sr} WHERE TRY_CAST({q} AS DOUBLE) IS NOT NULL").fetchone()[0]
                if ok / nn >= SEUIL_TYPE:
                    anom = "nombre_en_texte"
            stat["anom_confirmees"] += anom is not None
        if nn > 0 and regle and regle != "aucune":
            stat["regles_proposees"] += 1
            cond = None
            if regle == "uuid" and typ == "VARCHAR":
                cond = f"NOT regexp_matches({q}, '{UUID}')"
            elif regle == "date" and typ == "VARCHAR":
                cond = f"TRY_CAST({q} AS TIMESTAMP) IS NULL"
            elif regle == "non_negatif" and typ in NUM:
                cond = f"{q} < 0"
            elif regle == "code_postal" and typ == "VARCHAR":
                cond = f"NOT regexp_full_match({q}, '\\d{{5}}(-\\d{{4}})?')"
            if cond:
                v = con.execute(f"SELECT count(*) FROM {sr} WHERE {q} IS NOT NULL AND {cond}").fetchone()[0]
                if v / nn > SEUIL_REGLE:
                    regle_ok, viol = "rejetee", None   # la regle ne convient pas a la colonne
                else:
                    regle_ok, viol = "gardee", v
                    stat["regles_gardees"] += 1
                    stat["regles_violees"] += v > 0
            else:
                regle_ok = "non_testable"
        s.run("MATCH (k:LHLakeColumn {id:$id}) SET k.llm_anomalie=$a, k.regle_statut=$st, "
              "k.regle_violations=$v, k.regle_testee=($st = 'gardee')",
              id=r["id"], a=anom, st=regle_ok, v=viol)
    print("== BILAN (le LLM propose, les donnees tranchent)")
    print(f"anomalies de type : proposees {stat['anom_proposees']} | confirmees par les donnees {stat['anom_confirmees']}")
    print(f"regles : proposees {stat['regles_proposees']} | gardees {stat['regles_gardees']} | avec violations reelles {stat['regles_violees']}")
d.close()
