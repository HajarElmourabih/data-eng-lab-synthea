import glob, os
import duckdb
from neo4j import GraphDatabase

UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
TARGETS = ["patients", "encounters", "organizations", "providers", "payers"]
SEUIL = 0.95
files = [f.replace("\\", "/") for f in glob.glob("export_lakehouse/**/*.parquet", recursive=True)]
con = duckdb.connect()
con.execute("PRAGMA memory_limit='1GB'")
con.execute("PRAGMA threads=2")
con.execute("PRAGMA memory_limit='1GB'")
con.execute("PRAGMA threads=2")


def table_files(n):
    fl = [f for f in files if f"/synthea/{n}/" in f and "/data/" in f]
    if n in ("patients", "payers"):
        keep = []
        for f in fl:
            typ = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{f}')").fetchall()}
            if typ.get("ZIP") == "VARCHAR":
                keep.append(f)
        fl = keep
    return fl


def src(fl):
    return "read_parquet([" + ",".join("'" + f + "'" for f in fl) + "])"


# ids des tables cibles
for t in TARGETS:
    s = src(table_files(t))
    idcol = next(c[0] for c in con.execute(f"DESCRIBE SELECT * FROM {s}").fetchall() if c[0].lower() == "id")
    con.execute(f'CREATE TABLE ids_{t} AS SELECT DISTINCT lower(CAST("{idcol}" AS VARCHAR)) AS id FROM {s}')
    print(f"ids {t}: {con.execute(f'SELECT count(*) FROM ids_{t}').fetchone()[0]}")

driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with driver.session() as s_:
    tables = [r["n"].split(".", 1)[1] for r in s_.run("MATCH (t:LHTable {layer:'silver'}) RETURN t.name AS n ORDER BY n")]
    propages = {(r["a"], r["b"]) for r in s_.run(
        "MATCH (a:LHTable)-[:REFERENCES_TABLE]->(b:LHTable) RETURN a.name AS a, b.name AS b")}

found = {}
for n in tables:
    fl = table_files(n)
    if not fl:
        print(f"{n}: pas de fichier (ignoree)")
        continue
    s = src(fl)
    cols = [(c[0], c[1]) for c in con.execute(f"DESCRIBE SELECT * FROM {s}").fetchall() if c[1] == "VARCHAR"]
    for col, _ in cols:
        q = f'"{col}"'
        has = con.execute(
            f"SELECT count(*) FROM (SELECT {q} AS v FROM {s} WHERE {q} IS NOT NULL LIMIT 500) "
            f"WHERE regexp_extract(v, '{UUID}', 0) <> ''").fetchone()[0]
        if not has:
            continue
        base = (f"SELECT DISTINCT lower(regexp_extract({q}, '{UUID}', 0)) AS v FROM {s}")
        for t in TARGETS:
            if t == n:
                continue
            tested, matched = con.execute(
                f"SELECT count(*), count(*) FILTER (WHERE v IN (SELECT id FROM ids_{t})) "
                f"FROM ({base}) WHERE v <> ''").fetchone()
            if tested and matched / tested >= SEUIL:
                found.setdefault((f"synthea.{n}", f"synthea.{t}"), []).append((col, matched, tested))
                print(f"{n}.{col} -> {t}: {matched}/{tested}")

redecouverts = set(found)
print("\n== COMPARAISON")
print("liens redecouverts sur Silver :", len(redecouverts))
print("liens propages depuis le brut :", len(propages))
print("identiques :", len(redecouverts & propages))
print("propages seulement (non redecouverts) :", sorted(propages - redecouverts) or "aucun")
print("redecouverts seulement (nouveaux) :", sorted(redecouverts - propages) or "aucun")
driver.close()
