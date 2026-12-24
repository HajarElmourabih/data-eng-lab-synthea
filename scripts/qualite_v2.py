"""Qualite v2 : unicite, doublons, dates incoherentes, valeurs negatives.

Complete qualite_lakehouse.py (qui mesure seulement les valeurs manquantes).
Meme source que lui : export_lakehouse/**/*.parquet, tables Silver du graphe.

Par defaut : ESSAI, rien n'est ecrit dans le graphe. Ajouter --appliquer pour ecrire.
Usage (depuis data-eng-lab, Neo4j demarre) :
    export NEO4J_PASSWORD='...'
    uv run --no-project --with neo4j --with duckdb python scripts/qualite_v2.py
    uv run --no-project --with neo4j --with duckdb python scripts/qualite_v2.py --appliquer

Proprietes ajoutees sur LHLakeColumn : distinct_count, duplicate_values, unique_all, negative_values
Proprietes ajoutees sur LHTable      : date_violations, quality_version
"""
import glob, os, re, sys
import duckdb

# colonnes numeriques ou une valeur negative n'a pas de sens (couts, couvertures, quantites)
NEG = re.compile(r"COST|COVERAGE|DISPENSES|EXPENSES|INCOME|QUANTITY|AMOUNT", re.I)
NUM = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "FLOAT", "DOUBLE", "DECIMAL"}
# couples (debut, fin) : la fin ne doit pas etre avant le debut
PAIRES_DATES = (("START", "STOP"), ("BIRTHDATE", "DEATHDATE"))


def est_num(t):
    return t.split("(")[0] in NUM


def est_date(t):
    return t == "DATE" or t.startswith("TIMESTAMP")


def mesurer(con, src):
    """Mesure une table. Retourne (nb_lignes, mesures_par_colonne, violations_dates, regles_ignorees)."""
    types = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
    rows = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    cols = {}
    for c, t in types.items():
        # une colonne a la fois : peu de memoire, important sur un disque presque plein
        nn, dist = con.execute(f'SELECT count("{c}"), count(DISTINCT "{c}") FROM {src}').fetchone()
        m = {"distinct_count": dist,
             "duplicate_values": nn - dist,
             "unique_all": bool(rows and dist == rows)}   # toutes les valeurs distinctes et aucune vide
        if est_num(t) and NEG.search(c):
            m["negative_values"] = con.execute(f'SELECT count(*) FROM {src} WHERE "{c}" < 0').fetchone()[0]
        cols[c] = m
    violations, ignorees = {}, []
    for a, b in PAIRES_DATES:
        if a in types and b in types:
            if est_date(types[a]) and est_date(types[b]):
                violations[f"{b}<{a}"] = con.execute(
                    f'SELECT count(*) FROM {src} WHERE "{b}" < "{a}"').fetchone()[0]
            else:
                ignorees.append(f"{a}/{b} (type {types[a]}/{types[b]})")
    return rows, cols, violations, ignorees


def main():
    from neo4j import GraphDatabase
    appliquer = "--appliquer" in sys.argv
    files = [f.replace("\\", "/") for f in glob.glob("export_lakehouse/**/*.parquet", recursive=True)]
    driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
    con = duckdb.connect()
    con.execute("SET memory_limit='4GB'")
    con.execute("SET temp_directory='duckdb_tmp'")
    con.execute("SET threads=2")
    con.execute("SET preserve_insertion_order=false")
    mesures, sautees = 0, []
    with driver.session() as s:
        tables = s.run("MATCH (t:LHTable {layer:'silver'}) RETURN t.name AS n, t.rows AS r ORDER BY n").data()
        for rec in tables:
            t, rows_graphe = rec["n"], rec["r"]
            schema, n = t.split(".", 1)
            fl = [f for f in files if f"/{schema}/{n}/" in f and "/data/" in f]
            if n in ("patients", "payers"):
                # ne garder que le Parquet courant (ZIP en texte), pas l'ancien (ZIP en entier)
                keep = []
                for f in fl:
                    typ = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{f}')").fetchall()}
                    if typ.get("ZIP") == "VARCHAR":
                        keep.append(f)
                fl = keep
            if not fl:
                sautees.append((t, "aucun fichier"))
                continue
            src = "read_parquet([" + ",".join("'" + f + "'" for f in fl) + "])"
            rows, cols, viol, ign = mesurer(con, src)
            # garde-fou : meme nombre de lignes que dans le graphe, sinon des vieux fichiers se melangent
            if rows_graphe is not None and rows != rows_graphe:
                sautees.append((t, f"{rows} lignes lues contre {rows_graphe} dans le graphe"))
                continue
            cles = [c for c, m in cols.items() if m["unique_all"]]
            dup = {c: m["duplicate_values"] for c, m in cols.items() if m["duplicate_values"] and c.lower() == "id"}
            neg = {c: m["negative_values"] for c, m in cols.items() if m.get("negative_values")}
            print(f"{t:34s} lignes={rows:>9} cles={cles or '-'}"
                  + (f" ID_EN_DOUBLE={dup}" if dup else "")
                  + (f" negatifs={neg}" if neg else "")
                  + (f" dates={ {k: v for k, v in viol.items() if v} }" if any(viol.values()) else ""))
            if ign:
                print(f"    regles de dates ignorees (colonnes texte) : {ign}")
            if appliquer:
                s.run("MATCH (t:LHTable {name:$t}) SET t.date_violations=$v, t.quality_version='v2'",
                      t=t, v=sum(viol.values()))
                s.run("UNWIND $items AS i MATCH (k:LHLakeColumn {id:$t + '.' + i.name}) SET k += i.props",
                      t=t, items=[{"name": c, "props": m} for c, m in cols.items()]).consume()
            mesures += 1
    driver.close()
    print("\n== CONTROLE")
    print("tables mesurees :", mesures)
    for t, raison in sautees:
        print("SAUTEE :", t, "->", raison)
    print("ECRIT dans le graphe" if appliquer else "ESSAI : rien n'a ete ecrit. Relancer avec --appliquer.")


if __name__ == "__main__":
    main()
