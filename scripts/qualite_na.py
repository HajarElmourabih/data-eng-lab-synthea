"""Mesure les valeurs de remplissage (N/A, null, none, unknown, nan, -, ?) dans les colonnes texte des tables Silver.

Complete qualite_vides.py (chaines vides) : ces valeurs ressemblent a une donnee mais n'en sont pas.
Attention : "na" ou "none" peuvent etre de vraies valeurs. Regarder les colonnes signalees avant de conclure.
Par defaut : ESSAI, rien n'est ecrit. Avec --appliquer : ecrit la propriete placeholder_values sur LHLakeColumn.

Usage (depuis data-eng-lab, Neo4j demarre) :
    export NEO4J_PASSWORD='...'
    uv run --no-project --with neo4j --with duckdb python scripts/qualite_na.py
    uv run --no-project --with neo4j --with duckdb python scripts/qualite_na.py --appliquer
"""
import glob, os, sys
import duckdb


VALEURS = ("n/a", "na", "null", "none", "unknown", "nan", "-", "?")


def mesurer_vides(con, src):
    """Retourne (nb_lignes, {colonne_texte: nb de valeurs de remplissage})."""
    cols = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall() if c[1] == "VARCHAR"]
    if not cols:
        return con.execute(f"SELECT count(*) FROM {src}").fetchone()[0], {}
    liste = ", ".join("'" + v + "'" for v in VALEURS)
    sel = ", ".join(f'count(*) FILTER (WHERE lower(trim("{c}")) IN ({liste}))' for c in cols)
    row = con.execute(f"SELECT count(*), {sel} FROM {src}").fetchone()
    return row[0], dict(zip(cols, row[1:]))


def fichiers_courants(con, files, n):
    fl = [f for f in files if f"/synthea/{n}/" in f and "/data/" in f]
    if n in ("patients", "payers"):  # ne garder que le Parquet dont ZIP est en texte
        keep = []
        for f in fl:
            typ = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{f}')").fetchall()}
            if typ.get("ZIP") == "VARCHAR":
                keep.append(f)
        fl = keep
    return fl


def main():
    from neo4j import GraphDatabase
    appliquer = "--appliquer" in sys.argv
    files = [f.replace("\\", "/") for f in glob.glob("export_lakehouse/**/*.parquet", recursive=True)]
    con = duckdb.connect()
    con.execute("PRAGMA memory_limit='1GB'")
    driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
    trouves, mesurees, sautees = [], 0, []
    with driver.session() as s:
        for rec in s.run("MATCH (t:LHTable {layer:'silver'}) RETURN t.name AS n, t.rows AS r ORDER BY n").data():
            t = rec["n"]
            n = t.split(".", 1)[1]
            fl = fichiers_courants(con, files, n)
            if not fl:
                sautees.append((t, "aucun fichier"))
                continue
            src = "read_parquet([" + ",".join("'" + f + "'" for f in fl) + "])"
            rows, vides = mesurer_vides(con, src)
            if rec["r"] is not None and rows != rec["r"]:
                sautees.append((t, f"{rows} lignes lues contre {rec['r']} dans le graphe"))
                continue
            mesurees += 1
            trouves += [(t, c, v) for c, v in vides.items() if v > 0]
            if appliquer and vides:
                s.run("UNWIND $i AS i MATCH (k:LHLakeColumn {id:$t + '.' + i.name}) SET k.placeholder_values = i.v",
                      t=t, i=[{"name": c, "v": v} for c, v in vides.items()])
    driver.close()
    print("== VALEURS DE REMPLISSAGE (colonnes texte des tables Silver)")
    for t, c, v in trouves:
        print(f"{t}.{c} : {v} valeurs de remplissage")
    print(f"\ntables mesurees : {mesurees} | colonnes concernees : {len(trouves)}")
    for t, raison in sautees:
        print("SAUTEE :", t, "->", raison)
    print("ECRIT dans le graphe" if appliquer else "ESSAI : rien n'a ete ecrit. Relancer avec --appliquer.")


if __name__ == "__main__":
    main()
