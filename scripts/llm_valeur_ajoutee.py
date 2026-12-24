import glob, json, os, sys, urllib.request
import duckdb
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
TARGETS = ["patients", "encounters", "organizations", "providers", "payers"]
SEUIL = 0.95
SENS = ["identifiant", "date", "montant", "nombre", "code", "texte", "categorie"]
REGLES = ["uuid", "date", "non_negatif", "code_postal", "aucune"]
NUM = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "FLOAT", "DOUBLE"}


def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": "json", "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    for _ in range(2):
        try:
            with urllib.request.urlopen(req, timeout=600) as r:
                return json.loads(json.loads(r.read())["response"])
        except Exception as e:
            err = type(e).__name__
    print("  erreur Ollama :", err)
    return {}


files = [f.replace("\\", "/") for f in glob.glob("export_lakehouse/**/*.parquet", recursive=True)]
con = duckdb.connect()
con.execute("PRAGMA memory_limit='1GB'")
_cache = {}


def table_src(n):
    """Parquet courant de synthea.<n> (patients et payers : seulement ZIP en texte)."""
    if n in _cache:
        return _cache[n]
    fl = [f for f in files if f"/synthea/{n}/" in f and "/data/" in f]
    if n in ("patients", "payers"):
        fl = [f for f in fl if dict((r[0], r[1]) for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{f}')").fetchall()).get("ZIP") == "VARCHAR"]
    src = ("read_parquet([" + ",".join("'" + f + "'" for f in fl) + "])") if fl else None
    _cache[n] = src
    return src


def columns(n):
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {table_src(n)}").fetchall()]


def norm(c):
    q = f'"{c}"'
    return f"lower(CASE WHEN regexp_extract({q}, '{UUID}', 0) <> '' THEN regexp_extract({q}, '{UUID}', 0) ELSE CAST({q} AS VARCHAR) END)"


def verifier(n, col, target):
    """Part des valeurs distinctes de n.col retrouvees dans l'Id de la table cible."""
    tested, matched = con.execute(
        f"SELECT count(*), count(*) FILTER (WHERE v IN (SELECT id FROM ids_{target})) FROM "
        f"(SELECT DISTINCT {norm(col)} AS v FROM {table_src(n)} WHERE \"{col}\" IS NOT NULL) WHERE v <> ''").fetchone()
    return matched, tested, (matched / tested if tested else 0.0)


def preparer_ids():
    for t in TARGETS:
        idcol = next(c for c, _ in columns(t) if c.lower() == "id")
        con.execute(f'CREATE OR REPLACE TABLE ids_{t} AS SELECT DISTINCT lower(CAST("{idcol}" AS VARCHAR)) AS id FROM {table_src(t)}')


def relations(s):
    preparer_ids()
    silver = [r["n"].split(".", 1)[1] for r in s.run("MATCH (t:LHTable {layer:'silver'}) RETURN t.name AS n ORDER BY n")]
    silver = [n for n in silver if table_src(n)]
    ref = {(r["a"], r["c"], r["b"]) for r in s.run(
        "MATCH (a:LHTable)-[r:REFERENCES_TABLE]->(b:LHTable) RETURN a.name AS a, r.column AS c, b.name AS b")}
    ref_pairs = {(a, b) for a, _, b in ref}
    print("== CONTRIBUTION 1 : le LLM propose, les donnees confirment")
    props = []
    for n in silver:
        cols = [c for c, t in columns(n) if t == "VARCHAR" and c.lower() != "id"]
        for i in range(0, len(cols), 10):
            chunk = cols[i:i + 10]
            prompt = (f"Table: {n}. Colonnes: {', '.join(chunk)}.\n"
                      f"Pour chaque colonne, dis si elle contient des identifiants d'une de ces tables : {', '.join(TARGETS)}.\n"
                      'Reponds uniquement en JSON: {"colonnes": {"<COLONNE>": "<nom exact de la table ou aucune>"}}')
            ans = ask(prompt).get("colonnes", {})
            if isinstance(ans, dict):
                for c, tg in ans.items():
                    if c in chunk and tg in TARGETS and tg != n:
                        props.append((n, c, tg))
    conf = []
    for n, c, tg in props:
        m, t, sc = verifier(n, c, tg)
        ok = t > 0 and sc >= SEUIL
        s.run("MATCH (k:LHLakeColumn {id:$k}), (t:LHTable {name:$t}) MERGE (k)-[r:LLM_REFERENCE]->(t) "
              "SET r.confirmee=$ok, r.score=$sc, r.matched=$m, r.tested=$tt, r.source='llm'",
              k=f"synthea.{n}.{c}", t=f"synthea.{tg}", ok=ok, sc=round(sc, 4), m=m, tt=t)
        if ok:
            conf.append((n, c, tg))
        print(f"  {n}.{c} -> {tg}: {m}/{t} {'CONFIRME' if ok else 'rejete par les donnees'}")
    conf_pairs = {(f"synthea.{a}", f"synthea.{b}") for a, _, b in conf}
    print(f"propositions du LLM : {len(props)} | confirmees : {len(conf)} ({100*len(conf)/max(len(props),1):.0f} %)")
    print(f"paires de tables confirmees : {len(conf_pairs)} | reference (REFERENCES_TABLE) : {len(ref_pairs)}")
    print(f"paires de la reference retrouvees par le LLM : {len(conf_pairs & ref_pairs)}/{len(ref_pairs)}")
    print("paires NOUVELLES (confirmees, absentes de la reference) :", sorted(conf_pairs - ref_pairs) or "aucune")

    print("\n== CONTRIBUTION 2 : choix force entre la vraie cible et une fausse (hasard = 50 %)")
    import random
    rnd = random.Random(42)
    cands = []
    for a_, c, b_ in ref:
        an, bn = a_.split(".", 1)[1], b_.split(".", 1)[1]
        if table_src(an) and c in dict(columns(an)):
            cands.append((an, c, bn))
    juste = total = 0
    for an, c, bn in cands:
        autres = [t for t in TARGETS if t not in (bn, an)]
        faux = rnd.choice(autres)
        ordre = [bn, faux]
        rnd.shuffle(ordre)
        r = ask(f"La colonne {c} de la table {an} contient des identifiants. Quelle table represente-t-elle ? "
                f"Choisis une seule : {ordre[0]} ou {ordre[1]}. " + 'Reponds en JSON: {"table": "..."}')
        rep = str(r.get("table", "")).strip().lower()
        if rep in ordre:
            total += 1
            juste += rep == bn
    print(f"choix correct : {juste}/{total} ({100*juste/max(total,1):.0f} %), hasard = 50 %")


def qualite(s):
    print("== CONTRIBUTIONS 3 et 4 : sens, anomalies et regles de qualite")
    silver = [r["n"].split(".", 1)[1] for r in s.run("MATCH (t:LHTable {layer:'silver'}) RETURN t.name AS n ORDER BY n")]
    nb_regles = nb_viol = nb_anom = 0
    for n in silver:
        if not table_src(n):
            continue
        cols = columns(n)
        dtype = dict(cols)
        items = []
        for i in range(0, len(cols), 10):
            chunk = [c for c, _ in cols[i:i + 10]]
            prompt = (f"Table: {n}. Colonnes: {', '.join(chunk)}.\n"
                      f"Pour chaque colonne donne son sens parmi : {', '.join(SENS)}, et une regle de qualite parmi : {', '.join(REGLES)}.\n"
                      'Reponds uniquement en JSON: {"colonnes": {"<COLONNE>": {"sens": "<sens>", "regle": "<regle>"}}}')
            ans = ask(prompt).get("colonnes", {})
            for c in chunk:
                a = ans.get(c, {}) if isinstance(ans, dict) else {}
                sens = a.get("sens") if isinstance(a, dict) and a.get("sens") in SENS else None
                regle = a.get("regle") if isinstance(a, dict) and a.get("regle") in REGLES else None
                typ = dtype[c]
                q = f'"{c}"'
                anom, testee, viol = None, False, None
                if sens == "date" and typ == "VARCHAR":
                    anom = "date_en_texte"
                elif sens in ("montant", "nombre") and typ == "VARCHAR":
                    anom = "nombre_en_texte"
                try:
                    if regle == "uuid" and typ == "VARCHAR":
                        viol = con.execute(f"SELECT count(*) FROM {table_src(n)} WHERE {q} IS NOT NULL AND NOT regexp_matches({q}, '{UUID}')").fetchone()[0]
                    elif regle == "date" and typ == "VARCHAR":
                        viol = con.execute(f"SELECT count(*) FROM {table_src(n)} WHERE {q} IS NOT NULL AND TRY_CAST({q} AS TIMESTAMP) IS NULL").fetchone()[0]
                    elif regle == "non_negatif" and typ in NUM:
                        viol = con.execute(f"SELECT count(*) FROM {table_src(n)} WHERE {q} < 0").fetchone()[0]
                    elif regle == "code_postal" and typ == "VARCHAR":
                        viol = con.execute(f"SELECT count(*) FROM {table_src(n)} WHERE {q} IS NOT NULL AND NOT regexp_full_match({q}, '\\d{{5}}(-\\d{{4}})?')").fetchone()[0]
                except Exception as e:
                    print(f"  regle non testable {n}.{c}: {type(e).__name__}")
                if viol is not None:
                    testee = True
                    nb_regles += 1
                    nb_viol += viol > 0
                nb_anom += anom is not None
                items.append({"name": c, "sens": sens, "regle": regle, "testee": testee, "viol": viol, "anom": anom})
                if viol or anom:
                    print(f"  {n}.{c}: sens={sens} regle={regle} violations={viol} anomalie={anom}")
        s.run("UNWIND $i AS i MATCH (k:LHLakeColumn {id:$t + '.' + i.name}) "
              "SET k.llm_sens=i.sens, k.llm_regle=i.regle, k.regle_testee=i.testee, "
              "k.regle_violations=i.viol, k.llm_anomalie=i.anom, k.llm_qualite_source='llm'",
              t=f"synthea.{n}", i=items)
        print(f"{n:28s} ok")
    print(f"regles testees sur les donnees : {nb_regles} | avec violations : {nb_viol} | anomalies de type : {nb_anom}")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "tout"
    d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
    with d.session() as s:
        if mode in ("relations", "tout"):
            relations(s)
        if mode in ("qualite", "tout"):
            qualite(s)
    d.close()
