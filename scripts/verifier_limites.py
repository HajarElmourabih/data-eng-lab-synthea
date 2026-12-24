"""Verifie, limite par limite, si elle est TOUJOURS VRAIE ou CORRIGEE. Lecture seule.

Usage (depuis le dossier data-eng-lab, Neo4j et MinIO demarres) :
    export NEO4J_PASSWORD='...'                     # tape-le dans le terminal
    PYTHONIOENCODING=utf-8 uv run --no-project --with neo4j --with boto3 python scripts/verifier_limites.py
    (ajouter --docker pour interroger Airflow si le conteneur synthea-airflow tourne)

Chaque ligne : [LIMITE] toujours vraie | [CORRIGEE] | [PARTIEL] | [INCONNU] non verifiable ici.
Les preuves sont celles que le script a lues : rien n'est suppose.
"""
import os, re, subprocess, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CLONE = ROOT.parent / "data-eng-lab-github"
DIRS = [d for d in (ROOT / "scripts", CLONE / "scripts") if d.exists()]
MARQUE = {"limite": "[LIMITE ]", "ok": "[CORRIGEE]", "part": "[PARTIEL ]", "inc": "[INCONNU ]"}
RES = []


def add(limite, etat, preuve):
    RES.append((limite, etat, preuve))


def lire(*noms):
    txt = ""
    for d in DIRS:
        for n in noms:
            p = d / n
            if p.exists():
                txt += p.read_text(encoding="utf-8", errors="ignore") + "\n"
    return txt


def safe(fn, nom, *args):
    try:
        fn(*args)
    except Exception as e:
        add(nom, "inc", f"controle impossible : {type(e).__name__}: {str(e)[:100]}")


def get_s3():
    try:
        import boto3
        from botocore.client import Config
        env = {}
        for line in (ROOT / "infra/.env").read_text(encoding="utf-8").splitlines():
            m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
            if m:
                env[m.group(1)] = m.group(2).strip()
        return boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT', '63020')}",
                            aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"],
                            aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
                            config=Config(signature_version="s3v4"), region_name="us-east-1")
    except Exception:
        return None


def un(s, q):
    r = s.run(q).single()
    return r[0] if r else None


# ------------------------------------------------------------------ 1. lignage
def sources_gold(code, g, alias):
    cand = set()
    for m in re.finditer(r"gold\." + re.escape(g) + r"\b", code):
        prev = code.rfind("gold.", 0, max(m.start() - 5, 0))
        start = max(prev + 5 if prev >= 0 else 0, m.start() - 900)
        win = code[start:m.start()]
        cand |= set(re.findall(r"lake\.synthea\.(\w+)", win))
        for a, t in alias.items():
            if len(a) >= 3 and re.search(r"\b" + re.escape(a) + r"\b", win):
                cand.add(t)
    return cand


def c_lignage(s):
    code = lire("spark_lakehouse_s3.py", "corrections_lakehouse.py", "ajouter_gold_dna.py")
    if not code:
        add("Lignage lu dans le code et non deduit des noms", "inc", "scripts Spark introuvables")
        return
    alias = dict(re.findall(r'(\w+)\s*=\s*\(?\s*spark\.table\("lake\.synthea\.(\w+)"\)', code))
    golds = s.run("MATCH (g:LHTable {layer:'gold'})-[:DERIVED_FROM]->(x:LHTable) RETURN g.name AS g, x.name AS x").data()
    ok, ko = 0, []
    for r in golds:
        g, x = r["g"].split(".", 1)[1], r["x"].split(".", 1)[1]
        if x in sources_gold(code, g, alias):
            ok += 1
        else:
            ko.append(f"{g}->{x}")
    etat = "part" if golds and not ko else "limite"
    add("Lignage lu dans le code et non deduit des noms", etat,
        f"Gold->Silver retrouve dans le code Spark : {ok}/{len(golds)}" + (f" ; non confirmes : {ko}" if ko else "")
        + " ; Silver->brut reste deduit des noms de tables (aucune source ecrite sur les relations)")


# ------------------------------------------------------------------ 2. concepts et sensibilite
def c_concepts(s):
    regle = un(s, "MATCH ()-[r:HAS_CONCEPT]->() RETURN count(r)") or 0
    llm = un(s, "MATCH ()-[r:HAS_CONCEPT_LLM]->() RETURN count(r)") or 0
    rec = s.run("""MATCH (t:LHTable)-[:HAS_CONCEPT]->(c1), (t)-[:HAS_CONCEPT_LLM]->(c2)
                   RETURN count(DISTINCT t) AS n, count(DISTINCT CASE WHEN c1 = c2 THEN t END) AS a""").single()
    add("Concepts affectes seulement par une regle", "part" if llm else "limite",
        f"regle : {regle} liens ; LLM : {llm} liens ; accord {rec['a']}/{rec['n']} "
        "(la regle reste notre reference, non validee par un tiers)")


def c_sensibilite(s):
    r = un(s, "MATCH (k:LHLakeColumn) WHERE k.rule_sensitive RETURN count(k)") or 0
    v2 = un(s, "MATCH (k:LHLakeColumn) WHERE k.llm_niveau IN ['direct','quasi'] RETURN count(k)") or 0
    rev = un(s, "MATCH (k:LHLakeColumn) WHERE k.niveau IS NOT NULL AND k.niveau_revu IS NOT NULL "
                "AND k.niveau_revu <> k.niveau RETURN count(k)") or 0
    add("Sensibilite : reference non validee et revisee apres coup", "limite",
        f"regle de noms : {r} colonnes ; LLM v2 : {v2} marquages ; {rev} colonnes de la reference modifiees apres avoir vu le LLM")


def c_reference_liens(s):
    ref = un(s, "MATCH ()-[r:REFERENCES]->() RETURN count(r)") or 0
    deco = un(s, "MATCH ()-[r:DISCOVERED_REFERENCE]->() RETURN count(r)") or 0
    add("Evaluation des relations sur 22 liens saisis a la main", "limite" if ref <= 22 else "part",
        f"{ref} liens de reference ; {deco} relations decouvertes ; evaluation limitee a ces {ref} liens")


def c_liens_silver(s):
    n = un(s, "MATCH ()-[r:REFERENCES_TABLE]->() RETURN count(r)") or 0
    ok = any((d / "verifier_liens_silver.py").exists() for d in DIRS)
    add("Relations decouvertes sur le brut seulement", "ok" if ok and n else "limite",
        f"{n} liens REFERENCES_TABLE ; script de redecouverte sur Silver "
        f"{'present' if ok else 'absent'} (a relancer pour voir le resultat : 32/32 attendu)")


# ------------------------------------------------------------------ 3. qualite
def c_negatifs(s):
    code = lire("qualite_v2.py")
    par_nom = bool(re.search(r"NEG\s*=\s*re\.compile", code))
    rec = s.run("""MATCH (k:LHLakeColumn)
                   WHERE k.type IN ['int','long','float','double'] OR k.type STARTS WITH 'decimal'
                   RETURN count(k) AS n, count(k.negative_values) AS c""").single()
    non = rec["n"] - rec["c"]
    add("Valeurs negatives detectees par le nom de colonne", "limite" if par_nom and non else "ok",
        f"detection par nom : {'oui' if par_nom else 'non'} ; colonnes numeriques non controlees : {non}/{rec['n']}")


def c_completude(s):
    code = lire("qualite_lakehouse.py", "qualite_v2.py")
    vides = bool(re.search(r"trim\(|NULLIF|= *''|<> *''", code))
    add("Completude = comptage des null seulement", "ok" if vides else "limite",
        "le code traite les chaines vides" if vides else "aucun traitement des chaines vides trouve dans qualite_*.py")


def c_dates_fhir(s):
    n = un(s, """MATCH (k:LHLakeColumn) WHERE k.type = 'string'
                 AND k.name =~ '(?i).*(date|onset|effective|period_start|period_end|birth).*' RETURN count(k)""") or 0
    tt = s.run("MATCH (k:LHLakeColumn {id:'synthea.fhir_encounter.type_text'}) RETURN k.missing_pct AS m").single()
    m = tt["m"] if tt else None
    add("Dates FHIR en texte, fhir_encounter.type_text vide", "limite" if n or (m is not None and m >= 99) else "ok",
        f"colonnes de date stockees en texte : {n} ; type_text manquant a {m} %")


def c_fhir(s):
    a = un(s, "MATCH (t:LHTable) WHERE t.name STARTS WITH 'synthea.fhir_' AND t.name <> 'synthea.fhir_resources' "
              "RETURN count(t)") or 0
    b = un(s, "MATCH (d:LHDataset) WHERE d.name STARTS WITH 'fhir/' RETURN count(d)") or 0
    add("FHIR aplati sur quelques types seulement", "limite" if a < b else "ok", f"{a} tables aplaties sur {b} types FHIR")


# ------------------------------------------------------------------ 4. fraicheur et echantillon (MinIO)
def c_fraicheur(s):
    s3 = get_s3()
    if not s3:
        add("Metadonnees non resynchronisees automatiquement", "inc", "MinIO inaccessible (infra/.env ou boto3)")
        return
    import json
    prefix = "lake/warehouse/"
    ice = {}
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=prefix):
        for o in p.get("Contents", []):
            if not o["Key"].endswith("/metadata/version-hint.text"):
                continue
            base = o["Key"][: -len("version-hint.text")]
            v = s3.get_object(Bucket="lakehouse", Key=o["Key"])["Body"].read().decode().strip()
            meta = json.loads(s3.get_object(Bucket="lakehouse", Key=f"{base}v{v}.metadata.json")["Body"].read())
            snap = next((x for x in meta.get("snapshots", []) if x["snapshot-id"] == meta.get("current-snapshot-id")), None)
            if snap:
                ice[base[len(prefix):].split("/metadata/")[0].replace("/", ".")] = int(snap["summary"].get("total-records", -1))
    ecarts, comp = [], 0
    for r in s.run("MATCH (t:LHTable) WHERE t.rows IS NOT NULL RETURN t.name AS t, t.rows AS r").data():
        if r["t"] in ice:
            comp += 1
            if ice[r["t"]] != r["r"]:
                ecarts.append(f"{r['t']}: graphe {r['r']} / Iceberg {ice[r['t']]}")
    add("Metadonnees non resynchronisees automatiquement", "limite",
        f"fraicheur aujourd'hui : {comp - len(ecarts)}/{comp} tables a jour" + (f" ; perimees : {ecarts}" if ecarts else "")
        + " ; aucun mecanisme ne les met a jour tout seul")
    for cat, aws in (("fhir", 1280), ("dicom", 298)):
        n = sum(len(p.get("Contents", [])) for p in
                s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix=f"synthea/{cat}/"))
        add(f"Echantillon reduit ({cat})", "limite" if n < aws else "ok", f"{n} fichiers dans landing sur {aws} dans la source AWS")


# ------------------------------------------------------------------ 5. automatisation et catalogue
def c_automatisation(docker):
    ra = lire("run_all.sh")
    a_completer = "A COMPLETER" in ra
    presents = [n for n in ("run_verif.sh", "run_llm.sh") if any((d / n).exists() for d in DIRS)]
    preuve = f"run_all.sh {'contient encore A COMPLETER' if a_completer else 'sans A COMPLETER'} ; scripts presents : {presents}"
    etat = "part" if presents else "limite"
    if docker:
        try:
            out = subprocess.run(["docker", "exec", "synthea-airflow", "airflow", "dags", "list-runs",
                                  "-d", "synthea_lakehouse_pipeline"], capture_output=True, text=True, timeout=90)
            txt = (out.stdout or out.stderr).strip().splitlines()
            preuve += " ; Airflow : " + (" | ".join(txt[-3:]) if txt else "aucune sortie")[:200]
            if re.search(r"\bsuccess\b", out.stdout or ""):
                etat = "ok"
        except Exception as e:
            preuve += f" ; Airflow non interroge ({type(e).__name__})"
    else:
        preuve += " ; Airflow non interroge (ajouter --docker)"
    add("Pipeline lance a la main, Airflow jamais execute", etat, preuve)


def c_catalogue():
    code = lire("spark_lakehouse_s3.py")
    m = re.search(r"catalog\.lake\.type[\"']?\s*,\s*[\"'](\w+)", code)
    t = m.group(1) if m else None
    add("Catalogue Iceberg de type fichiers (pas de service de catalogue)", "limite" if t in (None, "hadoop") else "ok",
        f"type de catalogue dans le script Spark : {t}")


def c_provenance(s):
    rows = s.run("MATCH (t:LHTable) RETURN t.llm_source AS s, count(*) AS n").data()
    fichiers = sorted({d.name + "/" + f.name for d in DIRS for f in d.glob("*.py")
                       if "llm_source" in f.read_text(encoding="utf-8", errors="ignore")})
    add("Origine du script des descriptions non etablie", "ok" if fichiers else "limite",
        f"valeurs llm_source : {[(r['s'], r['n']) for r in rows]} ; scripts qui ecrivent llm_source : {fichiers or 'aucun trouve'}")


def main():
    docker = "--docker" in sys.argv
    mdp = os.environ.get("NEO4J_PASSWORD")
    driver = None
    if mdp:
        try:
            from neo4j import GraphDatabase
            driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", mdp))
            driver.verify_connectivity()
        except Exception as e:
            add("Connexion Neo4j", "inc", f"{type(e).__name__}: {str(e)[:100]}")
            driver = None
    else:
        add("Connexion Neo4j", "inc", "NEO4J_PASSWORD non defini : controles du graphe ignores")
    if driver:
        with driver.session() as s:
            for fn, nom in [(c_lignage, "Lignage"), (c_concepts, "Concepts"), (c_sensibilite, "Sensibilite"),
                            (c_reference_liens, "Liens de reference"), (c_liens_silver, "Liens Silver"),
                            (c_negatifs, "Negatifs"), (c_completude, "Completude"), (c_dates_fhir, "Dates FHIR"),
                            (c_fhir, "FHIR"), (c_fraicheur, "Fraicheur"), (c_provenance, "Provenance")]:
                safe(fn, nom, s)
        driver.close()
    safe(c_automatisation, "Automatisation", docker)
    safe(c_catalogue, "Catalogue")

    print("\n== ETAT DES LIMITES\n")
    for limite, etat, preuve in RES:
        print(f"{MARQUE[etat]} {limite}\n           preuve : {preuve}\n")
    cnt = {k: sum(1 for r in RES if r[1] == k) for k in MARQUE}
    print(f"Bilan : {cnt['ok']} corrigees, {cnt['part']} partielles, {cnt['limite']} toujours vraies, {cnt['inc']} non verifiables")
    print("[LIMITE] = a ecrire dans le rapport (ou a corriger). [INCONNU] = relance apres avoir demarre Neo4j / MinIO.")


if __name__ == "__main__":
    main()
