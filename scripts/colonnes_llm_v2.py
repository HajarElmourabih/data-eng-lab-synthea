
import json, os, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
NIVEAUX = ["direct", "quasi", "cle", "non"]
DEFS = ("- direct : identifie une personne a lui seul (nom, prenom, numero de securite sociale, permis, passeport, telephone, email)\n"
        "- quasi : identifie une personne en le croisant avec d'autres infos (date de naissance, adresse, code postal, ville, GPS)\n"
        "- cle : identifiant technique qui relie des tables (PATIENT, Id, ENCOUNTER, ...)\n"
        "- non : tout le reste (descriptions medicales, codes, montants, dates de soins, caracteristiques techniques)")

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": "json", "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
invalid = 0
with d.session() as s:
    tables = s.run("MATCH (t:LHTable)-[:HAS_COLUMN]->(k:LHLakeColumn) "
                   "WITH t, collect(k.name) AS cols RETURN t.name AS n, cols ORDER BY n").data()
    for t in tables:
        items = []
        for i in range(0, len(t["cols"]), 10):
            chunk = t["cols"][i:i + 10]
            prompt = (f"Table: {t['n'].split('.', 1)[1]}. Classe chaque colonne dans UN niveau.\n"
                      f"Niveaux:\n{DEFS}\n\nColonnes: {', '.join(chunk)}\n\n"
                      'Reponds uniquement en JSON: {"colonnes": {"<NOM_COLONNE>": "<niveau>"}} avec toutes les colonnes ci-dessus.')
            try:
                ans = ask(prompt).get("colonnes", {})
            except Exception as e:
                print(t["n"], "erreur", type(e).__name__)
                ans = {}
            for c in chunk:
                lvl = ans.get(c) if isinstance(ans, dict) else None
                if lvl not in NIVEAUX:
                    invalid += 1
                    lvl = None
                items.append({"name": c, "lvl": lvl})

        s.run("UNWIND $items AS i MATCH (k:LHLakeColumn {id:$t + '.' + i.name}) "
              "WHERE coalesce(k.verrouille, false) = false "
              "AND coalesce(k.llm_corrige, '') <> 'manuel' "
              "SET k.llm_niveau = coalesce(i.lvl, k.llm_niveau), k.llm_sensitive_v2 = coalesce(i.lvl, k.llm_niveau) IN ['direct','quasi']",
              t=t["n"], items=items)

        print(f"{t['n']:34s} ok")

    print("\n== COMPARAISON (reference provisoire niveau vs llm_niveau)")
    for r in s.run("MATCH (k:LHLakeColumn) RETURN k.niveau AS ref, k.llm_niveau AS llm, count(*) AS nb ORDER BY ref, llm"):
        print(f"ref={r['ref']:7s} llm={str(r['llm']):7s} {r['nb']}")
    print("reponses invalides :", invalid)
d.close()
