import csv, json, os, random, sys, urllib.request
from neo4j import GraphDatabase

if os.path.exists("test_llm_descriptions.csv"):
    sys.exit("test_llm_descriptions.csv existe deja : rien n'a ete ecrase.")

SCHEMA = {"type": "object", "properties": {"description": {"type": "string"},
          "keywords": {"type": "array", "items": {"type": "string"}}}, "required": ["description", "keywords"]}

def ask(prompt):
    body = json.dumps({"model": "llama3.2:latest", "prompt": prompt, "format": SCHEMA, "stream": False,
                       "options": {"temperature": 0, "num_ctx": 2048}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with d.session() as s:
    tables = s.run("""MATCH (t:LHTable)
        OPTIONAL MATCH (t)-[:HAS_COLUMN]->(c:LHLakeColumn)
        WITH t, collect(DISTINCT {n: c.name, ty: c.type}) AS cols
        OPTIONAL MATCH (t)-[:DERIVED_FROM]->(p)
        RETURN t.name AS name, t.layer AS layer, t.rows AS rows, cols, collect(DISTINCT p.name) AS src
        ORDER BY name""").data()
d.close()

res = []
for t in tables:
    cols = [c for c in t["cols"] if c["n"]][:25]
    src = ", ".join(t["src"][:3]) or "inconnu"
    for v in ("A", "B"):
        colonnes = ", ".join(c["n"] if v == "A" else f"{c['n']} ({c['ty']})" for c in cols)
        extra = f"Nombre de lignes: {t['rows']}\nTable ou fichier source: {src}\n" if v == "B" else ""
        prompt = ("Tu documentes un data lakehouse de donnees de sante synthetiques.\n"
                  f"Table: {t['name']}\nCouche: {t['layer']} (silver = donnees typees, gold = resume calcule)\n"
                  f"Colonnes: {colonnes}\n{extra}"
                  "Decris en une ou deux phrases ce que contient cette table.\n"
                  "Donne 3 a 5 mots-cles. Utilise seulement les informations ci-dessus, n'invente rien.\nReponds en JSON.")
        try:
            desc = str(ask(prompt).get("description", "")).strip()
        except Exception as e:
            desc = "ERREUR " + type(e).__name__
        res.append((t["name"], v, ", ".join(c["n"] for c in cols), desc))
        print(v, t["name"], "ok", flush=True)

random.shuffle(res)
with open("test_llm_descriptions.csv", "w", newline="", encoding="utf-8-sig") as f, \
     open("test_llm_descriptions_cle.csv", "w", newline="", encoding="utf-8-sig") as g:
    w, k = csv.writer(f, delimiter=";"), csv.writer(g, delimiter=";")
    w.writerow(["id", "table", "colonnes", "description", "note"])
    k.writerow(["id", "version"])
    for i, (table, v, colonnes, desc) in enumerate(res, 1):
        w.writerow([i, table, colonnes, desc, ""])
        k.writerow([i, v])