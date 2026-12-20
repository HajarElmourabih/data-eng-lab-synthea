import json, os, re, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
RULE = re.compile(r"(SSN|DRIVERS|PASSPORT|FIRST|LAST|MAIDEN|ADDRESS|BIRTHDATE|ZIP|LAT|LON|PHONE|EMAIL)", re.I)

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": "json", "stream": False,
                       "options": {"temperature": 0, "num_ctx": 1024}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
tot_llm = tot_rule = tot_both = 0
with d.session() as s:
    tables = s.run("MATCH (t:LHTable)-[:HAS_COLUMN]->(k:LHLakeColumn) "
                   "WITH t, collect(k.name) AS cols RETURN t.name AS n, cols ORDER BY n").data()
    for t in tables:
        cols = t["cols"]
        prompt = (f"Table: {t['n'].split('.',1)[1]}. Colonnes: {', '.join(cols)}.\n"
                  "Quelles colonnes permettent d'identifier une personne (identifiant, nom, adresse, naissance, localisation) ? "
                  'Reponds en JSON: {"sensibles": ["COLONNE", ...]} avec des noms pris dans la liste, ou [] si aucune.')
        try:
            ans = ask(prompt).get("sensibles", [])
        except Exception as e:
            print(t["n"], "erreur", type(e).__name__); continue
        llm = {c for c in ans if c in cols}
        rule = {c for c in cols if RULE.search(c)}
        s.run("MATCH (:LHTable {name:$t})-[:HAS_COLUMN]->(k:LHLakeColumn) "
              "SET k.llm_sensitive = k.name IN $l, k.rule_sensitive = k.name IN $r", t=t["n"], l=list(llm), r=list(rule))
        tot_llm += len(llm); tot_rule += len(rule); tot_both += len(llm & rule)
        print(f"{t['n']:34s} llm={len(llm):2d} regle={len(rule):2d} communes={len(llm & rule):2d}")
    print("\n== COMPARAISON")
    print(f"llm={tot_llm} regle={tot_rule} communes={tot_both}")
d.close()
