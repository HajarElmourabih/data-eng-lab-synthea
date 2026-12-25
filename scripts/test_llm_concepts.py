import csv, json, os, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
HINTS = {
    "Demographie": "informations sur les personnes (sexe, naissance, adresse)",
    "Soins cliniques": "consultations, diagnostics, observations, procedures, allergies, plans de soins",
    "Medicaments": "medicaments, prescriptions, fournitures medicales",
    "Facturation et assurance": "payeurs, assurances, couverture, couts de prise en charge",
    "Organisation": "hopitaux, organisations et professionnels de sante",
    "Genomique": "variants genetiques, ADN",
    "Imagerie": "images medicales, etudes d'imagerie, DICOM",
    "Donnees brutes FHIR": "ressources FHIR en JSON, tous types melanges",
}

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": "json", "stream": False,
                       "options": {"temperature": 0, "num_ctx": 2048}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

def meta(k):
    return ", ".join(f"{a}={k[a]}" for a in ("type", "distinctes", "manquantes_pct", "unique") if k[a] is not None)

d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with d.session() as s:
    concepts = [r["n"] for r in s.run("MATCH (c:Concept) RETURN c.name AS n ORDER BY n")]
    tables = s.run("""MATCH (t:LHTable)-[:HAS_COLUMN]->(k:LHLakeColumn)
        WITH t, k ORDER BY k.name
        WITH t, collect({nom: k.name, type: k.type, distinctes: k.distinct_count,
                         manquantes_pct: k.missing_pct, unique: k.unique_all}) AS cols
        OPTIONAL MATCH (t)-[:HAS_CONCEPT]->(c:Concept)
        RETURN t.name AS name, t.layer AS layer, t.rows AS rows, cols, c.name AS regle ORDER BY name""").data()
d.close()

liste = "\n".join(f"- {c} : {HINTS.get(c, '')}" for c in concepts)
for version in ("A", "B"):
    for t in tables:
        cols = t["cols"][:20]
        details = ""
        if version == "B":
            details = f"Nombre de lignes: {t['rows']}\nMetadonnees des colonnes:\n"
            details += "".join(f"{k['nom']} : {meta(k)}\n" for k in cols)
        prompt = ("Tu classes les tables d'un data lakehouse de sante (donnees fictives).\n"
                  f"Table: {t['name'].split('.', 1)[1]} (couche {t['layer']})\n"
                  f"Colonnes: {', '.join(k['nom'] for k in cols)}\n{details}\n"
                  "Choisis UN SEUL domaine dans cette liste fermee :\n" + liste + "\n\n"
                  'Reponds uniquement en JSON de la forme {"domaine": "<nom exact du domaine choisi>"}')
        t[version] = "invalide"
        for _ in range(2):
            try:
                v = str(ask(prompt).get("domaine", "")).strip()
            except Exception as e:
                print("erreur", type(e).__name__)
                v = ""
            if v in concepts:
                t[version] = v
                break
        print(version, t["name"], t[version], flush=True)

with open("test_llm_concepts.csv", "w", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    w.writerow(["table", "regle", "A_noms", "B_metadonnees"])
    w.writerows([t["name"], t["regle"], t["A"], t["B"]] for t in tables)

print("\ntables :", len(tables))
for v in ("A", "B"):
    ok = sum(t[v] == t["regle"] for t in tables)
    print(f"{v} : accord {ok}/{len(tables)} = {ok / len(tables):.0%} | invalides {sum(t[v] == 'invalide' for t in tables)}")