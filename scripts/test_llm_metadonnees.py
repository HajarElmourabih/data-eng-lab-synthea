import csv, json, os, urllib.request
from neo4j import GraphDatabase

MODEL = "llama3.2:latest"
NIVEAUX = ["direct", "quasi", "cle", "non"]
DEFS = ("- direct : identifie une personne a lui seul (nom, prenom, numero de securite sociale, permis, passeport, telephone, email)\n"
        "- quasi : identifie une personne en le croisant avec d'autres infos (date de naissance, adresse, code postal, ville, GPS)\n"
        "- cle : identifiant technique qui relie des tables (PATIENT, Id, ENCOUNTER, ...)\n"
        "- non : tout le reste (descriptions medicales, codes, montants, dates de soins, caracteristiques techniques)")

def ask(prompt):
    body = json.dumps({"model": MODEL, "prompt": prompt, "format": "json", "stream": False,
                       "options": {"temperature": 0, "num_ctx": 2048}}).encode()
    req = urllib.request.Request("http://localhost:11434/api/generate", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(json.loads(r.read())["response"])

def meta(k):
    infos = [("type", k["type"]), ("distinctes", k["d"]), ("manquantes_pct", k["m"]), ("unique", k["u"])]
    return ", ".join(f"{a}={b}" for a, b in infos if b is not None)

d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with d.session() as s:
    cols = s.run("MATCH (t:LHTable)-[:HAS_COLUMN]->(k:LHLakeColumn) "
                 "RETURN t.name AS t, t.rows AS rows, k.name AS c, k.type AS type, k.distinct_count AS d, "
                 "k.missing_pct AS m, k.unique_all AS u, k.niveau_revu AS ref ORDER BY t, c").data()
d.close()

tables = {}
for k in cols:
    tables.setdefault(k["t"], []).append(k)

for version in ("A", "B"):
    for t, liste in tables.items():
        for i in range(0, len(liste), 10):
            chunk = liste[i:i + 10]
            noms = ", ".join(k["c"] for k in chunk)
            details = ""
            if version == "B":
                details = f"Metadonnees (lignes de la table : {chunk[0]['rows']}):\n"
                details += "".join(f"{k['c']} : {meta(k)}\n" for k in chunk) + "\n"
            prompt = (f"Table: {t.split('.', 1)[1]}. Classe chaque colonne dans UN niveau.\n"
                      f"Niveaux:\n{DEFS}\n\nColonnes: {noms}\n\n{details}"
                      'Reponds uniquement en JSON: {"colonnes": {"<NOM_COLONNE>": "<niveau>"}} avec toutes les colonnes ci-dessus.')
            try:
                ans = ask(prompt).get("colonnes", {})
            except Exception as e:
                print(t, "erreur", type(e).__name__)
                ans = {}
            for k in chunk:
                lvl = ans.get(k["c"]) if isinstance(ans, dict) else None
                k[version] = lvl if lvl in NIVEAUX else "invalide"
        print(version, t, "ok", flush=True)

with open("test_llm_metadonnees.csv", "w", newline="", encoding="utf-8-sig") as f:
    w = csv.writer(f, delimiter=";")
    w.writerow(["table", "colonne", "reference", "A_noms", "B_metadonnees"])
    w.writerows([k["t"], k["c"], k["ref"], k["A"], k["B"]] for k in cols)

sensible = ("direct", "quasi")
total = sum(k["ref"] in sensible for k in cols)
print("\ncolonnes :", len(cols), "| sensibles dans la reference :", total)
for v in ("A", "B"):
    marq = [k for k in cols if k[v] in sensible]
    ok = sum(k["ref"] in sensible for k in marq)
    inv = sum(k[v] == "invalide" for k in cols)
    print(f"{v} : rappel {ok}/{total} = {ok / max(total, 1):.0%} | precision {ok}/{len(marq)} = {ok / max(len(marq), 1):.0%} | invalides {inv}")