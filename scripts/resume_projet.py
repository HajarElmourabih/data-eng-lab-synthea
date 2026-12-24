"""Resume complet du projet dans resume_projet.txt (LECTURE SEULE).

Ne modifie aucun fichier du depot et n'ecrit rien dans Neo4j.
Contenu : historique Git, arborescence, debut de chaque script, HANDOVER.md,
code complet des scripts qui produisent les proprietes "inconnues" du graphe,
structure du graphe Neo4j (etiquettes, relations, proprietes, exemples),
comptage des lignes de chaque CSV.
Le mot de passe Neo4j (variable NEO4J_PASSWORD) est masque dans la sortie.

Usage, depuis le dossier du depot :
    export NEO4J_PASSWORD='ton_vrai_mot_de_passe'
    uv run --with neo4j python scripts/resume_projet.py
Sans NEO4J_PASSWORD, la partie Neo4j est simplement ignoree.
"""
import csv, glob, os, re, subprocess

SORTIE = "resume_projet.txt"
EXCLUS = {".git", "export_lakehouse", "data-eng-lab-synthea", "__pycache__", ".venv", "node_modules"}
MOTS_CLES = ["sensible_final", "niveau_final", "HAS_CONCEPT_LLM", "llm_biais_formule",
             "llm_corrige", "rule_sensitive", "quality_version", "date_violations"]
SECRETS = [s for s in {os.environ.get("NEO4J_PASSWORD", ""), "datalakehouse"} if s]
out = []


def ecrire(txt=""):
    for s in SECRETS:
        txt = txt.replace(s, "***")
    out.append(txt)


def titre(t):
    ecrire("\n" + "=" * 78)
    ecrire(t)
    ecrire("=" * 78)


def cmd(args):
    try:
        return subprocess.run(args, capture_output=True, text=True, timeout=60).stdout.strip()
    except Exception as e:
        return f"(erreur : {e})"


def lire(chemin, max_lignes=None):
    try:
        with open(chemin, encoding="utf-8", errors="replace") as f:
            lignes = f.read().splitlines()
    except Exception as e:
        return [f"(illisible : {e})"]
    if max_lignes and len(lignes) > max_lignes:
        return lignes[:max_lignes] + [f"... ({len(lignes) - max_lignes} lignes de plus)"]
    return lignes


# ------------------------------------------------------------------ 1. Git
titre("1. GIT")
ecrire(cmd(["git", "branch", "-a"]))
ecrire(cmd(["git", "log", "--oneline", "-30"]))
ecrire("--- status ---")
ecrire(cmd(["git", "status", "--short"]))

# ------------------------------------------------------------------ 2. arborescence
titre("2. FICHIERS (sans export_lakehouse ni .git)")
for racine, dossiers, fichiers in os.walk("."):
    dossiers[:] = sorted(d for d in dossiers if d not in EXCLUS)
    profondeur = racine.count(os.sep)
    if profondeur > 2:
        continue
    for fi in sorted(fichiers):
        p = os.path.join(racine, fi)
        ecrire(f"{p}  ({os.path.getsize(p)} octets)")

# ------------------------------------------------------------------ 3. scripts
titre("3. SCRIPTS : 14 premieres lignes de chacun")
scripts = sorted(glob.glob("scripts/*.py") + glob.glob("scripts/*.sh") + glob.glob("dags/*.py"))
for s in scripts:
    ecrire(f"\n--- {s} ({len(lire(s))} lignes) ---")
    for l in lire(s, 14):
        ecrire("  " + l)

# ------------------------------------------------------------------ 4. scripts "inconnus"
titre("4. CODE COMPLET des scripts qui mentionnent les proprietes a expliquer")
trouves = []
for s in scripts:
    contenu = "\n".join(lire(s))
    if any(m in contenu for m in MOTS_CLES):
        trouves.append((s, [m for m in MOTS_CLES if m in contenu]))
for s, mots in trouves:
    ecrire(f"\n##### {s}  (mentionne : {', '.join(mots)}) #####")
    for l in lire(s, 260):
        ecrire(l)
if not trouves:
    ecrire("Aucun script ne mentionne ces proprietes.")

# ------------------------------------------------------------------ 5. HANDOVER
titre("5. HANDOVER.md")
for l in lire("HANDOVER.md", 400):
    ecrire(l)

# ------------------------------------------------------------------ 6. CSV
titre("6. CSV (nombre de lignes et en-tete)")
for c in sorted(glob.glob("*.csv")):
    try:
        with open(c, newline="", encoding="utf-8-sig") as f:
            lignes = list(csv.reader(f, delimiter=";"))
        ecrire(f"{c} : {len(lignes) - 1} lignes ; colonnes = {lignes[0] if lignes else '?'}")
    except Exception as e:
        ecrire(f"{c} : illisible ({e})")

# ------------------------------------------------------------------ 7. Neo4j
titre("7. NEO4J")
if not os.environ.get("NEO4J_PASSWORD"):
    ecrire("NEO4J_PASSWORD non defini : partie ignoree.")
else:
    try:
        from neo4j import GraphDatabase
        drv = GraphDatabase.driver("bolt://localhost:7687",
                                   auth=("neo4j", os.environ["NEO4J_PASSWORD"]))

        def q(titre_, req, **p):
            ecrire(f"\n-- {titre_}")
            try:
                with drv.session() as s:
                    for r in s.run(req, **p).data():
                        ecrire("   " + str(r)[:400])
            except Exception as e:
                ecrire(f"   (erreur : {e})")

        q("Noeuds par etiquette", "MATCH (n) UNWIND labels(n) AS l RETURN l, count(*) AS n ORDER BY n DESC")
        q("Relations par type", "MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS n ORDER BY n DESC")
        for etiquette in ["LHDataset", "LHColumn", "LHTable", "LHLakeColumn", "Concept",
                          "LHFile", "LHFormat", "LHDuplicateGroup"]:
            q(f"Proprietes de {etiquette} (nombre de noeuds qui les portent)",
              f"MATCH (n:{etiquette}) UNWIND keys(n) AS k RETURN k, count(*) AS n ORDER BY n DESC")
        q("Concepts", "MATCH (c:Concept) RETURN properties(c) AS c LIMIT 12")
        q("HAS_CONCEPT par type de noeud source",
          "MATCH (a)-[r:HAS_CONCEPT]->(c) RETURN labels(a)[0] AS de, count(*) AS n")
        q("HAS_CONCEPT_LLM par type de noeud source",
          "MATCH (a)-[r:HAS_CONCEPT_LLM]->(c) RETURN labels(a)[0] AS de, count(*) AS n")
        q("Exemples HAS_CONCEPT_LLM",
          "MATCH (a)-[r:HAS_CONCEPT_LLM]->(c) RETURN a.name AS de, properties(r) AS rel, properties(c) AS concept LIMIT 6")
        q("Sensibilite des colonnes du lakehouse (repartition)",
          "MATCH (k:LHLakeColumn) RETURN k.rule_sensitive AS regle, k.llm_sensitive AS llm, "
          "k.sensible_final AS final, k.niveau_final AS niveau, count(*) AS n ORDER BY n DESC LIMIT 25")
        q("Exemples de colonnes avec niveau_final",
          "MATCH (t:LHTable)-[:HAS_COLUMN]->(k:LHLakeColumn) WHERE k.niveau_final IS NOT NULL "
          "RETURN t.name AS t, k.name AS c, k.rule_sensitive AS regle, k.llm_sensitive AS llm, "
          "k.sensible_final AS final, k.niveau_final AS niveau LIMIT 15")
        q("Qualite : tables mesurees", "MATCH (t:LHTable) WHERE t.quality_version IS NOT NULL "
          "RETURN t.quality_version AS version, count(*) AS n, sum(t.date_violations) AS dates")
        q("Exemple de table complete", "MATCH (t:LHTable {name:'synthea.patients'}) RETURN properties(t) AS t")
        q("Exemple de colonne complete", "MATCH (k:LHLakeColumn {name:'SSN'}) RETURN properties(k) AS k LIMIT 1")
        drv.close()
    except Exception as e:
        ecrire(f"Connexion Neo4j impossible : {e}")

with open(SORTIE, "w", encoding="utf-8") as f:
    f.write("\n".join(out) + "\n")
print(f"{SORTIE} ecrit : {len(out)} lignes, {os.path.getsize(SORTIE) // 1024} Ko")
print("Relis-le rapidement avant de l'envoyer : le mot de passe Neo4j est masque, "
      "mais verifie qu'aucun autre secret n'apparait.")
