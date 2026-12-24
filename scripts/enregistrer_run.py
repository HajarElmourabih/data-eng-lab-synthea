"""Enregistre une execution du pipeline dans le graphe (noeud PipelineRun, identifiant unique).

Usage (appele par run_pipeline.sh) :
    python scripts/enregistrer_run.py <id_execution> <statut> <nb_erreurs> <fichier_journal>
"""
import os
import sys
from neo4j import GraphDatabase

run_id, statut, erreurs, journal = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
d = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with d.session() as s:
    noeuds = s.run("MATCH (n) RETURN count(n) AS n").single()["n"]
    relations = s.run("MATCH ()-[r]->() RETURN count(r) AS n").single()["n"]
    tables = s.run("MATCH (t:LHTable) RETURN count(t) AS n").single()["n"]
    obsoletes = s.run("MATCH (t:LHTable) WHERE t.sync_status = 'obsolete' RETURN count(t) AS n").single()["n"]
    s.run("MERGE (v:PipelineRun {id:$id}) SET v.statut=$st, v.erreurs=$er, v.journal=$j, "
          "v.nb_noeuds=$nn, v.nb_relations=$nr, v.nb_tables=$nt, v.tables_obsoletes=$ob, "
          "v.date=datetime(), v.modele='llama3.2:latest'",
          id=run_id, st=statut, er=erreurs, j=journal, nn=noeuds, nr=relations, nt=tables, ob=obsoletes).consume()
d.close()
print(f"PipelineRun {run_id} : {statut}, {erreurs} erreur(s), {noeuds} noeuds, {relations} relations, "
      f"{obsoletes} table(s) obsolete(s)")
