# Reprise du projet (25/12/2026)

## Fait
- travail-final fusionnee dans main ; README ajoute.
- Controle global : 22/22.
- run_pipeline.sh : etapes 1, 2, 2b, 4, 5 et controles OK.
- Etape 3 (qualite_v2.py) : corrigee (memoire DuckDB), resultats ecrits dans Neo4j.
- DAG Airflow : valide, 5 taches en succes (execution test_complet_1).
  Demarrage : docker compose --env-file infra/.env -f docker-compose.airflow.yml up -d --build

## Reste a faire
1. Rapport et presentation.

## Colonnes sensibles
- Pas d'encadrant : classement non valide de facon independante (a signaler dans le rapport).

## Attention
- Ne jamais committer infra/.env ni de mot de passe.
- Chaque execution du pipeline ajoute un noeud PipelineRun au graphe.