# Reprise du projet (24/12/2026)

## Fait
- Controle global : 22/22.
- run_pipeline.sh : etapes 1, 2, 2b, 4, 5 et controles OK.

## Reste a faire
1. Etape 3 (qualite_v2.py) : echec par manque de memoire (DuckDB). Relancer sur une machine avec de la place.
2. DAG Airflow : present mais non valide (spark-submit absent du conteneur, scripts non montes).
3. Fusionner travail-final dans main.
4. README, rapport, presentation.
5. Faire valider les colonnes sensibles par l'encadrant.

## Attention
- Ne jamais committer infra/.env ni de mot de passe.
- Chaque execution du pipeline ajoute un noeud PipelineRun au graphe.
