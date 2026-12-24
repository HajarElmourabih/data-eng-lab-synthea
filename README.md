# Modele d'annotation intelligent oriente graphe pour Data Lakehouse

Projet sur des donnees de sante synthetiques (Synthea).

## Architecture
- MinIO : stockage des fichiers bruts et des tables.
- Spark et Iceberg : tables Silver et Gold.
- Neo4j : graphe des metadonnees, du lignage et des references.
- LLM local (llama3.2) : descriptions, concepts et colonnes sensibles.
- Airflow : orchestration du pipeline Spark.

## Resultats
- Controle global : 22/22.
- 30 tables Iceberg ; graphe de 986 noeuds (hors PipelineRun) et 1475 relations.
- DAG synthea_lakehouse_pipeline : 5 taches en succes (25/12/2026).

## Lancer Airflow
MinIO doit etre demarre.

    docker compose --env-file infra/.env -f docker-compose.airflow.yml up -d --build

Ouvrir http://localhost:8085 et lancer le DAG.
Le DAG ecrit dans lakehouse/silver et lakehouse/warehouse.

## Verifier le projet
Definir NEO4J_PASSWORD, puis :

    uv run --no-project --with boto3 --with neo4j python scripts/verif_globale.py

## Documentation
Voir HANDOVER.md : reconstruction du projet, details des resultats, partie LLM et limites.