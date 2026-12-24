# Projet : modele d'annotation intelligent oriente graphe pour Data Lakehouse

## Etat final
- Lakehouse : 30 tables Iceberg dans MinIO (23 Silver, 6 Gold, 1 table de demonstration demo.versions).
  Comptages Bronze = Silver : 0 ecart sur 19 controles. Controle global : 22/22.
- Corrections : Gold DNA, 4 tables FHIR aplaties (Patient, Condition, Observation, Encounter),
  ZIP corrige en texte (patients, payers), versionnement Iceberg demontre sur demo.versions.
- Catalogue : data/metadata/synthea_metadata.json (38 jeux du brut) et schemas_lakehouse.csv (30 tables, 241 colonnes).
- Graphe Neo4j : 986 noeuds, 1475 relations (data/graph_full.json).
  Brut : LHDataset 38, LHColumn 429, LHFile 235, LHFormat 4, LHDuplicateGroup 4.
  Lakehouse : LHTable 29, LHLakeColumn 239, Concept 8.
  Relations : 45 DISCOVERED_REFERENCE (rappel 20/22, precision 20/20), DERIVED_FROM (lignage brut -> Silver -> Gold),
  33 REFERENCES_TABLE (32 paires, toutes retrouvees par redecouverte sur Silver ; en plus fhir_patient -> patients), HAS_CONCEPT (regle), HAS_CONCEPT_LLM (llama3.2).

## Partie LLM (llama3.2 local, noms de tables et colonnes seulement)
- Descriptions : 29 tables, 3 corrigees a la main (llm_corrige = manuel). 27/29 commencent par deux formules
  identiques. Origine exacte du script non etablie.
- Concepts (liste fermee de 8) : accord regle/LLM 22/29 (76 %), accord et non precision.
  Verdicts : 4 llm_faux (encounters, organizations, providers, patients), 3 ambigu (supplies, fhir_resources, gold.fhir_par_type).
  patients : concept LLM obtenu au 3e essai cible (concepts_llm_patients.py) = Donnees brutes FHIR (verdict llm_faux).
- Colonnes sensibles (239), colonnes_llm.py (oui/non, 83 marquages) et colonnes_llm_v2.py (4 niveaux) :
  v2 : 63 marquages direct ou quasi, 5 reponses invalides sur 239.
  Reference provisoire (regle de noms) : rappel 28/32 (88 %), precision 28/63 (44 %).
  Reference revisee (11 colonnes corrigees apres avoir vu les resultats) : rappel 37/41 (90 %), precision 37/63 (59 %).
  Variante : en excluant les cles de jointure du denominateur, precision 37/50 (74 %).
  Proprietes : niveau (provisoire), niveau_revu, llm_niveau, sensible_final, niveau_final.
- Reserves : reference non validee par l'encadrant, revision par une seule personne apres coup,
  niveau direct sous-estime (nom, prenom, permis, passeport classes quasi), modele de 3 milliards de parametres.

## Limites
- Echantillon reduit (60 FHIR, 10 DICOM), donnees synthetiques tres propres.
- FHIR aplati sur 4 types sur 20 ; fhir_encounter.type_text vide ; dates FHIR en texte.
- Relations decouvertes sur le brut puis verifiees sur Silver (verifier_liens_silver.py : 32/32 retrouvees).
- Completude = comptage des null seulement.
- DAG Airflow valide le 25/12/2026 ; run_all.sh jamais execute de bout en bout.
- export_lakehouse/ contient d'anciens Parquet de patients et payers (avant correction du ZIP) :
  le fichier courant est celui dont ZIP est VARCHAR, sinon patients apparait en double (7078 lignes au lieu de 3539).

## Recreer le projet
1. MinIO (Docker), buckets landing et lakehouse.
2. Bronze : zip Drive ou scripts/transfer_synthea_to_minio.py.
3. Silver et Gold : uv run --no-project --with boto3 python scripts/lakehouse_io.py import
4. Graphe : export NEO4J_PASSWORD='...' puis scripts/import_graph_full.py (986 noeuds, 1475 relations).
5. LLM (optionnel) : ollama pull llama3.2 ; annoter_llm.py, concepts_llm.py, colonnes_llm_v2.py.
6. Controle : scripts/verif_globale.py.

## Pieges
- Ollama : num_ctx 1024 ; sans exemple ou format impose, llama3.2 repond {}.
- Disque presque plein : verifier l'espace avant Spark ou Ollama.
- Ne jamais mettre infra/.env ni le mot de passe Neo4j dans un fichier du depot.

## Qualite v2 (scripts/qualite_v2.py, mesuree sur les Parquet Silver)
- 22 tables mesurees (supplies vide). patients et payers : seul le Parquet courant (ZIP en texte) est lu.
- Proprietes : distinct_count, duplicate_values, unique_all, negative_values (colonnes), date_violations, quality_version (tables).
- Dates incoherentes : 70 (medications, STOP < START), confirmees sur Silver comme sur le brut.
- Valeurs negatives : 0 dans les colonnes de couts detectees par nom (COST, COVERAGE, EXPENSES, INCOME, QUANTITY, AMOUNT).
- Limites : detection par nom de colonne ; dates en texte ignorees (devices, FHIR) ; sur payers (10 lignes) presque toutes les colonnes sortent uniques, seul Id est une vraie cle.

## Notes des 38 descriptions (relues, une seule personne)
- v1 (exemple medical) : oui=30 partiel=7 non=1 (79 %). v2 (exemple boutique) : oui=25 partiel=10 non=3 (66 %).
- Relecture limitee aux lignes non "oui" ; notes fondees sur les noms de colonnes, pas sur les valeurs.
