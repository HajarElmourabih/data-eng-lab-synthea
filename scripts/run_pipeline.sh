#!/bin/bash
# Orchestrateur leger : synchronisation Iceberg/Neo4j, mesures de qualite, controles, journal et noeud PipelineRun.
# Usage : export NEO4J_PASSWORD='...' puis bash scripts/run_pipeline.sh
# Ne lance ni Spark ni le LLM (lourds) ; ils restent des etapes manuelles.
set -u
cd "$(dirname "$0")/.."
if [ -z "${NEO4J_PASSWORD:-}" ]; then echo "NEO4J_PASSWORD non defini"; exit 1; fi
PY="${PY:-uv run --no-project --with neo4j --with duckdb --with boto3 python}"
mkdir -p logs
RUN_ID=$(date +%Y%m%d-%H%M%S)
LOG="logs/pipeline_${RUN_ID}.log"
ERREURS=0

# etape "nom" commande... : lance la commande, note le resultat, continue meme en cas d'echec
etape() {
  local nom="$1"; shift
  echo "=== $nom" | tee -a "$LOG"
  "$@" >> "$LOG" 2>&1
  local code=$?
  if [ "$code" -ne 0 ]; then
    echo "    ECHEC (code $code), voir $LOG" | tee -a "$LOG"
    ERREURS=$((ERREURS + 1))
  else
    echo "    OK" | tee -a "$LOG"
  fi
}

etape "1. Synchronisation Iceberg / Neo4j" $PY scripts/synchro_iceberg_neo4j.py --appliquer
OBSOLETES=$(grep -c " OBSOLETE" "$LOG")
etape "2. Valeurs manquantes"              $PY scripts/qualite_lakehouse.py
etape "2b. Correctif patients/payers"      $PY scripts/qualite_fix_zip.py
etape "3. Unicite, dates, negatifs"        $PY scripts/qualite_v2.py --appliquer
etape "4. Chaines vides"                   $PY scripts/qualite_vides.py --appliquer
etape "5. Valeurs de remplissage (N/A)"    $PY scripts/qualite_na.py --appliquer
etape "6. Controles Bronze/Silver/graphe"  bash scripts/run_verif.sh
if grep -q "ECART\|Traceback" "$LOG"; then
  echo "    ATTENTION : le journal contient ECART ou Traceback" | tee -a "$LOG"
  ERREURS=$((ERREURS + 1))
fi

if [ "$ERREURS" -eq 0 ]; then STATUT="succes"; else STATUT="echec"; fi
echo "=== Resultat : $STATUT ($ERREURS erreur(s), $OBSOLETES table(s) obsolete(s) detectee(s) a l'etape 1)" | tee -a "$LOG"
$PY scripts/enregistrer_run.py "$RUN_ID" "$STATUT" "$ERREURS" "$LOG" 2>&1 | tail -3
[ "$ERREURS" -eq 0 ]
