#!/usr/bin/env bash
# Verifie que le cluster execute reellement les jobs : Workers enregistres, job soumis
# au Master, resultat ecrit dans HDFS. A lancer depuis la racine du projet.
set -e
UI="http://localhost:${SPARK_MASTER_UI_PORT:-8089}"

echo "== Workers enregistres sur le Master =="
curl -s "$UI/json/" | python3 -c "import sys,json;d=json.load(sys.stdin);print('workers:',len(d['workers']),'| cores:',d['cores']);assert len(d['workers'])>=2,'moins de 2 workers'"

echo "== Soumission du job d'agregation au Master =="
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --py-files /opt/jobs/common.py /opt/jobs/aggregate_inequality.py

echo "== Resultat Gold dans HDFS =="
docker compose exec -T namenode hdfs dfs -ls /datalake/gold/inegalites_par_etat
echo "test_cluster OK"
