#!/usr/bin/env bash
# Tests de la brique Spark (Personne 3).
# Prerequis : stack demarree (docker compose up -d --build) et pipeline batch execute
# (docker compose --profile spark-batch run --rm spark-pipeline).
set -e
cd "$(dirname "$0")/../.."

echo "########## 1) Unitaire : transformations Silver (local, sans infra) ##########"
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master "local[2]" \
  --py-files /opt/jobs/common.py /opt/tests/test_silver.py

echo "########## 1b) Unitaire : correction d'inflation ADJINC/ADJHSG (local) ##########"
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master "local[2]" \
  --py-files /opt/jobs/common.py /opt/tests/test_inflation.py

echo "########## 1c) Unitaire : cardinalite de la jointure, pas de fan-out (local) ##########"
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master "local[2]" \
  --py-files /opt/jobs/common.py /opt/tests/test_join_cardinality.py

echo "########## 2) Integration : job soumis au Master, execute par les Workers ##########"
bash spark/tests/test_cluster.sh

echo "########## 3) Volume > RAM : executors a memoire reduite ##########"
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --conf spark.executor.memory=512m --py-files /opt/jobs/common.py /opt/tests/test_volume_over_ram.py

echo "Tous les tests Personne 3 sont passes."
