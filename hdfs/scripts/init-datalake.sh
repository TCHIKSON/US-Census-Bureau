#!/usr/bin/env bash
set -euo pipefail
wait-cluster.sh
hdfs dfs -mkdir -p /datalake/bronze/files /datalake/bronze/kafka \
  /datalake/bronze/_manifests /datalake/bronze/_staging \
  /datalake/silver /datalake/gold /datalake/checkpoints /datalake/_tests /tmp /spark-logs
hdfs dfs -chmod 1777 /tmp /spark-logs
hdfs dfs -chmod -R 775 /datalake
echo 'Bronze, Silver, Gold, checkpoints et espaces de tests disponibles.'
hdfs dfs -ls /datalake
