#!/usr/bin/env bash
set -euo pipefail
wait-cluster.sh
hdfs dfs -mkdir -p /datalake/_tests
printf 'persistent-CSV-and-binary-HDFS\000\001\377\n' | hdfs dfs -put -f - /datalake/_tests/persistence.bin
hdfs dfs -setrep -w 2 /datalake/_tests/persistence.bin
sha="$(hdfs dfs -cat /datalake/_tests/persistence.bin | sha256sum | awk '{print $1}')"
printf '%s\n' "$sha" | hdfs dfs -put -f - /datalake/_tests/persistence.sha256
echo "PERSISTENCE_PREPARED_SHA256=$sha"
