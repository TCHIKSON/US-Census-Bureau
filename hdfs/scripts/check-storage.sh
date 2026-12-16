#!/usr/bin/env bash
set -euo pipefail
wait-cluster.sh
echo '=== État des DataNodes ==='
hdfs dfsadmin -report
echo '=== Octets logiques et espace avec réplication ==='
hdfs dfs -du -s /datalake/bronze/files /datalake/bronze/kafka /datalake/silver /datalake/gold
echo '=== Santé des blocs Bronze ==='
health="$(hdfs fsck /datalake/bronze -files -blocks -locations 2>&1)"
printf '%s\n' "$health"
grep -q 'is HEALTHY' <<< "$health"
if [[ ${1:-} == --require-min-bytes ]]; then
  minimum="${2:-2147483648}"
  [[ "$minimum" =~ ^[0-9]+$ ]] || { echo 'Seuil non numérique.' >&2; exit 2; }
  logical="$(hdfs dfs -du -s /datalake/bronze/files | awk '{print $1}')"
  if (( logical < minimum )); then
    printf 'Volume insuffisant : %s octets originaux, minimum %s.\n' "$logical" "$minimum" >&2
    exit 1
  fi
  printf 'Volume original suffisant : %s octets.\n' "$logical"
elif [[ $# -gt 0 ]]; then
  echo 'Usage: check-storage.sh [--require-min-bytes N]' >&2; exit 2
fi
