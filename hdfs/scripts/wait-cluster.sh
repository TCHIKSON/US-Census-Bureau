#!/usr/bin/env bash
set -euo pipefail
expected="${EXPECTED_DATANODES:-2}"
for attempt in $(seq 1 60); do
  report="$(timeout 12 hdfs dfsadmin -report 2>/dev/null || true)"
  live="$(awk '/^Live datanodes/ {gsub(/[^0-9]/,"",$3); print $3}' <<< "$report")"
  if [[ "${live:-0}" -ge "$expected" ]] && hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'OFF'; then
    printf 'HDFS prêt : %s DataNodes vivants, safe mode OFF.\n' "$live"
    exit 0
  fi
  sleep 2
done
echo 'HDFS non prêt : vérifier les journaux NameNode et DataNodes.' >&2
exit 1
