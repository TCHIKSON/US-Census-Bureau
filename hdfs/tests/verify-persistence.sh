#!/usr/bin/env bash
set -euo pipefail
wait-cluster.sh
expected="$(hdfs dfs -cat /datalake/_tests/persistence.sha256)"
actual="$(hdfs dfs -cat /datalake/_tests/persistence.bin | sha256sum | awk '{print $1}')"
[[ "$expected" == "$actual" ]]
report="$(hdfs fsck /datalake/_tests/persistence.bin -files -blocks -locations 2>&1)"
grep -q 'Live_repl=2' <<< "$report"
printf 'PASS persistence : SHA256=%s ; deux répliques après recréation des conteneurs.\n' "$actual"
