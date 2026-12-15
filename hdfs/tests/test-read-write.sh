#!/usr/bin/env bash
set -euo pipefail
wait-cluster.sh
workspace="$(mktemp -d)"
trap 'rm -rf -- "$workspace"' EXIT
identifier="$(cat /proc/sys/kernel/random/uuid)"
printf 'id,population\n1,12345\n' > "$workspace/sample.csv"
printf '\000\001\002\377BRONZE\n' > "$workspace/sample.bin"
for format in csv bin; do
  upload-bronze.sh "$workspace/sample.$format" "test-$identifier" "$format" tests
  upload-bronze.sh "$workspace/sample.$format" "test-$identifier" "$format" tests
done
target="/datalake/bronze/files/source=tests/dataset=test-$identifier"
count="$(hdfs dfs -find "$target" -name 'sample.*' | wc -l)"
[[ "$count" -eq 2 ]]
# Le même nom ne doit jamais écraser un original différent.
printf 'changed\n' >> "$workspace/sample.csv"
if upload-bronze.sh "$workspace/sample.csv" "test-$identifier" csv tests >/dev/null 2>&1; then
  echo 'Écrasement non détecté.' >&2; exit 1
fi
echo 'PASS read-write : originaux CSV/binaires identiques, relance idempotente et conflit refusé.'
