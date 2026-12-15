#!/usr/bin/env bash
set -euo pipefail
wait-cluster.sh
file="$(mktemp)"
trap 'rm -f -- "$file"' EXIT
path="/datalake/_tests/replication-$(cat /proc/sys/kernel/random/uuid).bin"
dd if=/dev/urandom of="$file" bs=1048576 count=2 status=none
hdfs dfs -put "$file" "$path"
hdfs dfs -setrep -w 2 "$path"
[[ "$(hdfs dfs -stat '%r' "$path")" == 2 ]]
report="$(hdfs fsck "$path" -files -blocks -locations 2>&1)"
printf '%s\n' "$report"
grep -q 'Live_repl=2' <<< "$report"
grep -q 'is HEALTHY' <<< "$report"
echo 'PASS replication : cible 2 et deux répliques réellement vivantes.'
