#!/usr/bin/env bash
set -euo pipefail
wait-cluster.sh
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/raw/pums/2023" "$work/raw/geo" "$work/raw/api/acs5/2023"
printf 'SERIALNO,STATE\n2023HU001,50\n' > "$work/raw/pums/2023/sample.csv"
printf '\000\001\002\377ORIGINAL\n' > "$work/raw/geo/sample.bin"
printf '{"population":20}\n' > "$work/raw/api/acs5/2023/county.json"
printf 'incomplete' > "$work/raw/pums/2023/download.zip.part"
root="/datalake/_tests/raw-sync-$(cat /proc/sys/kernel/random/uuid)"
export RAW_DIR="$work/raw" RAW_SYNC_STATE="$work/state/sync.properties" RAW_SYNC_ONCE=true HDFS_LAKE_ROOT="$root"
classpath="/opt/project/kafka-sink.jar:/opt/project/lib/*:$(hadoop classpath --glob)"
java -Xmx256m -cp "$classpath" org.census.hdfs.RawFilesArchiver
for name in sample.csv sample.bin county.json; do
  target="$(hdfs dfs -find "$root/bronze/files" -name "$name")"
  case "$name" in
    sample.csv) local_file="$work/raw/pums/2023/sample.csv" ;;
    sample.bin) local_file="$work/raw/geo/sample.bin" ;;
    county.json) local_file="$work/raw/api/acs5/2023/county.json" ;;
  esac
  [[ "$(sha256sum "$local_file" | awk '{print $1}')" == "$(hdfs dfs -cat "$target" | sha256sum | awk '{print $1}')" ]]
done
[[ -z "$(hdfs dfs -find "$root/bronze/files" -name '*.part')" ]]
again="$(java -Xmx256m -cp "$classpath" org.census.hdfs.RawFilesArchiver)"
grep -q 'scanned=3 archived=0 errors=0' <<< "$again"
# Une réponse API remplacée doit créer une nouvelle version sans perdre l'ancienne.
printf '{"population":21}\n' > "$work/raw/api/acs5/2023/county.json"
java -Xmx256m -cp "$classpath" org.census.hdfs.RawFilesArchiver
[[ "$(hdfs dfs -find "$root/bronze/files" -name county.json | wc -l)" -eq 2 ]]
echo 'PASS raw-sync : CSV/binaire/JSON intacts, partiels ignorés, reprise idempotente et versions API conservées.'
