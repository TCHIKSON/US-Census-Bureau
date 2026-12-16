#!/usr/bin/env bash
set -euo pipefail
if [[ $# -lt 3 || $# -gt 4 ]]; then
  echo 'Usage: upload-bronze.sh FICHIER DATASET FORMAT [SOURCE=census]' >&2
  exit 2
fi
file="$1"; dataset="$2"; format="$3"; source_name="${4:-census}"
[[ -f "$file" ]] || { echo "Fichier absent : $file" >&2; exit 2; }
for value in "$dataset" "$format" "$source_name"; do
  [[ "$value" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || { echo 'Identifiant de partition invalide.' >&2; exit 2; }
done
name="$(basename -- "$file")"
[[ "$name" != *$'\n'* && "$name" != *$'\t'* ]] || { echo 'Nom avec tabulation ou retour ligne refusé.' >&2; exit 2; }
day="$(date -u +%F)"
base="/datalake/bronze/files/source=$source_name/dataset=$dataset/ingestion_date=$day/format=$format"
target="$base/$name"
checksum="$(sha256sum -- "$file" | awk '{print $1}')"
bytes="$(stat -c %s -- "$file")"
local_manifest="$(mktemp)"
staging="/datalake/bronze/_staging/upload-$(cat /proc/sys/kernel/random/uuid)"
cleanup() { rm -f -- "$local_manifest"; hdfs dfs -rm -f "$staging" >/dev/null 2>&1 || true; }
trap cleanup EXIT
hdfs dfs -mkdir -p "$base" /datalake/bronze/_staging
if hdfs dfs -test -e "$target"; then
  actual="$(hdfs dfs -cat "$target" | sha256sum | awk '{print $1}')"
  [[ "$actual" == "$checksum" ]] || { echo "Conflit : original existant différent, écrasement refusé : $target" >&2; exit 1; }
  echo "Déjà présent, intégrité vérifiée : $target"
else
  hdfs dfs -put "$file" "$staging"
  actual="$(hdfs dfs -cat "$staging" | sha256sum | awk '{print $1}')"
  [[ "$actual" == "$checksum" ]] || { echo 'Échec du contrôle SHA-256.' >&2; exit 1; }
  hdfs dfs -mv "$staging" "$target"
  echo "Original sauvegardé : $target"
fi
manifest_dir="/datalake/bronze/_manifests/source=$source_name/dataset=$dataset"
hdfs dfs -mkdir -p "$manifest_dir"
printf 'sha256\tbytes\thdfs_path\tingested_at_utc\n%s\t%s\t%s\t%s\n' \
  "$checksum" "$bytes" "$target" "$(date -u +%FT%TZ)" > "$local_manifest"
if ! hdfs dfs -test -e "$manifest_dir/$checksum.tsv"; then
  hdfs dfs -put "$local_manifest" "$manifest_dir/$checksum.tsv"
fi
printf 'SHA256=%s BYTES=%s\n' "$checksum" "$bytes"
