"""Vérifie les vrais originaux téléchargés et les messages Census dans HDFS."""
import base64
import hashlib
import json
from pathlib import Path
import time

import requests

BASE = "http://namenode:9870/webhdfs/v1"


def get(path, operation, stream=False):
    response = requests.get(BASE + path, params={"op": operation, "user.name": "hadoop"}, timeout=30, stream=stream)
    response.raise_for_status()
    return response


def files(path):
    response = requests.get(BASE + path, params={"op": "LISTSTATUS", "user.name": "hadoop"}, timeout=30)
    if response.status_code == 404:
        return []
    response.raise_for_status()
    result = []
    for item in response.json()["FileStatuses"]["FileStatus"]:
        name = path + "/" + item["pathSuffix"]
        result.extend(files(name) if item["type"] == "DIRECTORY" else [name])
    return result


def main():
    sources = [p for p in Path("/data/raw").rglob("*") if p.is_file()
               and p.name != "_SUCCESS" and not p.name.startswith(".")
               and not p.name.endswith((".part", ".tmp"))]
    local_hashes = {}
    for source in sources:
        sha = hashlib.sha256()
        with source.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                sha.update(block)
        local_hashes[str(source.relative_to("/data/raw"))] = (sha.hexdigest(), source.stat().st_size)
    deadline = time.monotonic() + 180
    while True:
        try:
            metadata = [get(path, "OPEN").json() for path in files("/datalake/bronze/_manifests/source=census") if path.endswith(".json")]
            by_key = {(m["relative_path"], m["sha256"]): m for m in metadata}
            for relative, (expected, size) in local_hashes.items():
                record = by_key[(relative, expected)]
                assert record["bytes"] == size
                sha = hashlib.sha256()
                with get(record["hdfs_path"], "OPEN", stream=True) as response:
                    for block in response.iter_content(1024 * 1024):
                        sha.update(block)
                assert sha.hexdigest() == expected, relative
                assert get(record["hdfs_path"], "GETFILESTATUS").json()["FileStatus"]["replication"] == 2
            break
        except (KeyError, requests.RequestException) as error:
            if time.monotonic() > deadline:
                raise
            print("En attente de l'archivage complet :", type(error).__name__, flush=True)
            time.sleep(3)

    business = [k for k in local_hashes if k != "_manifest.tsv"]
    report = {"census_original_files": len(business), "census_original_bytes": sum(local_hashes[k][1] for k in business),
              "source_manifests": int("_manifest.tsv" in local_hashes), "sha256_all_originals": "passed", "replication": 2}
    expected_sources = {"pums_person", "pums_housing", "popest_county", "cbp_county"}
    while True:
        counts = {}
        for path in files("/datalake/bronze/kafka"):
            if not path.endswith(".jsonl"):
                continue
            for line in get(path, "OPEN").text.splitlines():
                envelope = json.loads(line)
                value = json.loads(base64.b64decode(envelope["value_base64"]))
                if value.get("event_type") == "record" and value.get("source") in expected_sources:
                    counts.setdefault(value["source"], set()).add(value["record_id"])
        if all(len(counts.get(source, ())) >= 25 for source in expected_sources):
            break
        if time.monotonic() > deadline:
            raise AssertionError({source: len(values) for source, values in counts.items()})
        time.sleep(3)
    report["real_census_records_in_hdfs"] = {source: len(counts[source]) for source in sorted(counts)}
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
