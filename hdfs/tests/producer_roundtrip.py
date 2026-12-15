"""Fixture d'intégration : utilise les classes de Kevin sans modifier ses sources."""
import base64
import json
import os
import sys

# Le script est monté dans /opt, le paquet de Kevin est installé dans /app.
sys.path.insert(0, "/app")

if sys.argv[1] == "send":
    from producers.envelope import make_envelope
    from producers.kafka_utils import IngestionProducer

    topic = os.environ["TEST_TOPIC"]
    producer = IngestionProducer.create("kafka:9092", "hdfs-contract-test", "hdfs_integration")
    for i in range(12):
        value = make_envelope(
            source="hdfs_integration", dataset="acs/pums/person",
            record_id=f"hdfs-integration:{i}",
            data={"SERIALNO": f"2023HU{i:07d}", "STATE": "50", "NAME": "Échantillon"},
            origin={"file": "fixture.zip!fixture.csv", "line": i + 1},
        )
        producer.send(topic, value["data"]["SERIALNO"], value)
    producer.flush()
    assert producer.stats()["delivered"] == 12
    print("KEVIN_PRODUCER_SENT=12")
elif sys.argv[1] == "verify":
    rows = [json.loads(line) for line in sys.stdin if line.strip()]
    assert len(rows) == 12, len(rows)
    seen = set()
    partitions = set()
    for row in rows:
        value = json.loads(base64.b64decode(row["value_base64"]))
        key = base64.b64decode(row["key_base64"]).decode()
        headers = {h["key"]: base64.b64decode(h["value_base64"]) for h in row["headers"]}
        assert value["schema_version"] == 1
        assert value["data"]["SERIALNO"] == key
        assert value["data"]["NAME"] == "Échantillon"
        assert headers["source"] == b"hdfs_integration"
        assert headers["content_type"] == b"application/json"
        seen.add(value["record_id"])
        partitions.add(row["partition"])
    assert len(seen) == 12
    assert len(partitions) > 1, partitions
    print(f"PASS kevin-to-hdfs : {len(seen)} enveloppes UTF-8 intactes sur {len(partitions)} partitions.")
else:
    raise SystemExit("send ou verify attendu")
