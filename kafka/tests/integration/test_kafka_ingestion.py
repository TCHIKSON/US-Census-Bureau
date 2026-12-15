"""Tests d'intégration contre un vrai broker Kafka.

Lancement : docker compose --profile test run --rm kafka-tests
Chaque test crée ses propres topics temporaires (census.test.<uuid>.*) et les supprime :
les topics de production ne sont jamais pollués.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid

import pytest

from producers.checkpoint import CheckpointStore
from producers.file_producer import run_file_source
from producers.kafka_utils import (
    DLQ_TOPIC,
    EVENTS_TOPIC,
    IngestionProducer,
    ensure_topics,
    topic_stats,
    wait_for_broker,
)
from producers.settings import load_topics
from tests.helpers import PUMS_PERSON_HEADER, pums_rows, pums_source_cfg, write_zip

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")


@pytest.fixture(scope="module")
def admin():
    from confluent_kafka.admin import AdminClient

    wait_for_broker(BOOTSTRAP, timeout=60)
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


@pytest.fixture
def temp_topics(admin):
    """Fabrique de topics temporaires, supprimés en fin de test."""
    from confluent_kafka.admin import NewTopic

    created: list[str] = []
    run_id = uuid.uuid4().hex[:8]

    def make(suffix: str, partitions: int = 6) -> str:
        name = f"census.test.{run_id}.{suffix}"
        for fut in admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)]).values():
            fut.result()
        created.append(name)
        return name

    yield make
    if created:
        for fut in admin.delete_topics(created).values():
            try:
                fut.result()
            except Exception:
                pass


def consume_all(topic: str, expected: int | None = None, timeout: float = 30.0, from_end_of: dict | None = None):
    """Lit les messages d'un topic depuis le début (ou depuis des offsets donnés)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"test-{uuid.uuid4().hex}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    if from_end_of:
        consumer.assign([TopicPartition(topic, p, off) for p, off in from_end_of.items()])
    else:
        consumer.subscribe([topic])
    out = []
    deadline = time.monotonic() + timeout
    idle_deadline = None
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                if expected is None and out and idle_deadline and time.monotonic() > idle_deadline:
                    break
                if expected is not None and len(out) >= expected:
                    break
                continue
            if msg.error():
                continue
            out.append(msg)
            idle_deadline = time.monotonic() + 3
            if expected is not None and len(out) >= expected:
                break
    finally:
        consumer.close()
    return out


def end_offsets(topic: str) -> dict[int, int]:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "offsets-probe"})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}
    finally:
        c.close()


def real_producer(source: str) -> IngestionProducer:
    return IngestionProducer.create(BOOTSTRAP, "it-tests", source)


# ----------------------------------------------------------------------------------------
def test_declared_topics_exist_with_expected_layout(admin):
    """kafka-init a bien créé tous les topics de topics.yaml (partitions + compaction)."""
    from confluent_kafka.admin import ConfigResource, ResourceType

    cfg = load_topics()
    ensure_topics(BOOTSTRAP, cfg)  # idempotent : un 2e passage ne doit pas échouer
    metadata = admin.list_topics(timeout=10).topics
    for spec in cfg["topics"]:
        assert spec["name"] in metadata, spec["name"]
        assert len(metadata[spec["name"]].partitions) == spec.get("partitions", cfg["defaults"]["partitions"])

    res = ConfigResource(ResourceType.TOPIC, "census.popest.county")
    conf = list(admin.describe_configs([res]).values())[0].result()
    assert conf["cleanup.policy"].value == "compact"


def test_messages_arrive_intact_and_keyed(tmp_path, temp_topics):
    topic = temp_topics("pums")
    write_zip(tmp_path / "raw/pums/2023/5-Year/csv_pvt.zip", {"psam_p50.csv": (PUMS_PERSON_HEADER, pums_rows(500))})
    producer = real_producer("it_pums")
    summary = run_file_source("it_pums", pums_source_cfg(tmp_path / "raw", topic), producer,
                              CheckpointStore(tmp_path / "cp.json"), checkpoint_every=100)
    assert summary["delivered"] >= 500 and summary["failed"] == 0

    msgs = consume_all(topic, expected=500)
    assert len(msgs) == 500
    values = [json.loads(m.value()) for m in msgs]
    assert {v["data"]["SERIALNO"] for v in values} == {f"2023HU{i:07d}" for i in range(1, 501)}
    for m, v in zip(msgs, values):
        assert m.key().decode() == v["data"]["SERIALNO"]
        assert dict(m.headers())["source"] == b"it_pums"
    # même clé => même partition, et les messages sont répartis sur plusieurs partitions
    assert len({m.partition() for m in msgs}) > 1


def test_several_producers_on_several_topics_in_parallel(tmp_path, temp_topics):
    sizes = {"a": 300, "b": 200, "c": 100}
    topics, threads, results = {}, [], {}
    for name, n in sizes.items():
        topics[name] = temp_topics(f"multi-{name}")
        write_zip(tmp_path / name / "pums/2023/5-Year/csv_pus.zip", {"psam_pusa.csv": (PUMS_PERSON_HEADER, pums_rows(n))})

        def job(name=name):
            results[name] = run_file_source(
                f"it_{name}", pums_source_cfg(tmp_path / name, topics[name]), real_producer(f"it_{name}"),
                CheckpointStore(tmp_path / f"cp_{name}.json"), checkpoint_every=50)

        threads.append(threading.Thread(target=job))
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)

    for name, n in sizes.items():
        assert results[name]["failed"] == 0
        assert len(consume_all(topics[name], expected=n)) == n


def test_ingestion_continuity_after_restart(tmp_path, temp_topics):
    """Producteur arrêté en cours de route puis relancé : 1000 lignes, sans trou ni doublon."""
    topic = temp_topics("continuity")
    write_zip(tmp_path / "raw/pums/2023/5-Year/csv_pus.zip", {
        "psam_pusa.csv": (PUMS_PERSON_HEADER, pums_rows(600, start=1)),
        "psam_pusb.csv": (PUMS_PERSON_HEADER, pums_rows(400, start=601)),
    })
    cfg = pums_source_cfg(tmp_path / "raw", topic)
    cp = tmp_path / "cp.json"

    first = run_file_source("it_cont", cfg, real_producer("it_cont"), CheckpointStore(cp),
                            max_records=450, checkpoint_every=100)
    assert first["interrupted"]
    second = run_file_source("it_cont", cfg, real_producer("it_cont"), CheckpointStore(cp), checkpoint_every=100)
    assert not second["interrupted"]

    msgs = consume_all(topic, expected=1000)
    serials = [json.loads(m.value())["data"]["SERIALNO"] for m in msgs]
    assert len(serials) == 1000
    assert set(serials) == {f"2023HU{i:07d}" for i in range(1, 1001)}


def test_rejected_rows_and_lifecycle_events_are_published(tmp_path, temp_topics):
    topic = temp_topics("dlq")
    rows = pums_rows(10)
    rows[4][1] = ""   # SERIALNO manquant
    write_zip(tmp_path / "raw/pums/2023/5-Year/csv_pvt.zip", {"psam_p50.csv": (PUMS_PERSON_HEADER, rows)})
    source = f"it_dlq_{uuid.uuid4().hex[:6]}"
    dlq_start, ev_start = end_offsets(DLQ_TOPIC), end_offsets(EVENTS_TOPIC)

    run_file_source(source, pums_source_cfg(tmp_path / "raw", topic), real_producer(source),
                    CheckpointStore(tmp_path / "cp.json"))

    assert len(consume_all(topic, expected=9)) == 9
    dlq = [json.loads(m.value()) for m in consume_all(DLQ_TOPIC, from_end_of=dlq_start, timeout=15)]
    mine = [d for d in dlq if d["source"] == source]
    assert len(mine) == 1 and mine[0]["origin"]["line"] == 5
    events = [json.loads(m.value()) for m in consume_all(EVENTS_TOPIC, from_end_of=ev_start, timeout=15)]
    assert [e["event"] for e in events if e["source"] == source] == ["unit_started", "unit_completed"]


def test_stats_reports_topics():
    rows = {r["topic"]: r for r in topic_stats(BOOTSTRAP)}
    assert rows["census.pums.person"]["partitions"] == 12
