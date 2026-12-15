import json
import os
import threading

import pytest

from producers.checkpoint import CheckpointStore
from producers.file_producer import run_file_source
from producers.kafka_utils import DLQ_TOPIC, EVENTS_TOPIC, DeliveryError, IngestionProducer
from tests.helpers import PUMS_PERSON_HEADER, FakeProducer, pums_rows, pums_source_cfg, write_csv, write_zip

TOPIC = "census.pums.person"


def run(cfg, producer, store, **kw):
    return run_file_source("pums_person", cfg, producer, store, **kw)


def test_all_rows_are_published_with_key_and_metadata(tmp_path, pums_zip, fake_kafka, ingestion):
    store = CheckpointStore(tmp_path / "cp.json")
    summary = run(pums_source_cfg(tmp_path / "raw"), ingestion, store)

    values = fake_kafka.values(TOPIC)
    assert summary["read"] == 50 and len(values) == 50
    msg = fake_kafka.on(TOPIC)[0]
    assert msg.key() == b"2023HU0000001"                       # clé de partitionnement = SERIALNO
    first = values[0]
    assert first["origin"]["survey_year"] == "2023" and first["origin"]["span"] == "5-Year"
    assert first["origin"]["line"] == 1
    assert "WAGP" not in first["data"]                         # champ vide supprimé (drop_empty)
    assert values[2]["data"]["WAGP"] == "35000"
    assert len({v["record_id"] for v in values}) == 50         # identifiants uniques
    events = [e["event"] for e in fake_kafka.values(EVENTS_TOPIC)]
    assert events == ["unit_started", "unit_completed", "unit_started", "unit_completed"]


def test_invalid_rows_go_to_dlq_and_ingestion_continues(tmp_path, fake_kafka, ingestion):
    rows = pums_rows(5)
    rows[1][6] = ""                    # STATE manquant (champ obligatoire)
    rows[3] = rows[3][:4]              # ligne tronquée
    write_zip(tmp_path / "raw/pums/2023/5-Year/csv_pvt.zip", {"psam_p50.csv": (PUMS_PERSON_HEADER, rows)})

    summary = run(pums_source_cfg(tmp_path / "raw"), ingestion, CheckpointStore(tmp_path / "cp.json"))

    assert len(fake_kafka.on(TOPIC)) == 3
    dlq = fake_kafka.values(DLQ_TOPIC)
    assert summary["dlq"] == 2 and len(dlq) == 2
    reasons = sorted(d["data"]["reason"] for d in dlq)
    assert "STATE" in reasons[1] and "colonnes" in reasons[0]
    assert {d["origin"]["line"] for d in dlq} == {2, 4}


def test_restart_resumes_without_loss_or_duplicates(tmp_path, pums_zip):
    """Continuité : arrêt après 23 lignes, redémarrage => exactement les 50 lignes au total."""
    cfg = pums_source_cfg(tmp_path / "raw")
    cp = tmp_path / "cp.json"

    k1 = FakeProducer()
    s1 = run(cfg, IngestionProducer(k1, "pums_person"), CheckpointStore(cp), max_records=23, checkpoint_every=5)
    assert s1["interrupted"] and len(k1.on(TOPIC)) == 23

    k2 = FakeProducer()  # nouveau processus : nouvel objet, seul le fichier de checkpoint subsiste
    s2 = run(cfg, IngestionProducer(k2, "pums_person"), CheckpointStore(cp), checkpoint_every=5)
    assert not s2["interrupted"] and len(k2.on(TOPIC)) == 27

    ids = [v["record_id"] for v in k1.values(TOPIC) + k2.values(TOPIC)]
    assert len(ids) == len(set(ids)) == 50

    k3 = FakeProducer()  # troisième passage : tout est déjà ingéré
    run(cfg, IngestionProducer(k3, "pums_person"), CheckpointStore(cp))
    assert k3.on(TOPIC) == []


def test_modified_file_is_reingested_from_start(tmp_path, pums_zip):
    cfg = pums_source_cfg(tmp_path / "raw")
    cp = tmp_path / "cp.json"
    run(cfg, IngestionProducer(FakeProducer(), "p"), CheckpointStore(cp))

    write_zip(pums_zip, {"psam_pusa.csv": (PUMS_PERSON_HEADER, pums_rows(7))})
    os.utime(pums_zip, (1, 1))         # garantit une empreinte différente
    k = FakeProducer()
    run(cfg, IngestionProducer(k, "p"), CheckpointStore(cp))
    assert len(k.on(TOPIC)) == 7


def test_delivery_failure_does_not_advance_checkpoint(tmp_path, pums_zip):
    cfg = pums_source_cfg(tmp_path / "raw")
    store = CheckpointStore(tmp_path / "cp.json")
    failing = IngestionProducer(FakeProducer(fail_topics={TOPIC}), "pums_person")
    with pytest.raises(DeliveryError):
        run(cfg, failing, store, checkpoint_every=10)
    assert all(not v.get("rows_done") for v in store.all().values())
    assert failing.stats()["failed"] == 10


def test_full_local_queue_is_retried(tmp_path, pums_zip):
    k = FakeProducer(buffer_errors=3)
    run(pums_source_cfg(tmp_path / "raw"), IngestionProducer(k, "p"), CheckpointStore(tmp_path / "cp.json"))
    assert len(k.on(TOPIC)) == 50


def test_stop_event_flushes_and_checkpoints(tmp_path, pums_zip):
    stop = threading.Event()
    stop.set()
    store = CheckpointStore(tmp_path / "cp.json")
    summary = run(pums_source_cfg(tmp_path / "raw"), IngestionProducer(FakeProducer(), "p"), store, stop_event=stop)
    assert summary["interrupted"] and summary["read"] == 0


def test_no_files_is_a_warning_not_a_crash(tmp_path, ingestion):
    summary = run(pums_source_cfg(tmp_path / "nothing"), ingestion, CheckpointStore(tmp_path / "cp.json"))
    assert summary["units"] == 0


def test_plain_latin1_csv_source(tmp_path, fake_kafka, ingestion):
    write_csv(tmp_path / "popest/co-est.csv", ["STATE", "COUNTY", "CTYNAME", "POPESTIMATE2024"],
              [["35", "013", "Doña Ana County", "227000"], ["06", "037", "Los Angeles County", "9663345"]], "latin-1")
    cfg = {"topic": "census.popest.county", "paths": [str(tmp_path / "popest/*.csv")], "format": "csv",
           "encoding": "latin-1", "key_fields": ["STATE", "COUNTY"], "required_fields": ["STATE", "COUNTY"]}
    run_file_source("popest_county", cfg, ingestion, CheckpointStore(tmp_path / "cp.json"))
    msgs = fake_kafka.on("census.popest.county")
    assert [m.key() for m in msgs] == [b"35013", b"06037"]
    assert json.loads(msgs[0].value())["data"]["CTYNAME"] == "Doña Ana County"
