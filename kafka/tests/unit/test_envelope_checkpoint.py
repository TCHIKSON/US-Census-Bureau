import json

import pytest

from producers.checkpoint import CheckpointStore
from producers.envelope import (
    InvalidRecord,
    build_key,
    check_required,
    clean_record,
    headers_for,
    make_envelope,
    serialize,
)
from producers.kafka_utils import RateLimiter


# ------------------------------------------------------------------------ enveloppe ----
def test_build_key_concatenates_fields():
    assert build_key({"STATE": "06", "COUNTY": "037"}, ["STATE", "COUNTY"]) == "06037"
    assert build_key({"a": "1", "b": "2"}, ["a", "b"], sep=":") == "1:2"


@pytest.mark.parametrize("record", [{}, {"SERIALNO": ""}, {"SERIALNO": "   "}, {"SERIALNO": None}])
def test_build_key_rejects_missing_values(record):
    with pytest.raises(InvalidRecord):
        build_key(record, ["SERIALNO"])


def test_check_required_lists_all_missing_fields():
    with pytest.raises(InvalidRecord, match="SERIALNO, STATE"):
        check_required({"SERIALNO": "", "AGEP": "3"}, ["SERIALNO", "STATE"])


def test_clean_record_drops_only_empty_values():
    rec = {"A": "1", "B": "", "C": "0"}
    assert clean_record(rec, drop_empty=True) == {"A": "1", "C": "0"}
    assert clean_record(rec, drop_empty=False) == rec


def test_envelope_is_valid_utf8_json():
    env = make_envelope(source="popest", dataset="popest", record_id="r1",
                        data={"CTYNAME": "Doña Ana"}, origin={"line": 3})
    decoded = json.loads(serialize(env).decode("utf-8"))
    assert decoded["schema_version"] == 1
    assert decoded["data"]["CTYNAME"] == "Doña Ana"
    assert decoded["origin"] == {"line": 3}
    assert decoded["ingested_at"].endswith("Z")
    assert dict(headers_for("popest"))["source"] == b"popest"


# ----------------------------------------------------------------------- checkpoints ----
def test_checkpoint_persists_across_instances(tmp_path):
    path = tmp_path / "state" / "cp.json"
    CheckpointStore(path).update("file!a.csv", rows_done=42, completed=False)
    assert CheckpointStore(path).get("file!a.csv") == {"rows_done": 42, "completed": False}
    assert not list(path.parent.glob("*.tmp"))  # écriture atomique : pas de résidu


def test_checkpoint_get_returns_a_copy(tmp_path):
    store = CheckpointStore(tmp_path / "cp.json")
    store.update("eits:marts", fingerprints={"k": "1"})
    store.get("eits:marts")["fingerprints"]["k2"] = "2"   # modification locale...
    assert CheckpointStore(tmp_path / "cp.json").get("eits:marts") == {"fingerprints": {"k": "1"}}
    assert store.get("eits:marts") == {"fingerprints": {"k": "1"}}  # ...sans effet sur l'état


def test_corrupt_checkpoint_is_set_aside(tmp_path):
    path = tmp_path / "cp.json"
    path.write_text("{not json", encoding="utf-8")
    store = CheckpointStore(path)
    assert store.all() == {}
    assert (tmp_path / "cp.corrupt").exists()


def test_checkpoint_reset(tmp_path):
    store = CheckpointStore(tmp_path / "cp.json")
    store.update("a", rows_done=1)
    store.update("b", rows_done=2)
    store.reset("a")
    assert store.all() == {"b": {"rows_done": 2}}
    store.reset()
    assert CheckpointStore(tmp_path / "cp.json").all() == {}


# ----------------------------------------------------------------------- débit ----------
def test_rate_limiter_paces_messages():
    now = [0.0]
    slept = []

    def sleep(d):
        slept.append(d)
        now[0] += d

    limiter = RateLimiter(10, clock=lambda: now[0], sleep=sleep)
    for _ in range(5):
        limiter.wait()
    assert now[0] == pytest.approx(0.5)     # 5 messages à 10 msg/s = 0,5 s
    RateLimiter(0, clock=lambda: 0, sleep=sleep).wait()  # 0 = illimité, pas d'attente
    assert len(slept) == 5
