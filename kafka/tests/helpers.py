"""Outils de test : faux producteur Kafka et générateurs de fichiers Census factices."""

from __future__ import annotations

import csv
import io
import json
import zipfile
from pathlib import Path

PUMS_PERSON_HEADER = ["RT", "SERIALNO", "DIVISION", "SPORDER", "PUMA", "REGION", "STATE", "PWGTP", "AGEP", "WAGP"]


# --------------------------------------------------------------------------- faux Kafka --
class FakeMessage:
    def __init__(self, topic, key, value, headers, partition=0):
        self._t, self._k, self._v, self._h, self._p = topic, key, value, headers, partition

    def topic(self):
        return self._t

    def key(self):
        return self._k

    def value(self):
        return self._v

    def headers(self):
        return self._h

    def partition(self):
        return self._p


class FakeProducer:
    """Imite confluent_kafka.Producer : stocke les messages, appelle les callbacks au flush.

    fail_topics : messages vers ces topics => callback d'erreur (simule un broker en échec)
    buffer_errors : nombre de BufferError à lever avant d'accepter (file locale pleine)
    """

    def __init__(self, fail_topics=(), buffer_errors=0):
        self.messages: list[FakeMessage] = []
        self._pending = []
        self.fail_topics = set(fail_topics)
        self.buffer_errors = buffer_errors
        self.flush_calls = 0

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        if self.buffer_errors > 0:
            self.buffer_errors -= 1
            raise BufferError("queue full")
        msg = FakeMessage(topic, key, value, headers)
        self._pending.append((msg, on_delivery))

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        self.flush_calls += 1
        for msg, cb in self._pending:
            err = "broker down" if msg.topic() in self.fail_topics else None
            if err is None:
                self.messages.append(msg)
            if cb:
                cb(err, msg)
        self._pending.clear()
        return 0

    # aides pour les assertions
    def on(self, topic):
        return [m for m in self.messages if m.topic() == topic]

    def values(self, topic):
        return [json.loads(m.value()) for m in self.on(topic)]


# --------------------------------------------------------------------- fichiers factices --
def pums_rows(n: int, state: str = "50", start: int = 1) -> list[list[str]]:
    rows = []
    for i in range(start, start + n):
        rows.append(["P", f"2023HU{i:07d}", "1", "01", "00100", "1", state, "17", str(20 + i % 60), "" if i % 3 else "35000"])
    return rows


def write_csv(path: Path, header, rows, encoding="utf-8") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding=encoding, newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)
    return path


def write_zip(path: Path, members: dict[str, tuple[list[str], list[list[str]]]], extra: dict[str, bytes] | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, (header, rows) in members.items():
            buf = io.StringIO()
            w = csv.writer(buf, lineterminator="\r\n")
            w.writerow(header)
            w.writerows(rows)
            zf.writestr(name, buf.getvalue().encode("utf-8"))
        for name, data in (extra or {}).items():
            zf.writestr(name, data)
    return path


def pums_source_cfg(root: Path, topic: str = "census.pums.person") -> dict:
    return {
        "topic": topic,
        "dataset": "acs/pums/person",
        "paths": [str(root / "pums" / "*" / "*" / "csv_p*.zip")],
        "format": "zip_csv",
        "member_pattern": "psam_p*.csv",
        "encoding": "utf-8-sig",
        "key_fields": ["SERIALNO"],
        "path_regex": r"pums/(?P<survey_year>\d{4})/(?P<span>[^/]+)/",
        "required_fields": ["SERIALNO", "STATE"],
        "drop_empty": True,
    }
