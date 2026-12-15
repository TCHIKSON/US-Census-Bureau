"""Format commun des messages publiés dans Kafka.

Chaque message a :
  * une clé (str) qui détermine la partition -> même clé = même partition = ordre garanti ;
  * une valeur JSON "enveloppe" : métadonnées d'ingestion + l'enregistrement d'origine
    dans `data` (valeurs laissées en texte, le typage est fait côté Spark) ;
  * des en-têtes Kafka (source, schéma) pour filtrer sans désérialiser la valeur.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

SCHEMA_VERSION = 1


class InvalidRecord(ValueError):
    """Enregistrement inexploitable : il partira dans la Dead Letter Queue."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def build_key(record: Mapping[str, Any], fields: Iterable[str], sep: str = "") -> str:
    """Concatène les champs de clé. Lève InvalidRecord si l'un d'eux est absent ou vide."""
    parts = []
    for field in fields:
        value = record.get(field)
        if value is None or str(value).strip() == "":
            raise InvalidRecord(f"champ de clé manquant: {field}")
        parts.append(str(value).strip())
    return sep.join(parts)


def check_required(record: Mapping[str, Any], fields: Iterable[str]) -> None:
    missing = [f for f in fields if record.get(f) in (None, "")]
    if missing:
        raise InvalidRecord(f"champs obligatoires manquants: {', '.join(missing)}")


def clean_record(record: Mapping[str, Any], drop_empty: bool) -> dict[str, Any]:
    if not drop_empty:
        return dict(record)
    return {k: v for k, v in record.items() if v not in ("", None)}


def make_envelope(
    *,
    source: str,
    dataset: str,
    record_id: str,
    data: Mapping[str, Any],
    origin: Mapping[str, Any] | None = None,
    event_type: str = "record",
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": event_type,
        "source": source,
        "dataset": dataset,
        "record_id": record_id,          # identifiant stable -> dédoublonnage côté consommateur
        "ingested_at": utc_now(),
        "origin": dict(origin or {}),    # fichier / URL / ligne d'origine (traçabilité)
        "data": dict(data),
    }


def serialize(value: Mapping[str, Any]) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def headers_for(source: str, event_type: str = "record") -> list[tuple[str, bytes]]:
    return [
        ("source", source.encode()),
        ("event_type", event_type.encode()),
        ("schema_version", str(SCHEMA_VERSION).encode()),
        ("content_type", b"application/json"),
    ]
