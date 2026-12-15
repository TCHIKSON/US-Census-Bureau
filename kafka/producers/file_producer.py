"""Producteur "fichiers" : rejoue les fichiers bruts du Census (CSV / ZIP) dans Kafka.

Pour chaque ligne : validation -> clé de partitionnement -> enveloppe JSON -> topic.
Les lignes invalides partent dans la DLQ ; la progression est checkpointée régulièrement
(uniquement après confirmation de livraison par le broker).
"""

from __future__ import annotations

import logging
import re
import threading
from typing import Any, Mapping

from .checkpoint import CheckpointStore
from .envelope import InvalidRecord, build_key, check_required, clean_record, make_envelope
from .kafka_utils import IngestionProducer, RateLimiter
from .readers import CsvUnit, discover_units, iter_rows

log = logging.getLogger(__name__)


def _path_metadata(unit: CsvUnit, path_regex: str | None) -> dict[str, str]:
    if not path_regex:
        return {}
    match = re.search(path_regex, unit.path.as_posix())
    return {k: v for k, v in match.groupdict().items() if v is not None} if match else {}


def run_file_source(
    name: str,
    cfg: Mapping[str, Any],
    producer: IngestionProducer,
    checkpoints: CheckpointStore,
    *,
    rate: float = 0.0,
    max_records: int | None = None,
    checkpoint_every: int = 20_000,
    stop_event: threading.Event | None = None,
) -> dict[str, Any]:
    """Envoie une source fichier dans Kafka. Retourne un résumé de l'exécution.

    rate         : messages/seconde (0 = au plus vite) -> simulation d'un flux temps réel
    max_records  : arrêt après N lignes lues (démo / tests) ; la reprise suivante continue
    stop_event   : arrêt propre demandé (SIGTERM) -> flush + checkpoint avant de sortir
    """
    topic = cfg["topic"]
    dataset = cfg.get("dataset", name)
    key_fields = cfg["key_fields"]
    required = cfg.get("required_fields", [])
    drop_empty = bool(cfg.get("drop_empty", False))

    units = discover_units(
        cfg["paths"], cfg.get("format", "csv"), cfg.get("encoding", "utf-8"), cfg.get("member_pattern", "*")
    )
    summary: dict[str, Any] = {"source": name, "topic": topic, "units": len(units), "read": 0, "interrupted": False}
    if not units:
        log.warning("[%s] aucun fichier trouvé pour %s (init.sh a-t-il été exécuté ?)", name, cfg["paths"])
        return summary

    limiter = RateLimiter(rate)
    read = 0

    for unit in units:
        if (stop_event is not None and stop_event.is_set()) or (max_records is not None and read >= max_records):
            summary["interrupted"] = True
            break
        state = checkpoints.get(unit.unit_id)
        fingerprint = unit.fingerprint()
        if state and state.get("fingerprint") != fingerprint:
            log.warning("[%s] %s a changé depuis le dernier passage : reprise à zéro", name, unit.display_name)
            state = {}
        if state.get("completed"):
            log.info("[%s] %s déjà ingéré (%s lignes), ignoré", name, unit.display_name, state.get("rows_done"))
            continue

        done = int(state.get("rows_done", 0))
        origin_base = {"file": unit.unit_id, **_path_metadata(unit, cfg.get("path_regex"))}
        log.info("[%s] %s -> %s (reprise après la ligne %d)", name, unit.display_name, topic, done)
        producer.send_event("unit_started", unit=unit.unit_id, topic=topic, resume_after=done)

        last_line = done
        since_checkpoint = 0
        exhausted = True
        for _header, row in iter_rows(unit, start_after=done):
            if (stop_event is not None and stop_event.is_set()) or (max_records is not None and read >= max_records):
                exhausted = False
                break

            origin = {**origin_base, "line": row.line}
            if row.error:
                producer.send_dlq(reason=row.error, raw=row.values, origin=origin, dataset=dataset)
            else:
                try:
                    check_required(row.record, required)
                    key = build_key(row.record, key_fields)
                except InvalidRecord as exc:
                    producer.send_dlq(reason=str(exc), raw=row.record, origin=origin, dataset=dataset)
                else:
                    envelope = make_envelope(
                        source=name,
                        dataset=dataset,
                        record_id=f"{name}:{unit.unit_id}:{row.line}",
                        data=clean_record(row.record, drop_empty),
                        origin=origin,
                    )
                    producer.send(topic, key, envelope)

            read += 1
            last_line = row.line
            since_checkpoint += 1
            if since_checkpoint >= checkpoint_every:
                producer.flush()  # lève DeliveryError si le broker n'a pas tout acquitté
                checkpoints.update(unit.unit_id, rows_done=last_line, fingerprint=fingerprint, completed=False)
                since_checkpoint = 0
                log.info("[%s] %s : %d lignes confirmées", name, unit.display_name, last_line)
            limiter.wait()

        producer.flush()
        checkpoints.update(unit.unit_id, rows_done=last_line, fingerprint=fingerprint, completed=exhausted)
        producer.send_event(
            "unit_completed" if exhausted else "unit_paused",
            unit=unit.unit_id, topic=topic, rows_done=last_line, **producer.stats(),
        )
        if not exhausted:
            summary["interrupted"] = True
            break

    producer.flush()
    summary["read"] = read
    summary.update(producer.stats())
    log.info("[%s] terminé : %s", name, summary)
    return summary
