"""Producteurs alimentés par l'API Census.

* ACS 5 ans par comté (batch, une requête par année)              -> census.acs.county
* Economic Indicators Time Series (EITS), interrogé en continu      -> census.eits.indicators

Les réponses brutes sont écrites telles quelles dans /data/raw/api/... pour pouvoir être
archivées dans HDFS (exigence : conserver les données brutes avant transformation).
"""

from __future__ import annotations

import hashlib
import logging
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from .census_api import CensusApiClient, CensusApiError, MissingApiKeyError
from .checkpoint import CheckpointStore
from .envelope import make_envelope
from .kafka_utils import IngestionProducer

log = logging.getLogger(__name__)

GEO_COLUMNS = ("state", "county", "tract", "block group", "place", "us")
MAX_API_VARIABLES = 50  # limite de l'API Census pour le paramètre get=


def _save_raw(raw_dir: str | Path | None, name: str, content: bytes) -> str | None:
    if not raw_dir or not content:
        return None
    path = Path(raw_dir) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")
    tmp.write_bytes(content)
    tmp.replace(path)
    return str(path)


# ---------------------------------------------------------------------------------------
# ACS 5 ans
# ---------------------------------------------------------------------------------------
def run_acs_api(
    cfg: Mapping[str, Any],
    client: CensusApiClient,
    producer: IngestionProducer,
    checkpoints: CheckpointStore,
    *,
    years: list[int] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    topic = cfg["topic"]
    dataset = cfg.get("dataset", "acs/acs5")
    variables: Mapping[str, str] = cfg["variables"]
    geography: Mapping[str, str] = cfg.get("geography", {"for": "county:*"})
    if len(variables) > MAX_API_VARIABLES:
        raise ValueError(
            f"acs_api : {len(variables)} variables demandées, l'API Census en accepte "
            f"{MAX_API_VARIABLES} au maximum par requête"
        )
    # Signature de la liste : ajouter/retirer une variable republie les années déjà ingérées
    # (le topic est compacté, les nouveaux messages remplacent les anciens à clé égale).
    variables_sig = ",".join(variables)
    summary: dict[str, Any] = {"topic": topic, "years_ok": [], "years_failed": {}, "records": 0}

    for year in years or cfg["years"]:
        unit = f"acs5:{year}:{geography.get('for')}"
        state = checkpoints.get(unit)
        if state.get("completed") and not force:
            if state.get("variables") == variables_sig:
                log.info("[acs] %s déjà ingéré, ignoré", unit)
                continue
            log.info("[acs] %s : liste de variables modifiée, nouvelle ingestion", unit)
        params = {"get": variables_sig, **geography}
        try:
            table = client.get_table(f"{year}/{dataset}", params)
        except MissingApiKeyError:
            raise
        except CensusApiError as exc:
            # Une année indisponible (pas encore publiée, variable absente) ne bloque pas les autres.
            log.error("[acs] %s : %s", year, exc)
            summary["years_failed"][year] = str(exc)
            producer.send_event("api_request_failed", dataset=dataset, year=year, error=str(exc))
            continue

        geo_cols = [c for c in table.header if c in GEO_COLUMNS]
        raw_path = _save_raw(cfg.get("raw_dir"), f"{year}/acs5_{geography.get('for', 'geo').split(':')[0]}.json", table.raw)
        for rec in table.records():
            geoid = "".join(rec[c] for c in geo_cols)
            data = {variables.get(k, k): v for k, v in rec.items()}
            data["year"] = year
            data["geoid"] = geoid
            producer.send(
                topic,
                f"{year}:{geoid}",
                make_envelope(
                    source="acs_api",
                    dataset=dataset,
                    record_id=f"acs5:{year}:{geoid}",
                    data=data,
                    origin={"url": table.url, "raw_file": raw_path},
                ),
            )
        producer.flush()
        checkpoints.update(
            unit, completed=True, records=len(table.rows), raw_file=raw_path, variables=variables_sig
        )
        producer.send_event("api_batch_completed", dataset=dataset, year=year, records=len(table.rows))
        summary["years_ok"].append(year)
        summary["records"] += len(table.rows)
        log.info("[acs] %s : %d comtés publiés", year, len(table.rows))

    producer.flush()
    return summary


# ---------------------------------------------------------------------------------------
# EITS : flux "temps réel" par interrogation périodique (polling + détection de changements)
# ---------------------------------------------------------------------------------------
def _fingerprint(rec: Mapping[str, str]) -> str:
    return hashlib.sha1(f"{rec.get('cell_value')}|{rec.get('error_data')}".encode()).hexdigest()[:12]


VALUE_FIELDS = ("cell_value", "error_data")


def series_key(dataset: str, rec: Mapping[str, str]) -> str:
    """Identité d'une observation : toutes les dimensions renvoyées par l'API, hors valeur.

    Générique volontairement : si l'API ajoute une dimension (région, géographie 'us'...),
    elle entre dans la clé au lieu de faire collisionner des séries différentes.
    """
    return "|".join([dataset] + [str(v) for k, v in rec.items() if k not in VALUE_FIELDS])


def _dataset_spec(spec: Any) -> tuple[str, dict[str, str]]:
    if isinstance(spec, Mapping):
        return spec.get("label", ""), dict(spec.get("params", {}))
    return str(spec), {}


def poll_eits_once(
    cfg: Mapping[str, Any],
    client: CensusApiClient,
    producer: IngestionProducer,
    store: CheckpointStore,
) -> dict[str, int]:
    """Une passe sur tous les jeux EITS. Publie uniquement les observations nouvelles/révisées."""
    topic = cfg["topic"]
    fields = cfg["fields"]
    published: dict[str, int] = {}
    poll_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    for ds, spec in cfg["datasets"].items():
        label, extra_params = _dataset_spec(spec)
        params = {"get": ",".join(fields), "time": cfg.get("time", "from 2020"), **extra_params}
        try:
            table = client.get_table(f"timeseries/eits/{ds}", params)
        except MissingApiKeyError:
            raise
        except CensusApiError as exc:
            log.error("[eits] %s : %s", ds, exc)
            producer.send_event("api_request_failed", dataset=f"eits/{ds}", error=str(exc))
            continue

        state_id = f"eits:{ds}"
        seen: dict[str, str] = store.get(state_id).get("fingerprints", {})
        changes = []
        keys_in_response: set[str] = set()
        duplicates = 0
        for rec in table.records():
            key = series_key(ds, rec)
            if key in keys_in_response:
                duplicates += 1       # clé ambiguë : une dimension manque dans `fields`
            keys_in_response.add(key)
            fp = _fingerprint(rec)
            if seen.get(key) == fp:
                continue
            changes.append((key, rec, "new_observation" if key not in seen else "revision"))
            seen[key] = fp

        if duplicates:
            log.warning("[eits] %s : %d observation(s) partagent la même clé ; ajouter la dimension manquante "
                        "dans eits_stream.fields", ds, duplicates)
            producer.send_event("ambiguous_series_key", dataset=f"eits/{ds}", duplicates=duplicates)

        raw_path = None
        if changes:
            raw_path = _save_raw(cfg.get("raw_dir"), f"{ds}/{poll_ts}.json", table.raw)
        for key, rec, kind in changes:
            producer.send(
                topic,
                key,
                make_envelope(
                    source="eits_stream",
                    dataset=f"eits/{ds}",
                    record_id=f"eits:{key}:{_fingerprint(rec)}",
                    data={**rec, "dataset_code": ds, "dataset_label": label},
                    origin={"url": table.url, "raw_file": raw_path, "poll": poll_ts},
                    event_type=kind,
                ),
                event_type=kind,
            )
        producer.flush()  # on ne mémorise les empreintes qu'une fois la livraison confirmée
        store.update(state_id, fingerprints=seen, last_poll=poll_ts, last_changes=len(changes))
        published[ds] = len(changes)
        if changes:
            log.info("[eits] %s : %d observation(s) nouvelle(s)/révisée(s)", ds, len(changes))

    producer.send_event("poll_completed", published=published)
    producer.flush()
    return published


def run_eits_stream(
    cfg: Mapping[str, Any],
    client: CensusApiClient,
    producer: IngestionProducer,
    store: CheckpointStore,
    *,
    interval: float | None = None,
    max_polls: int | None = None,
    stop_event: threading.Event | None = None,
) -> int:
    stop_event = stop_event or threading.Event()
    interval = float(interval if interval is not None else cfg.get("poll_interval_seconds", 300))
    polls = 0
    while not stop_event.is_set():
        published = poll_eits_once(cfg, client, producer, store)
        polls += 1
        log.info("[eits] passe %d terminée : %d message(s) ; prochaine dans %.0fs", polls, sum(published.values()), interval)
        if max_polls is not None and polls >= max_polls:
            break
        stop_event.wait(interval)
    return polls
