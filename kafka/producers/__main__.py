"""Point d'entrée en ligne de commande : python -m producers <commande>

  create-topics   crée / met à jour les topics décrits dans config/topics.yaml
  files           rejoue une ou plusieurs sources fichiers (PUMS, popest, CBP) dans Kafka
  acs-api         interroge l'API ACS 5 ans et publie les indicateurs par comté
  eits-stream     flux continu des indicateurs économiques (polling de l'API EITS)
  stats           nombre de messages par topic / partition
  checkpoints     affiche (ou réinitialise) les points de reprise
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading

from .census_api import MissingApiKeyError
from .checkpoint import CheckpointStore
from .kafka_utils import DeliveryError, IngestionProducer, ensure_topics, topic_stats, wait_for_broker
from .settings import Settings, load_sources, load_topics

log = logging.getLogger("producers")

EXIT_OK, EXIT_ERROR, EXIT_CONFIG = 0, 1, 2


def _stop_event() -> threading.Event:
    """SIGTERM (docker stop) / SIGINT (Ctrl+C) -> arrêt propre : flush + checkpoint."""
    event = threading.Event()

    def handler(signum, _frame):
        log.warning("Signal %s reçu : arrêt propre en cours...", signal.Signals(signum).name)
        event.set()

    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)
    return event


def cmd_create_topics(settings: Settings, args) -> int:
    wait_for_broker(settings.bootstrap_servers, timeout=args.wait)
    result = ensure_topics(settings.bootstrap_servers, load_topics(settings.config_dir))
    for name, status in sorted(result.items()):
        print(f"  {name:<28} {status}")
    return EXIT_OK


def cmd_files(settings: Settings, args) -> int:
    from .file_producer import run_file_source

    sources = load_sources(settings.config_dir)["file_sources"]
    names = list(sources) if args.all else args.source
    unknown = [n for n in names if n not in sources]
    if not names or unknown:
        print(f"Source(s) inconnue(s): {unknown or '(aucune)'} ; disponibles: {', '.join(sources)}", file=sys.stderr)
        return EXIT_CONFIG

    wait_for_broker(settings.bootstrap_servers)
    stop = _stop_event()
    for name in names:
        store = CheckpointStore(settings.state_dir / f"files_{name}.json")
        if args.reset:
            store.reset()
        producer = IngestionProducer.create(settings.bootstrap_servers, settings.client_id, name)
        summary = run_file_source(
            name, sources[name], producer, store,
            rate=args.rate, max_records=args.max_records,
            checkpoint_every=args.checkpoint_every, stop_event=stop,
        )
        print(json.dumps(summary, ensure_ascii=False))
        if stop.is_set():
            break
    return EXIT_OK


def _api_client(settings: Settings):
    from .census_api import CensusApiClient

    return CensusApiClient(settings.census_api_key)


def cmd_acs_api(settings: Settings, args) -> int:
    from .api_producers import run_acs_api

    cfg = load_sources(settings.config_dir)["acs_api"]
    wait_for_broker(settings.bootstrap_servers)
    producer = IngestionProducer.create(settings.bootstrap_servers, settings.client_id, "acs_api")
    store = CheckpointStore(settings.state_dir / "acs_api.json")
    summary = run_acs_api(cfg, _api_client(settings), producer, store, years=args.years, force=args.force)
    print(json.dumps(summary, ensure_ascii=False))
    return EXIT_ERROR if summary["years_failed"] and not summary["years_ok"] else EXIT_OK


def cmd_eits_stream(settings: Settings, args) -> int:
    from .api_producers import run_eits_stream

    cfg = load_sources(settings.config_dir)["eits_stream"]
    wait_for_broker(settings.bootstrap_servers)
    producer = IngestionProducer.create(settings.bootstrap_servers, settings.client_id, "eits_stream")
    store = CheckpointStore(settings.state_dir / "eits_stream.json")
    run_eits_stream(cfg, _api_client(settings), producer, store,
                    interval=args.interval, max_polls=args.max_polls, stop_event=_stop_event())
    return EXIT_OK


def cmd_stats(settings: Settings, args) -> int:
    rows = topic_stats(settings.bootstrap_servers, prefix=args.prefix)
    if args.json:
        print(json.dumps(rows))
        return EXIT_OK
    print(f"{'TOPIC':<28}{'PART.':>6}{'MESSAGES':>14}   RÉPARTITION")
    for r in rows:
        parts = ["?" if n is None else n for n in r["per_partition"]]
        print(f"{r['topic']:<28}{r['partitions']:>6}{r['messages']:>14,}   {parts}")
    if not all(r["complete"] for r in rows):
        print("\n? = partition indisponible (broker en cours de démarrage ?) : relancer la commande.")
        return EXIT_ERROR
    return EXIT_OK


def cmd_checkpoints(settings: Settings, args) -> int:
    files = sorted(settings.state_dir.glob("*.json"))
    for path in files:
        store = CheckpointStore(path)
        if args.reset:
            store.reset()
            print(f"réinitialisé : {path}")
            continue
        state = store.all()
        print(f"== {path.name}")
        for unit, values in state.items():
            values.pop("fingerprints", None)  # trop volumineux à afficher (EITS)
            print(f"   {unit}: {values}")
    if not files:
        print(f"(aucun checkpoint dans {settings.state_dir})")
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m producers", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("create-topics", help="crée / met à jour les topics")
    p.add_argument("--wait", type=float, default=120.0, help="attente max du broker (s)")
    p.set_defaults(func=cmd_create_topics)

    p = sub.add_parser("files", help="ingestion des fichiers bruts")
    p.add_argument("--source", action="append", default=[], help="nom de source (répétable)")
    p.add_argument("--all", action="store_true", help="toutes les sources fichiers")
    p.add_argument("--rate", type=float, default=0.0, help="messages/s (0 = max) : simulation temps réel")
    p.add_argument("--max-records", type=int, default=None, help="s'arrêter après N lignes (reprise ensuite)")
    p.add_argument("--checkpoint-every", type=int, default=20_000)
    p.add_argument("--reset", action="store_true", help="ignorer les checkpoints et tout renvoyer")
    p.set_defaults(func=cmd_files)

    p = sub.add_parser("acs-api", help="ACS 5 ans par comté via l'API Census")
    p.add_argument("--years", type=int, nargs="*", default=None)
    p.add_argument("--force", action="store_true", help="réinterroger les années déjà ingérées")
    p.set_defaults(func=cmd_acs_api)

    p = sub.add_parser("eits-stream", help="flux continu des indicateurs économiques")
    p.add_argument("--interval", type=float, default=None, help="secondes entre deux interrogations")
    p.add_argument("--max-polls", type=int, default=None)
    p.set_defaults(func=cmd_eits_stream)

    p = sub.add_parser("stats", help="messages par topic")
    p.add_argument("--prefix", default="census.")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_stats)

    p = sub.add_parser("checkpoints", help="points de reprise")
    p.add_argument("--reset", action="store_true")
    p.set_defaults(func=cmd_checkpoints)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s - %(message)s",
    )
    settings = Settings.from_env()
    try:
        return args.func(settings, args)
    except DeliveryError as exc:
        log.error("Livraison Kafka en échec, checkpoint non avancé : %s", exc)
        return EXIT_ERROR
    except MissingApiKeyError as exc:
        log.error("%s", exc)
        return EXIT_CONFIG


if __name__ == "__main__":
    sys.exit(main())
