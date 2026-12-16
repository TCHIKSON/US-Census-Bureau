"""Briques Kafka partagées : producteur fiable, DLQ, événements, administration des topics."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

from .envelope import headers_for, make_envelope, serialize, utc_now

log = logging.getLogger(__name__)

DLQ_TOPIC = "census.ingestion.dlq"
EVENTS_TOPIC = "census.ingestion.events"


def producer_config(bootstrap_servers: str, client_id: str) -> dict[str, Any]:
    """Réglages librdkafka justifiés pour une ingestion fiable et volumineuse."""
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": client_id,
        # Fiabilité : le broker n'acquitte qu'une fois le message écrit sur toutes les
        # répliques in-sync ; l'idempotence évite les doublons lors des retry internes
        # et conserve l'ordre par partition.
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 300_000,      # 5 min de retry avant de déclarer l'échec
        "retry.backoff.ms": 500,
        # Débit : regroupement en lots + compression (le JSON PUMS se compresse ~10x).
        "compression.type": "zstd",
        "linger.ms": 50,
        "batch.size": 1_000_000,
        "queue.buffering.max.messages": 200_000,
        "queue.buffering.max.kbytes": 512_000,
        "message.max.bytes": 5_242_880,
    }


class DeliveryError(RuntimeError):
    """Des messages n'ont pas pu être livrés : on ne fait PAS avancer le checkpoint."""


@dataclass
class DeliveryTracker:
    delivered: int = 0
    failed: int = 0
    last_errors: list[str] = field(default_factory=list)

    def __call__(self, err, msg) -> None:  # callback appelé par librdkafka
        if err is None:
            self.delivered += 1
            return
        self.failed += 1
        text = f"{msg.topic()}[{msg.partition()}] key={msg.key()!r}: {err}"
        self.last_errors = (self.last_errors + [text])[-10:]
        log.error("Échec de livraison: %s", text)


class IngestionProducer:
    """Enveloppe autour de confluent_kafka.Producer.

    * gère le remplissage de la file locale (BufferError) en attendant le broker ;
    * suit les accusés de livraison pour savoir quand un checkpoint est sûr ;
    * publie les rejets dans la DLQ et les événements de cycle de vie.
    """

    def __init__(self, producer: Any, source: str, *, dlq_topic: str = DLQ_TOPIC, events_topic: str = EVENTS_TOPIC):
        self._producer = producer
        self.source = source
        self.dlq_topic = dlq_topic
        self.events_topic = events_topic
        self.tracker = DeliveryTracker()
        self.sent = 0
        self.dlq_count = 0

    @classmethod
    def create(cls, bootstrap_servers: str, client_id: str, source: str, **topics: str) -> "IngestionProducer":
        from confluent_kafka import Producer  # import tardif : les tests unitaires n'en ont pas besoin

        return cls(Producer(producer_config(bootstrap_servers, f"{client_id}-{source}")), source, **topics)

    # -- envoi ---------------------------------------------------------------------------
    def send(self, topic: str, key: str | None, value: Mapping[str, Any], event_type: str = "record") -> None:
        payload = serialize(value)
        kbytes = key.encode("utf-8") if key is not None else None
        while True:
            try:
                self._producer.produce(
                    topic,
                    key=kbytes,
                    value=payload,
                    headers=headers_for(self.source, event_type),
                    on_delivery=self.tracker,
                )
                break
            except BufferError:
                # File locale pleine : on laisse librdkafka envoyer puis on réessaie.
                self._producer.poll(0.5)
        self.sent += 1
        self._producer.poll(0)  # déclenche les callbacks de livraison déjà disponibles

    def send_dlq(self, *, reason: str, raw: Any, origin: Mapping[str, Any], dataset: str) -> None:
        self.dlq_count += 1
        envelope = make_envelope(
            source=self.source,
            dataset=dataset,
            record_id=f"dlq:{self.source}:{origin}",
            data={"reason": reason, "raw": raw},
            origin=origin,
            event_type="rejected",
        )
        self.send(self.dlq_topic, self.source, envelope, event_type="rejected")

    def send_event(self, event: str, **payload: Any) -> None:
        value = {"event": event, "source": self.source, "at": utc_now(), **payload}
        self.send(self.events_topic, self.source, value, event_type="lifecycle")

    # -- synchronisation ----------------------------------------------------------------
    def flush(self, timeout: float = 120.0) -> None:
        """Attend la livraison de tout ce qui a été envoyé. Lève DeliveryError sinon."""
        failed_before = self.tracker.failed
        remaining = self._producer.flush(timeout)
        if remaining:
            raise DeliveryError(f"{remaining} message(s) toujours en attente après {timeout}s (broker indisponible ?)")
        if self.tracker.failed > failed_before:
            raise DeliveryError(
                f"{self.tracker.failed - failed_before} message(s) non livrés: {self.tracker.last_errors[-3:]}"
            )

    def stats(self) -> dict[str, int]:
        return {
            "sent": self.sent,
            "delivered": self.tracker.delivered,
            "failed": self.tracker.failed,
            "dlq": self.dlq_count,
        }


class RateLimiter:
    """Limite le débit (messages/s) pour rejouer un fichier comme un flux continu."""

    def __init__(self, rate: float, clock: Callable[[], float] = time.monotonic, sleep=time.sleep):
        self.rate = rate
        self._clock = clock
        self._sleep = sleep
        self._start = clock()
        self._count = 0

    def wait(self) -> None:
        if self.rate <= 0:
            return
        self._count += 1
        expected = self._start + self._count / self.rate
        delay = expected - self._clock()
        if delay > 0:
            self._sleep(delay)


# ---------------------------------------------------------------------------------------
# Administration
# ---------------------------------------------------------------------------------------
def wait_for_broker(bootstrap_servers: str, timeout: float = 120.0) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    deadline = time.monotonic() + timeout
    while True:
        try:
            admin.list_topics(timeout=5)
            return
        except Exception as exc:  # KafkaException tant que le broker démarre
            if time.monotonic() > deadline:
                raise RuntimeError(f"Broker Kafka injoignable ({bootstrap_servers}): {exc}") from exc
            log.info("En attente du broker %s ...", bootstrap_servers)
            time.sleep(3)


def ensure_topics(bootstrap_servers: str, topics_cfg: Mapping[str, Any]) -> dict[str, str]:
    """Crée les topics manquants, augmente les partitions, applique les configs. Idempotent."""
    from confluent_kafka.admin import (
        AdminClient,
        AlterConfigOpType,
        ConfigEntry,
        ConfigResource,
        NewPartitions,
        NewTopic,
        ResourceType,
    )

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    defaults = topics_cfg.get("defaults", {})
    existing = admin.list_topics(timeout=10).topics
    result: dict[str, str] = {}

    to_create, to_grow, to_configure = [], [], []
    for spec in topics_cfg.get("topics", []):
        name = spec["name"]
        partitions = int(spec.get("partitions", defaults.get("partitions", 3)))
        replication = int(spec.get("replication_factor", defaults.get("replication_factor", 1)))
        config = {**defaults.get("config", {}), **spec.get("config", {})}
        config = {k: str(v) for k, v in config.items()}
        if name not in existing:
            to_create.append(NewTopic(name, num_partitions=partitions, replication_factor=replication, config=config))
            continue
        current = len(existing[name].partitions)
        if partitions > current:
            to_grow.append(NewPartitions(name, partitions))
        elif partitions < current:
            log.warning("%s: %d partitions existantes > %d demandées (réduction impossible)", name, current, partitions)
        to_configure.append(
            ConfigResource(
                ResourceType.TOPIC,
                name,
                incremental_configs=[
                    ConfigEntry(k, v, incremental_operation=AlterConfigOpType.SET) for k, v in config.items()
                ],
            )
        )
        result[name] = "exists"

    for name, fut in (admin.create_topics(to_create) if to_create else {}).items():
        fut.result()
        result[name] = "created"
    for name, fut in (admin.create_partitions(to_grow) if to_grow else {}).items():
        fut.result()
        result[name] = "partitions increased"
    if to_configure:
        for res, fut in admin.incremental_alter_configs(to_configure).items():
            fut.result()
    return result


def topic_stats(bootstrap_servers: str, prefix: str = "census.") -> list[dict[str, Any]]:
    """Nombre de messages par topic/partition (high watermark - low watermark)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": "census-stats", "enable.auto.commit": False})
    try:
        metadata = consumer.list_topics(timeout=10)
        rows = []
        for name in sorted(metadata.topics):
            if not name.startswith(prefix):
                continue
            per_partition = [_watermark_count(consumer, TopicPartition(name, pid))
                             for pid in sorted(metadata.topics[name].partitions)]
            known = [n for n in per_partition if n is not None]
            rows.append({"topic": name, "partitions": len(per_partition), "messages": sum(known),
                         "per_partition": per_partition, "complete": len(known) == len(per_partition)})
        return rows
    finally:
        consumer.close()


def _watermark_count(consumer: Any, tp: Any, attempts: int = 5) -> int | None:
    """Messages d'une partition. Juste après un redémarrage du broker, les partitions ne
    sont pas encore chargées (NOT_LEADER_FOR_PARTITION) : on réessaie quelques secondes."""
    from confluent_kafka import KafkaException

    for attempt in range(attempts):
        try:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            return high - low
        except KafkaException as exc:
            log.warning("%s[%d] pas encore disponible (%s), nouvel essai...", tp.topic, tp.partition, exc.args[0].name())
            time.sleep(2 * (attempt + 1))
    return None
