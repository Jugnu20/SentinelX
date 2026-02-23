"""
services/entities/main.py

Entity Aggregation Kafka microservice.

Consumes:  enriched-nlp
Produces:  enriched-entities  (every 60 seconds as a snapshot)
"""

import json
import os
import signal
import sys
import threading
import time

from confluent_kafka import Consumer, Producer

from shared.logging_config import get_logger
from shared.metrics import get_metrics, start_metrics_server

# Ensure project root is on path when run inside Docker
sys.path.insert(0, "/app")

logger = get_logger("entity-service")
metrics = get_metrics("entity-service")

BOOTSTRAP      = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
FLUSH_INTERVAL = int(os.getenv("ENTITY_FLUSH_INTERVAL", "60"))

from config.topics import ENRICHED_NLP, ENRICHED_ENTITIES
from services.entities.aggregator import EntityAggregator

_shutdown = False


def _sig(sig, frame):
    global _shutdown
    _shutdown = True


def _delivery(err, msg):
    if err:
        logger.error(f"Delivery failed: {err}")


def run():
    signal.signal(signal.SIGINT,  _sig)
    signal.signal(signal.SIGTERM, _sig)

    # Start Prometheus metrics server
    start_metrics_server(port=9090)
    logger.info("Metrics server started on port 9090")

    aggregator = EntityAggregator(flush_interval_sec=FLUSH_INTERVAL)
    consumer   = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-entity-service",
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "compression.type": "snappy"})
    consumer.subscribe([ENRICHED_NLP])

    logger.info(f"Entity aggregator ready — flush every {FLUSH_INTERVAL}s → {ENRICHED_ENTITIES}")

    last_flush = time.time()
    total_ingested = 0

    while not _shutdown:
        msg = consumer.poll(timeout=1.0)
        if msg is not None and not msg.error():
            try:
                event = json.loads(msg.value().decode("utf-8"))
                aggregator.ingest(event)
                total_ingested += 1
                metrics.record_processed(count=1)
            except Exception as exc:
                logger.warning(f"Entity ingest error: {exc}")
                metrics.record_error("entity_ingest_error")

        # Flush on interval
        if time.time() - last_flush >= FLUSH_INTERVAL:
            snap    = aggregator.snapshot()
            payload = json.dumps(snap, default=str).encode("utf-8")
            producer.produce(
                topic=ENRICHED_ENTITIES,
                key=snap["snapshot_at"].encode("utf-8"),
                value=payload,
                callback=_delivery,
            )
            producer.poll(0)
            logger.info(
                f"Entity snapshot flushed | "
                f"hot_locations={snap['hot_locations'][:3]} | "
                f"crisis={snap['active_crisis_types']} | "
                f"total_ingested={total_ingested}"
            )
            last_flush = time.time()

    # Final flush on shutdown
    snap = aggregator.snapshot()
    if snap["hot_locations"] or snap["active_crisis_types"]:
        producer.produce(
            topic=ENRICHED_ENTITIES,
            key=snap["snapshot_at"].encode("utf-8"),
            value=json.dumps(snap, default=str).encode("utf-8"),
            callback=_delivery,
        )
    producer.flush(30)
    consumer.close()
    logger.info(f"Entity service stopped — total ingested: {total_ingested}")


if __name__ == "__main__":
    run()
