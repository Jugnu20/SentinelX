"""
kafka/admin.py
Creates and manages ALL Kafka topics required by SentinelX.
Topic names are imported from config/topics.py — never hardcoded here.

Run directly:  python -m kafka.admin
"""

import os
import sys
import time

# Allow import of config/ when run as a module from project root
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException
from dotenv import load_dotenv

load_dotenv()

try:
    from config.topics import (
        RAW_NEWS, RAW_SOCIAL, NEWS_PROCESSED,
        ENRICHED_NLP, ENRICHED_RISK, ENRICHED_ENTITIES,
        ENRICHED_VISION, ENRICHED_MISINFO,
        ALERTS_HIGH_PRIORITY, NLP_ERRORS,
    )
except ImportError:
    # Fallback if config/ not on path (e.g. during unit tests)
    RAW_NEWS             = os.getenv("KAFKA_TOPIC_RAW",       "news-raw")
    RAW_SOCIAL           = "raw-social"
    NEWS_PROCESSED       = os.getenv("KAFKA_TOPIC_PROCESSED", "news-processed")
    ENRICHED_NLP         = "enriched-nlp"
    ENRICHED_RISK        = "enriched-risk"
    ENRICHED_ENTITIES    = "enriched-entities"
    ENRICHED_VISION      = "enriched-vision"
    ENRICHED_MISINFO     = "enriched-misinfo"
    ALERTS_HIGH_PRIORITY = "alerts-high-priority"
    NLP_ERRORS           = "nlp-errors"

try:
    from shared.logging_config import get_logger
    logger = get_logger(__name__)
    _use_logger = True
except ImportError:
    _use_logger = False
    class _FallbackLogger:
        def info(self, msg, **kw):  print(f"[INFO]  {msg} {kw}")
        def warning(self, msg, **kw): print(f"[WARN]  {msg} {kw}")
        def error(self, msg, **kw):  print(f"[ERROR] {msg} {kw}")
    logger = _FallbackLogger()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# ── Topic definitions ─────────────────────────────────────────────────────────
# Each tuple: (num_partitions, retention_hours)
_RETENTION_24H  = str(24  * 60 * 60 * 1000)
_RETENTION_7D   = str(7   * 24 * 60 * 60 * 1000)
_RETENTION_30D  = str(30  * 24 * 60 * 60 * 1000)

TOPICS: list[dict] = [
    # ── Ingestion
    {"name": RAW_NEWS,             "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_24H,  "cleanup.policy": "delete", "compression.type": "snappy"}},
    {"name": RAW_SOCIAL,           "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_24H,  "cleanup.policy": "delete", "compression.type": "snappy"}},
    # ── Processed
    {"name": NEWS_PROCESSED,       "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_7D,   "cleanup.policy": "delete", "compression.type": "snappy"}},
    {"name": ENRICHED_NLP,         "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_7D,   "cleanup.policy": "delete", "compression.type": "snappy"}},
    {"name": ENRICHED_RISK,        "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_7D,   "cleanup.policy": "delete", "compression.type": "snappy"}},
    {"name": ENRICHED_ENTITIES,    "num_partitions": 1, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_24H,  "cleanup.policy": "delete", "compression.type": "snappy"}},
    {"name": ENRICHED_VISION,      "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_7D,   "cleanup.policy": "delete", "compression.type": "snappy"}},
    {"name": ENRICHED_MISINFO,     "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_7D,   "cleanup.policy": "delete", "compression.type": "snappy"}},
    # ── Alerts & errors
    {"name": ALERTS_HIGH_PRIORITY, "num_partitions": 3, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_30D,  "cleanup.policy": "delete", "compression.type": "snappy"}},
    {"name": NLP_ERRORS,           "num_partitions": 1, "replication_factor": 1,
     "config": {"retention.ms": _RETENTION_7D,   "cleanup.policy": "delete", "compression.type": "snappy"}},
]


def wait_for_kafka(admin: AdminClient, retries: int = 10, delay: float = 3.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            meta = admin.list_topics(timeout=5)
            logger.info("kafka_reachable", brokers=meta.brokers)
            return
        except KafkaException as exc:
            logger.warning("kafka_not_ready", attempt=attempt, retries=retries, error=str(exc))
            if attempt == retries:
                raise RuntimeError(
                    f"Kafka broker at {BOOTSTRAP_SERVERS} not reachable after {retries} attempts."
                ) from exc
            time.sleep(delay)


def create_topics(admin: AdminClient) -> None:
    existing = admin.list_topics(timeout=10).topics

    new_topics = []
    for spec in TOPICS:
        if spec["name"] in existing:
            logger.info("topic_already_exists", topic=spec["name"])
            continue
        new_topics.append(
            NewTopic(
                spec["name"],
                num_partitions=spec["num_partitions"],
                replication_factor=spec["replication_factor"],
                config=spec["config"],
            )
        )

    if not new_topics:
        logger.info("all_topics_exist")
        return

    results = admin.create_topics(new_topics)
    for topic, future in results.items():
        try:
            future.result()
            logger.info("topic_created", topic=topic)
        except KafkaException as exc:
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                logger.info("topic_already_exists_race", topic=topic)
            else:
                logger.error("topic_creation_failed", topic=topic, error=str(exc))
                raise


def delete_topics(admin: AdminClient, topic_names: list[str]) -> None:
    results = admin.delete_topics(topic_names, operation_timeout=30)
    for topic, future in results.items():
        try:
            future.result()
            logger.info("topic_deleted", topic=topic)
        except KafkaException as exc:
            logger.error("topic_delete_failed", topic=topic, error=str(exc))


def main() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    wait_for_kafka(admin)
    create_topics(admin)
    logger.info("kafka_admin_setup_complete")


if __name__ == "__main__":
    main()
