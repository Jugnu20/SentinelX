"""
scripts/create_topics.py

Programmatically creates all SentinelX Kafka topics.
Run: python scripts/create_topics.py
"""

import os
import sys
import time

# Allow running from repo root
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Topic definitions: name → (partitions, retention_hours)
TOPIC_SPECS = {
    "news-raw":              (3, 24),
    "raw-social":            (3, 24),
    "news-processed":        (3, 168),   # 7 days
    "enriched-nlp":          (3, 168),
    "enriched-risk":         (3, 168),
    "enriched-entities":     (1, 24),    # snapshot topic, low throughput
    "enriched-vision":       (3, 168),
    "enriched-counted":      (3, 168),
    "enriched-clustered":    (3, 168),
    "enriched-misinfo":      (3, 168),
    "briefings":             (3, 720),   # 30 days
    "alerts-high-priority":  (3, 720),   # 30 days — keep alerts longer
    "nlp-errors":            (1, 168),
}


def create_all_topics(bootstrap: str = BOOTSTRAP) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})

    # Wait for broker
    for attempt in range(1, 11):
        try:
            meta = admin.list_topics(timeout=5)
            print(f"[*] Kafka reachable — {len(meta.brokers)} broker(s)")
            break
        except KafkaException as e:
            if attempt == 10:
                raise RuntimeError(f"Kafka not reachable after 10 attempts: {e}") from e
            print(f"[.] Waiting for Kafka... (attempt {attempt}/10)")
            time.sleep(3)

    existing = admin.list_topics(timeout=10).topics

    new_topics = []
    for name, (parts, ret_hours) in TOPIC_SPECS.items():
        if name in existing:
            print(f"   [-]  {name} already exists")
            continue
        new_topics.append(
            NewTopic(
                name,
                num_partitions=parts,
                replication_factor=1,
                config={
                    "retention.ms":   str(ret_hours * 3600 * 1000),
                    "cleanup.policy": "delete",
                    "compression.type": "snappy",
                },
            )
        )

    if not new_topics:
        print("All topics already exist — nothing to do.")
        return

    results = admin.create_topics(new_topics)
    for topic, future in results.items():
        try:
            future.result()
            print(f"[*] Created: {topic}")
        except KafkaException as e:
            if "TOPIC_ALREADY_EXISTS" in str(e):
                print(f"   [-]  {topic} already exists (race)")
            else:
                print(f"[!] Failed: {topic} — {e}")
                raise


if __name__ == "__main__":
    create_all_topics()
    print("\nDone — all SentinelX topics ready.")
