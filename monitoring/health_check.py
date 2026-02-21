"""
monitoring/health_check.py
Checks connectivity to Kafka, lists topics, and reports consumer group lag.
Run directly:  python -m monitoring.health_check
"""

import os
import sys
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPICS = [
    os.getenv("KAFKA_TOPIC_RAW", "tweets-raw"),
    os.getenv("KAFKA_TOPIC_PROCESSED", "tweets-processed"),
]
GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP", "sentinelx-consumer-group")


def check_kafka_broker() -> bool:
    """Return True if Kafka broker is reachable."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        meta = admin.list_topics(timeout=5)
        print(f"✅  Kafka broker reachable: {BOOTSTRAP}")
        print(f"    Brokers: {[str(b) for b in meta.brokers.values()]}")
        return True
    except KafkaException as exc:
        print(f"❌  Kafka broker unreachable: {exc}")
        return False


def check_topics() -> bool:
    """Return True if all required topics exist."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        existing = admin.list_topics(timeout=5).topics
        all_ok = True
        for topic in TOPICS:
            if topic in existing:
                partitions = len(existing[topic].partitions)
                print(f"✅  Topic '{topic}' exists ({partitions} partition(s))")
            else:
                print(f"❌  Topic '{topic}' NOT FOUND — run: python -m kafka.admin")
                all_ok = False
        return all_ok
    except KafkaException as exc:
        print(f"❌  Could not list topics: {exc}")
        return False


def check_consumer_group_lag() -> None:
    """Print consumer group offsets and approximate lag."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": "latest",
        }
    )
    try:
        meta = AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=5)
        raw_topic = TOPICS[0]
        if raw_topic not in meta.topics:
            print(f"⚠️   Cannot check lag — topic '{raw_topic}' not found")
            return

        partitions = [
            {"topic": raw_topic, "partition": p}
            for p in meta.topics[raw_topic].partitions
        ]

        from confluent_kafka import TopicPartition

        tps = [TopicPartition(raw_topic, p["partition"]) for p in partitions]
        committed = consumer.committed(tps, timeout=5)
        hi_watermarks = {
            tp.partition: consumer.get_watermark_offsets(tp, timeout=5)[1]
            for tp in tps
        }

        total_lag = 0
        for tp in committed:
            offset = tp.offset if tp.offset >= 0 else 0
            hw = hi_watermarks.get(tp.partition, 0)
            lag = max(0, hw - offset)
            total_lag += lag
            print(
                f"    Partition {tp.partition}: committed={offset}, "
                f"high-watermark={hw}, lag={lag}"
            )

        print(f"\n{'✅' if total_lag == 0 else '⚠️ '} Total consumer lag: {total_lag} messages")
    except Exception as exc:  # noqa: BLE001
        print(f"⚠️   Could not compute lag: {exc}")
    finally:
        consumer.close()


def run_health_check() -> int:
    """Run all checks and return exit code (0=ok, 1=issues found)."""
    print("=" * 55)
    print("  SentinelX — Kafka Health Check")
    print("=" * 55)

    broker_ok = check_kafka_broker()
    if not broker_ok:
        print("\n💥 Kafka is not running. Start it with: docker-compose up -d")
        return 1

    topics_ok = check_topics()

    print(f"\n📊  Consumer Group: {GROUP_ID}")
    check_consumer_group_lag()

    print("=" * 55)
    return 0 if (broker_ok and topics_ok) else 1


if __name__ == "__main__":
    sys.exit(run_health_check())
