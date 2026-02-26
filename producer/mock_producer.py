"""
producer/mock_producer.py

Drop-in replacement for the real Twitter producer when the Twitter API
is unavailable (402 CreditsDepleted, no network access, or development mode).

Generates realistic fake tweets on a configurable interval and publishes
them to the same 'tweets-raw' Kafka topic using the identical schema.

Usage:
    python run_producer.py --mock
    python run_producer.py --mock --interval 0.5   # tweet every 0.5 s
"""

import random
import signal
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Producer, KafkaException

from kafka.serializers import serialize_tweet, validate_tweet_message
from producer.config import KafkaProducerConfig
from producer.twitter_producer import build_kafka_producer, _delivery_report
from shared.logging_config import get_logger

logger = get_logger(__name__)

# ── Fake tweet corpus ─────────────────────────────────────────────────────────

_USERNAMES = [
    "techbro42", "ai_watcher", "cryptolunatic", "dev_daily",
    "hacker_noon", "ml_engineer_", "startup_founder", "data_nerd99",
    "open_source_fan", "cloud_architect", "pythonista_", "kafkastream",
]

_TWEET_TEMPLATES = [
    "Just discovered {topic} and I'm blown away. This is the future. 🚀 #{hashtag}",
    "Hot take: {topic} is overrated and here's why 🧵 #{hashtag}",
    "Why is nobody talking about {topic}? The implications are huge. #{hashtag}",
    "New blog post: Getting started with {topic} — a practical guide. #{hashtag} #dev",
    "{topic} benchmark results are in. The numbers don't lie. 📊 #{hashtag}",
    "I switched from X to {topic} last week. Best decision I've made. #{hashtag}",
    "Unpopular opinion: {topic} solves most problems if you use it right. #{hashtag}",
    "Breaking: {topic} just released v2.0 with some wild new features. #{hashtag}",
    "Been using {topic} in production for 6 months. Here's what I learned. #{hashtag}",
    "If you're not using {topic} yet, you're leaving performance on the table. #{hashtag}",
    "The {topic} community is honestly one of the best out there. Love you all ❤️ #{hashtag}",
    "Real talk: {topic} fixed the bug that had been haunting me for 3 weeks. 😭 #{hashtag}",
]

_TOPICS_AND_HASHTAGS = [
    ("Apache Kafka", "kafka"),
    ("LLMs", "AI"),
    ("Rust", "rustlang"),
    ("Python 3.13", "python"),
    ("Kubernetes", "k8s"),
    ("vector databases", "vectorDB"),
    ("real-time streaming", "streaming"),
    ("open-source AI", "openai"),
    ("GitOps", "devops"),
    ("WebAssembly", "wasm"),
    ("edge computing", "edgeAI"),
    ("prompt engineering", "LLM"),
]

_SOURCES = [
    "Twitter Web App",
    "Twitter for iPhone",
    "Twitter for Android",
    "TweetDeck",
    "Hootsuite",
    "Buffer",
]

_LANGS = ["en"] * 8 + ["es", "fr", "de", "pt"]  # weighted toward English


def _make_tweet_id() -> str:
    """Generate a snowflake-ish numeric ID."""
    ts = int(time.time() * 1000)
    rand = random.randint(0, 0xFFFFF)
    return str((ts << 20) | rand)


def _make_author_id() -> str:
    return str(random.randint(10_000_000, 9_999_999_999))


def _generate_fake_tweet() -> dict:
    """Build a single fake tweet matching the real tweet schema."""
    topic, hashtag = random.choice(_TOPICS_AND_HASHTAGS)
    template = random.choice(_TWEET_TEMPLATES)
    text = template.format(topic=topic, hashtag=hashtag)

    retweets = random.randint(0, 5000)
    likes = random.randint(retweets, retweets * 10 + 500)
    replies = random.randint(0, max(1, retweets // 5))
    quotes = random.randint(0, max(1, retweets // 10))

    return {
        "tweet_id": _make_tweet_id(),
        "text": text,
        "author_id": _make_author_id(),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "lang": random.choice(_LANGS),
        "source": random.choice(_SOURCES),
        "public_metrics": {
            "retweet_count": retweets,
            "reply_count": replies,
            "like_count": likes,
            "quote_count": quotes,
        },
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }


# ── Mock producer loop ────────────────────────────────────────────────────────

_shutdown = False


def _handle_signal(sig, frame):
    global _shutdown
    logger.info("shutdown_signal_received", signal=sig)
    _shutdown = True


def run_mock_producer(
    kafka_cfg: Optional[KafkaProducerConfig] = None,
    interval: float = 1.0,
) -> None:
    """
    Continuously generate fake tweets and publish to Kafka.

    Args:
        kafka_cfg: Kafka producer config. Loaded from env if not provided.
        interval:  Seconds between tweets. Default 1.0.
    """
    global _shutdown
    _shutdown = False

    if kafka_cfg is None:
        kafka_cfg = KafkaProducerConfig.from_env()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    producer = build_kafka_producer(kafka_cfg)
    topic = kafka_cfg.topic_raw
    count = 0

    logger.info(
        "mock_producer_starting",
        topic=topic,
        interval_sec=interval,
        note="Twitter API bypassed — generating synthetic tweets",
    )

    while not _shutdown:
        try:
            message = _generate_fake_tweet()

            if not validate_tweet_message(message):
                logger.warning("mock_invalid_schema", message=message)
                continue

            payload = serialize_tweet(message)
            producer.produce(
                topic=topic,
                key=message["tweet_id"].encode("utf-8"),
                value=payload,
                callback=_delivery_report,
            )
            producer.poll(0)

            count += 1
            if count % 10 == 0:
                logger.info("mock_tweets_produced", count=count, topic=topic)
            else:
                logger.debug(
                    "mock_tweet_sent",
                    tweet_id=message["tweet_id"],
                    text_preview=message["text"][:80],
                )

            time.sleep(interval)

        except KafkaException as exc:
            logger.error("kafka_produce_error", error=str(exc))
            time.sleep(2)
        except Exception as exc:  # noqa: BLE001
            logger.error("mock_producer_error", error=str(exc))
            time.sleep(2)

    logger.info("flushing_kafka_producer")
    producer.flush(timeout=30)
    logger.info("mock_producer_stopped", total_tweets=count)
