"""
producer/gnews_producer.py

Real-time GNews API → Kafka pipeline.

Uses:
  - GNews REST API (https://gnews.io/api/v4/search)
  - confluent_kafka.Producer (async Kafka publish)

Flow:
  1. For each configured topic, call GNews search API
  2. Deduplicate articles by URL (seen_urls set in memory)
  3. Publish new articles to 'news-raw' Kafka topic
  4. Sleep for poll_interval seconds, then repeat
  5. Rotate through topics to maximise API quota usage

Rate limit awareness (free tier = 100 req/day):
  - Default poll_interval = 900s (15 min)
  - At 15 min interval with 5 topics: ~480 requests/day → upgrade to Basic needed
  - Safe config for free tier: 1 topic, poll every 15 min → 96 req/day
  - GNEWS_POLL_INTERVAL env var controls this
"""

import signal
import time
import hashlib
from typing import Optional, Set
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer, KafkaException

from producer.config import GNewsConfig, KafkaProducerConfig
from kafka.serializers import build_article_message, validate_article_message, serialize_tweet
from shared.logging_config import get_logger

logger = get_logger(__name__)

GNEWS_SEARCH_URL = "https://gnews.io/api/v4/search"


# ── Delivery callback ─────────────────────────────────────────────────────────

def _delivery_report(err, msg) -> None:
    if err:
        logger.error(
            "kafka_delivery_failed",
            topic=msg.topic(),
            partition=msg.partition(),
            error=str(err),
        )
    else:
        logger.debug(
            "kafka_delivery_success",
            topic=msg.topic(),
            offset=msg.offset(),
        )


# ── Kafka producer factory ────────────────────────────────────────────────────

def build_kafka_producer(cfg: KafkaProducerConfig) -> Producer:
    producer_config = {
        "bootstrap.servers": cfg.bootstrap_servers,
        "retries": cfg.retries,
        "batch.size": cfg.batch_size,
        "linger.ms": cfg.linger_ms,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "snappy",
        "delivery.timeout.ms": 30000,
    }
    producer = Producer(producer_config)
    logger.info("kafka_producer_created", bootstrap=cfg.bootstrap_servers)
    return producer


# ── GNews API fetch ───────────────────────────────────────────────────────────

def fetch_articles(topic: str, cfg: GNewsConfig) -> list:
    """
    Fetch up to cfg.max_articles articles for a given topic from GNews API.
    Returns list of article dicts, or empty list on error.
    """
    params = {
        "q": topic,
        "token": cfg.api_key,
        "lang": cfg.lang,
        "country": cfg.country,
        "max": cfg.max_articles,
        "sortby": "publishedAt",
    }
    try:
        response = requests.get(GNEWS_SEARCH_URL, params=params, timeout=15)
        response.raise_for_status()
        data = response.json()
        articles = data.get("articles", [])
        logger.info(
            "gnews_fetch_success",
            topic=topic,
            count=len(articles),
            total_results=data.get("totalArticles", "?"),
        )
        return articles
    except requests.exceptions.HTTPError as exc:
        logger.error("gnews_http_error", topic=topic, status=exc.response.status_code, error=str(exc))
    except requests.exceptions.RequestException as exc:
        logger.error("gnews_request_error", topic=topic, error=str(exc))
    return []


# ── Graceful shutdown ─────────────────────────────────────────────────────────

_shutdown = False


def _handle_signal(sig, frame) -> None:
    global _shutdown
    logger.info("shutdown_signal_received", signal=sig)
    _shutdown = True


# ── Main producer loop ────────────────────────────────────────────────────────

def run_gnews_producer(
    gnews_cfg: Optional[GNewsConfig] = None,
    kafka_cfg: Optional[KafkaProducerConfig] = None,
) -> None:
    """
    Poll GNews API periodically and publish new articles to Kafka.

    Args:
        gnews_cfg: GNews config. Loaded from env if not provided.
        kafka_cfg: Kafka producer config. Loaded from env if not provided.
    """
    global _shutdown
    _shutdown = False

    if gnews_cfg is None:
        gnews_cfg = GNewsConfig.from_env()
    if kafka_cfg is None:
        kafka_cfg = KafkaProducerConfig.from_env()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    kafka_producer = build_kafka_producer(kafka_cfg)
    topic = kafka_cfg.topic_raw

    # In-memory deduplication set (article URLs seen this session)
    seen_urls: Set[str] = set()

    logger.info(
        "gnews_producer_starting",
        topics=gnews_cfg.topics,
        poll_interval_sec=gnews_cfg.poll_interval,
        kafka_topic=topic,
    )

    article_count = 0

    while not _shutdown:
        # Rotate through all configured topics in each polling cycle
        for search_topic in gnews_cfg.topics:
            if _shutdown:
                break

            articles = fetch_articles(search_topic, gnews_cfg)

            new_articles = [a for a in articles if a.get("url") not in seen_urls]
            logger.info(
                "gnews_new_articles",
                topic=search_topic,
                new=len(new_articles),
                skipped_duplicates=len(articles) - len(new_articles),
            )

            for article in new_articles:
                if _shutdown:
                    break
                try:
                    message = build_article_message(article, topic=search_topic)

                    if not validate_article_message(message):
                        logger.warning("invalid_article_schema", url=article.get("url"))
                        continue

                    payload = serialize_tweet(message)
                    kafka_producer.produce(
                        topic=topic,
                        key=message["article_id"].encode("utf-8"),
                        value=payload,
                        callback=_delivery_report,
                    )
                    kafka_producer.poll(0)

                    seen_urls.add(article.get("url", ""))
                    article_count += 1

                    logger.debug(
                        "article_produced",
                        article_id=message["article_id"],
                        source=message["source_name"],
                        title_preview=message["title"][:80],
                    )

                except KafkaException as exc:
                    logger.error("kafka_produce_error", error=str(exc))
                except Exception as exc:  # noqa: BLE001
                    logger.error("article_processing_error", error=str(exc))

        if article_count > 0:
            logger.info(
                "poll_cycle_complete",
                total_published=article_count,
                next_poll_in_sec=gnews_cfg.poll_interval,
            )

        # Wait for next poll cycle — check shutdown flag every second
        for _ in range(gnews_cfg.poll_interval):
            if _shutdown:
                break
            time.sleep(1)

    # Graceful shutdown
    logger.info("flushing_kafka_producer")
    kafka_producer.flush(timeout=30)
    logger.info("gnews_producer_stopped", total_articles=article_count)
