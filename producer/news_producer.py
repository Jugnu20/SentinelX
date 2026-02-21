"""
producer/news_producer.py

Unified dual-source news producer: GNews + Mediastack → Kafka.

Architecture
------------
  - Both APIs are polled on a shared timer (GNEWS_POLL_INTERVAL)
  - A single shared `seen_urls` set deduplicates across BOTH sources
  - One Kafka Producer instance is shared between both fetchers
  - Articles from both sources use the same schema (build_article_message)
  - `source_api` field added to each article so downstream consumers
    can filter by origin (gnews | mediastack)

Free-tier quota summary
-----------------------
  GNews      : 100 req/day  → 1 req/topic/cycle, default 15 min cycle
  Mediastack : 500 req/month (~16/day) → 1 req/topic/cycle

Combined safe config (free tiers):
  2 topics, 15-min poll → ~192 GNews req/day [needs Basic plan for GNews]
  For free GNews: keep to 1-2 topics, poll every 30 min
"""

import signal
import time
from typing import Optional, Set

import requests
from confluent_kafka import Producer, KafkaException

from producer.config import GNewsConfig, MediastackConfig, KafkaProducerConfig
from kafka.serializers import build_article_message, validate_article_message, serialize_tweet
from utils.logger import get_logger

logger = get_logger(__name__)

GNEWS_URL       = "https://gnews.io/api/v4/search"
MEDIASTACK_URL  = "http://api.mediastack.com/v1/news"   # Free tier = HTTP only


# ── Delivery callback ─────────────────────────────────────────────────────────

def _delivery_report(err, msg) -> None:
    if err:
        logger.error("kafka_delivery_failed", topic=msg.topic(), error=str(err))
    else:
        logger.debug("kafka_delivery_success", topic=msg.topic(), offset=msg.offset())


# ── Kafka producer ────────────────────────────────────────────────────────────

def build_kafka_producer(cfg: KafkaProducerConfig) -> Producer:
    p = Producer({
        "bootstrap.servers": cfg.bootstrap_servers,
        "retries":           cfg.retries,
        "batch.size":        cfg.batch_size,
        "linger.ms":         cfg.linger_ms,
        "acks":              "all",
        "enable.idempotence": True,
        "compression.type":  "snappy",
        "delivery.timeout.ms": 30000,
    })
    logger.info("kafka_producer_created", bootstrap=cfg.bootstrap_servers)
    return p


# ── Fetchers ──────────────────────────────────────────────────────────────────

def fetch_from_gnews(topic: str, cfg: GNewsConfig) -> list[dict]:
    """Fetch articles from GNews for one topic. Returns normalised dicts."""
    try:
        r = requests.get(GNEWS_URL, params={
            "q":       topic,
            "token":   cfg.api_key,
            "lang":    cfg.lang,
            "country": cfg.country,
            "max":     cfg.max_articles,
            "sortby":  "publishedAt",
        }, timeout=15)
        r.raise_for_status()
        articles = r.json().get("articles", [])
        logger.info("gnews_fetch_success", topic=topic, count=len(articles))
        # tag the source so downstream knows where this came from
        for a in articles:
            a["_source_api"] = "gnews"
        return articles
    except requests.exceptions.HTTPError as exc:
        logger.error("gnews_http_error", topic=topic, status=exc.response.status_code, error=str(exc))
    except requests.exceptions.RequestException as exc:
        logger.error("gnews_request_error", topic=topic, error=str(exc))
    return []


def fetch_from_mediastack(topic: str, cfg: MediastackConfig) -> list[dict]:
    """
    Fetch articles from Mediastack for one topic.
    Normalises to the same structure as GNews articles so build_article_message
    can handle both transparently.
    """
    try:
        r = requests.get(MEDIASTACK_URL, params={
            "access_key": cfg.api_key,
            "keywords":   topic,
            "languages":  cfg.languages,
            "countries":  cfg.countries,
            "limit":      cfg.max_articles,
            "sort":       "published_desc",
        }, timeout=15)
        r.raise_for_status()
        raw_articles = r.json().get("data", [])
        logger.info("mediastack_fetch_success", topic=topic, count=len(raw_articles))

        # Normalise to GNews-compatible structure
        normalised = []
        for a in raw_articles:
            normalised.append({
                "title":       a.get("title", ""),
                "description": a.get("description", "") or "",
                "content":     a.get("description", "") or "",   # Mediastack free = no full content
                "url":         a.get("url", ""),
                "image":       a.get("image", "") or "",
                "publishedAt": a.get("published_at", ""),
                "source": {
                    "name": a.get("source", ""),
                    "url":  "",
                },
                "_source_api": "mediastack",
            })
        return normalised
    except requests.exceptions.HTTPError as exc:
        logger.error("mediastack_http_error", topic=topic, status=exc.response.status_code, error=str(exc))
    except requests.exceptions.RequestException as exc:
        logger.error("mediastack_request_error", topic=topic, error=str(exc))
    return []


# ── Publish helper ────────────────────────────────────────────────────────────

def _publish_articles(
    articles: list[dict],
    topic_query: str,
    kafka_topic: str,
    kafka_producer: Producer,
    seen_urls: Set[str],
) -> int:
    """Deduplicate, build, validate, and publish articles to Kafka. Returns count published."""
    count = 0
    new_articles = [a for a in articles if a.get("url") not in seen_urls]
    skipped = len(articles) - len(new_articles)
    if skipped:
        logger.debug("articles_deduped", skipped=skipped, topic=topic_query)

    for article in new_articles:
        try:
            message = build_article_message(article, topic=topic_query)
            # Carry the source API tag through to the processed message
            message["source_api"] = article.get("_source_api", "unknown")

            if not validate_article_message(message):
                logger.warning("invalid_article_skipped", url=article.get("url"))
                continue

            kafka_producer.produce(
                topic=kafka_topic,
                key=message["article_id"].encode("utf-8"),
                value=serialize_tweet(message),
                callback=_delivery_report,
            )
            kafka_producer.poll(0)

            seen_urls.add(article.get("url", ""))
            count += 1

            logger.debug(
                "article_produced",
                article_id=message["article_id"],
                source_api=message["source_api"],
                source_name=message["source_name"],
                title_preview=message["title"][:80],
            )

        except KafkaException as exc:
            logger.error("kafka_produce_error", error=str(exc))
        except Exception as exc:  # noqa: BLE001
            logger.error("article_processing_error", error=str(exc))

    return count


# ── Graceful shutdown ─────────────────────────────────────────────────────────

_shutdown = False


def _handle_signal(sig, frame) -> None:
    global _shutdown
    logger.info("shutdown_signal_received", signal=sig)
    _shutdown = True


# ── Unified producer loop ─────────────────────────────────────────────────────

def run_news_producer(
    gnews_cfg: Optional[GNewsConfig] = None,
    mediastack_cfg: Optional[MediastackConfig] = None,
    kafka_cfg: Optional[KafkaProducerConfig] = None,
) -> None:
    """
    Poll both GNews and Mediastack on each cycle and publish to Kafka.
    Articles are deduplicated across BOTH sources by URL.

    At least one of gnews_cfg / mediastack_cfg must be provided (or loadable
    from env). The other is optional — if its env key is missing it is skipped.
    """
    global _shutdown
    _shutdown = False

    if kafka_cfg is None:
        kafka_cfg = KafkaProducerConfig.from_env()

    # Load configs — skip source gracefully if key is missing
    if gnews_cfg is None:
        try:
            gnews_cfg = GNewsConfig.from_env()
        except ValueError as e:
            logger.warning("gnews_disabled", reason=str(e))
            gnews_cfg = None

    if mediastack_cfg is None:
        try:
            mediastack_cfg = MediastackConfig.from_env()
        except ValueError as e:
            logger.warning("mediastack_disabled", reason=str(e))
            mediastack_cfg = None

    if gnews_cfg is None and mediastack_cfg is None:
        raise RuntimeError("Both GNews and Mediastack are disabled — set at least one API key.")

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    kafka_producer = build_kafka_producer(kafka_cfg)
    kafka_topic    = kafka_cfg.topic_raw

    # Shared deduplication across both APIs
    seen_urls: Set[str] = set()
    total_count = 0

    # Use the shorter poll interval between enabled sources
    intervals = [c.poll_interval for c in [gnews_cfg, mediastack_cfg] if c]
    poll_interval = min(intervals)

    logger.info(
        "unified_news_producer_starting",
        sources=[s for s, c in [("gnews", gnews_cfg), ("mediastack", mediastack_cfg)] if c],
        poll_interval_sec=poll_interval,
        kafka_topic=kafka_topic,
    )

    while not _shutdown:
        cycle_count = 0

        # ── GNews ──────────────────────────────────────────────────────
        if gnews_cfg:
            for topic in gnews_cfg.topics:
                if _shutdown:
                    break
                articles = fetch_from_gnews(topic, gnews_cfg)
                cycle_count += _publish_articles(
                    articles, topic, kafka_topic, kafka_producer, seen_urls
                )

        # ── Mediastack ─────────────────────────────────────────────────
        if mediastack_cfg:
            for topic in mediastack_cfg.topics:
                if _shutdown:
                    break
                articles = fetch_from_mediastack(topic, mediastack_cfg)
                cycle_count += _publish_articles(
                    articles, topic, kafka_topic, kafka_producer, seen_urls
                )

        total_count += cycle_count
        logger.info(
            "poll_cycle_complete",
            cycle_new=cycle_count,
            total_published=total_count,
            next_poll_in_sec=poll_interval,
        )

        # Interruptible sleep
        for _ in range(poll_interval):
            if _shutdown:
                break
            time.sleep(1)

    logger.info("flushing_kafka_producer")
    kafka_producer.flush(timeout=30)
    logger.info("news_producer_stopped", total_articles=total_count)
