"""
producer/reddit_producer.py

Real-time Reddit → Kafka pipeline.

Uses:
  - praw.Reddit + subreddit.stream.submissions()  (Reddit API v2)
  - confluent_kafka.Producer                       (async Kafka publish)

Flow:
  1. Connect to Reddit via PRAW (read-only, script-type app)
  2. Open a combined stream across all configured subreddits
  3. On each new post → build_post_message → serialize → produce to 'posts-raw'
  4. Reconnect with exponential backoff on stream errors
"""

import signal
import time
from typing import Optional

import praw
from confluent_kafka import Producer, KafkaException

from producer.config import RedditConfig, KafkaProducerConfig
from kafka.serializers import build_post_message, validate_post_message, serialize_tweet
from shared.logging_config import get_logger

logger = get_logger(__name__)


# ── Delivery callback ─────────────────────────────────────────────────────────

def _delivery_report(err, msg) -> None:
    """Called by confluent-kafka after each message is delivered or fails."""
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
            partition=msg.partition(),
            offset=msg.offset(),
        )


# ── Kafka producer factory ────────────────────────────────────────────────────

def build_kafka_producer(cfg: KafkaProducerConfig) -> Producer:
    """Create and return a configured confluent-kafka Producer."""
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


# ── Graceful shutdown ─────────────────────────────────────────────────────────

_shutdown = False


def _handle_signal(sig, frame) -> None:
    global _shutdown
    logger.info("shutdown_signal_received", signal=sig)
    _shutdown = True


# ── Main producer loop ────────────────────────────────────────────────────────

def run_reddit_producer(
    reddit_cfg: Optional[RedditConfig] = None,
    kafka_cfg: Optional[KafkaProducerConfig] = None,
) -> None:
    """
    Stream new Reddit posts from configured subreddits and publish to Kafka.

    Args:
        reddit_cfg: Reddit API config. Loaded from env if not provided.
        kafka_cfg:  Kafka producer config. Loaded from env if not provided.
    """
    global _shutdown
    _shutdown = False

    if reddit_cfg is None:
        reddit_cfg = RedditConfig.from_env()
    if kafka_cfg is None:
        kafka_cfg = KafkaProducerConfig.from_env()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    # Build PRAW read-only client
    reddit = praw.Reddit(
        client_id=reddit_cfg.client_id,
        client_secret=reddit_cfg.client_secret,
        user_agent=reddit_cfg.user_agent,
    )
    reddit.read_only = True

    kafka_producer = build_kafka_producer(kafka_cfg)
    topic = kafka_cfg.topic_raw

    # Combine multiple subreddits into one stream using + notation
    subreddit_str = "+".join(reddit_cfg.subreddits)
    subreddit = reddit.subreddit(subreddit_str)

    logger.info(
        "reddit_producer_starting",
        subreddits=reddit_cfg.subreddits,
        topic=topic,
    )

    post_count = 0
    backoff = 1.0
    max_backoff = 64.0

    while not _shutdown:
        try:
            for submission in subreddit.stream.submissions(
                skip_existing=True,
                pause_after=-1,  # non-blocking — yields None when no new posts
            ):
                if _shutdown:
                    break

                if submission is None:
                    # No new posts right now — poll Kafka delivery callbacks
                    kafka_producer.poll(0)
                    continue

                try:
                    message = build_post_message(submission)

                    if not validate_post_message(message):
                        logger.warning("invalid_post_schema", post_id=submission.id)
                        continue

                    payload = serialize_tweet(message)
                    kafka_producer.produce(
                        topic=topic,
                        key=message["post_id"].encode("utf-8"),
                        value=payload,
                        callback=_delivery_report,
                    )
                    kafka_producer.poll(0)

                    post_count += 1
                    if post_count % 20 == 0:
                        logger.info("posts_ingested", count=post_count, topic=topic)
                    else:
                        logger.debug(
                            "post_produced",
                            post_id=message["post_id"],
                            subreddit=message["subreddit"],
                            title_preview=message["title"][:80],
                        )

                except KafkaException as exc:
                    logger.error("kafka_produce_error", error=str(exc))
                except Exception as exc:  # noqa: BLE001
                    logger.error("post_processing_error", error=str(exc))

            backoff = 1.0  # Reset after clean stream exit

        except Exception as exc:  # noqa: BLE001
            logger.error(
                "reddit_stream_error",
                error=str(exc),
                backoff=backoff,
            )
            if not _shutdown:
                time.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

    # Graceful shutdown
    logger.info("flushing_kafka_producer")
    kafka_producer.flush(timeout=30)
    logger.info("reddit_producer_stopped", total_posts=post_count)
