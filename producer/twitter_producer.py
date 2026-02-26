"""
producer/twitter_producer.py

Real-time Twitter filtered stream → Kafka pipeline.

Uses:
  - tweepy.StreamingClient  (Twitter API v2 filtered stream)
  - confluent_kafka.Producer (async Kafka publish with delivery callbacks)

Flow:
  1. Build stream filters from configured keywords
  2. On each tweet event → serialize → produce to 'tweets-raw' Kafka topic
  3. Exponential backoff reconnection on errors
"""

import signal
import sys
import time
from typing import Optional

import tweepy
from confluent_kafka import Producer, KafkaException

from producer.config import TwitterConfig, KafkaProducerConfig
from kafka.serializers import build_tweet_message, serialize_tweet, validate_tweet_message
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


# ── Tweepy Streaming Client ───────────────────────────────────────────────────

class TweetStreamHandler(tweepy.StreamingClient):
    """
    Handles incoming tweets from the Twitter v2 Filtered Stream endpoint
    and publishes them to the raw Kafka topic.
    """

    def __init__(
        self,
        twitter_cfg: TwitterConfig,
        kafka_producer: Producer,
        kafka_topic: str,
    ):
        super().__init__(
            bearer_token=twitter_cfg.bearer_token,
            wait_on_rate_limit=True,
            max_retries=5,
        )
        self._producer = kafka_producer
        self._topic = kafka_topic
        self._tweet_count = 0

    # ── tweepy callbacks ──────────────────────────────────────────────────────

    def on_tweet(self, tweet: tweepy.Tweet) -> None:
        """Called for every streamed tweet."""
        try:
            message = build_tweet_message(tweet)

            if not validate_tweet_message(message):
                logger.warning("invalid_tweet_schema", tweet_id=str(tweet.id))
                return

            payload = serialize_tweet(message)
            self._producer.produce(
                topic=self._topic,
                key=str(tweet.id).encode("utf-8"),
                value=payload,
                callback=_delivery_report,
            )
            # Poll to trigger delivery callbacks; non-blocking (timeout=0)
            self._producer.poll(0)

            self._tweet_count += 1
            if self._tweet_count % 50 == 0:
                logger.info("tweets_ingested", count=self._tweet_count)
            else:
                logger.debug(
                    "tweet_produced",
                    tweet_id=message["tweet_id"],
                    text_preview=message["text"][:80],
                )

        except KafkaException as exc:
            logger.error("kafka_produce_error", error=str(exc))
        except Exception as exc:  # noqa: BLE001
            logger.error("tweet_processing_error", error=str(exc))

    def on_errors(self, errors) -> None:
        logger.error("twitter_stream_errors", errors=errors)

    def on_connection_error(self) -> None:
        logger.warning("twitter_connection_error_reconnecting")

    def on_disconnect(self) -> None:
        logger.warning("twitter_stream_disconnected")
        # Flush pending Kafka messages before reconnect
        self._producer.flush(timeout=10)


# ── Stream rule management ────────────────────────────────────────────────────

def _clear_existing_rules(client: TweetStreamHandler) -> None:
    """Remove all existing stream filter rules."""
    existing = client.get_rules()
    if existing.data:
        rule_ids = [rule.id for rule in existing.data]
        client.delete_rules(rule_ids)
        logger.info("stream_rules_cleared", count=len(rule_ids))


def _build_filter_rule(keywords: list[str], lang: str) -> str:
    """
    Combine keywords into a single Twitter stream rule.
    Example: '(bitcoin OR ethereum OR AI) lang:en -is:retweet'
    """
    kw_expr = " OR ".join(keywords)
    rule = f"({kw_expr}) lang:{lang} -is:retweet -is:nullcast"
    return rule


def setup_stream_rules(client: TweetStreamHandler, cfg: TwitterConfig) -> None:
    """Replace all stream rules with the configured keyword filter."""
    _clear_existing_rules(client)
    rule_text = _build_filter_rule(cfg.keywords, cfg.lang)
    response = client.add_rules(tweepy.StreamRule(rule_text))
    if response.errors:
        raise RuntimeError(f"Failed to add stream rules: {response.errors}")
    logger.info("stream_rules_set", rule=rule_text)


# ── Entry point ───────────────────────────────────────────────────────────────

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


_shutdown = False


def _handle_signal(sig, frame):
    global _shutdown
    logger.info("shutdown_signal_received", signal=sig)
    _shutdown = True


def run_producer(
    twitter_cfg: Optional[TwitterConfig] = None,
    kafka_cfg: Optional[KafkaProducerConfig] = None,
) -> None:
    """Main producer loop — streams tweets and publishes to Kafka."""
    global _shutdown

    if twitter_cfg is None:
        twitter_cfg = TwitterConfig.from_env()
    if kafka_cfg is None:
        kafka_cfg = KafkaProducerConfig.from_env()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    kafka_producer = build_kafka_producer(kafka_cfg)
    stream_client = TweetStreamHandler(
        twitter_cfg=twitter_cfg,
        kafka_producer=kafka_producer,
        kafka_topic=kafka_cfg.topic_raw,
    )

    setup_stream_rules(stream_client, twitter_cfg)

    backoff = 1.0
    max_backoff = 64.0

    logger.info(
        "producer_starting",
        keywords=twitter_cfg.keywords,
        topic=kafka_cfg.topic_raw,
    )

    while not _shutdown:
        try:
            stream_client.filter(
                tweet_fields=[
                    "id",
                    "text",
                    "author_id",
                    "created_at",
                    "lang",
                    "source",
                    "public_metrics",
                ],
                threaded=False,
            )
            backoff = 1.0  # Reset backoff on clean exit
        except tweepy.TweepyException as exc:
            logger.error("tweepy_error", error=str(exc), backoff=backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)
        except Exception as exc:  # noqa: BLE001
            logger.error("unexpected_producer_error", error=str(exc), backoff=backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)

    # Graceful shutdown
    logger.info("flushing_kafka_producer")
    kafka_producer.flush(timeout=30)
    logger.info("producer_stopped")
