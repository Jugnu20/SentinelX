"""
consumer/tweet_consumer.py

Kafka consumer loop:
  - Reads from 'posts-raw' topic
  - Calls processor.process_post()
  - Publishes enriched data to 'posts-processed' topic
  - Handles graceful shutdown on SIGINT / SIGTERM
"""

import json
import signal
import sys
from typing import Optional

from confluent_kafka import Consumer, Producer, KafkaException, KafkaError

from producer.config import KafkaConsumerConfig, KafkaProducerConfig
from kafka.serializers import deserialize_tweet, serialize_tweet, validate_article_message
from consumer.processor import process_post
from utils.logger import get_logger

logger = get_logger(__name__)

_shutdown = False


def _handle_signal(sig, frame) -> None:
    global _shutdown
    logger.info("shutdown_signal_received", signal=sig)
    _shutdown = True


def _delivery_report(err, msg) -> None:
    if err:
        logger.error(
            "kafka_delivery_failed",
            topic=msg.topic(),
            error=str(err),
        )
    else:
        logger.debug(
            "processed_post_delivered",
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
        )


def build_consumer(cfg: KafkaConsumerConfig) -> Consumer:
    consumer_config = {
        "bootstrap.servers": cfg.bootstrap_servers,
        "group.id": cfg.group_id,
        "auto.offset.reset": cfg.auto_offset_reset,
        "enable.auto.commit": cfg.enable_auto_commit,
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 45000,
        "heartbeat.interval.ms": 10000,
    }
    consumer = Consumer(consumer_config)
    logger.info(
        "kafka_consumer_created",
        bootstrap=cfg.bootstrap_servers,
        group=cfg.group_id,
    )
    return consumer


def build_producer(cfg: KafkaProducerConfig) -> Producer:
    producer_config = {
        "bootstrap.servers": cfg.bootstrap_servers,
        "acks": "all",
        "retries": cfg.retries,
        "compression.type": "snappy",
    }
    return Producer(producer_config)


def run_consumer(
    consumer_cfg: Optional[KafkaConsumerConfig] = None,
    producer_cfg: Optional[KafkaProducerConfig] = None,
) -> None:
    """Main consumer loop."""
    global _shutdown

    if consumer_cfg is None:
        consumer_cfg = KafkaConsumerConfig.from_env()
    if producer_cfg is None:
        producer_cfg = KafkaProducerConfig.from_env()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    consumer = build_consumer(consumer_cfg)
    producer = build_producer(producer_cfg)

    consumer.subscribe(
        [consumer_cfg.topic_raw],
        on_assign=lambda c, parts: logger.info(
            "partitions_assigned",
            partitions=[p.partition for p in parts],
        ),
        on_revoke=lambda c, parts: logger.info(
            "partitions_revoked",
            partitions=[p.partition for p in parts],
        ),
    )

    logger.info(
        "consumer_starting",
        topic=consumer_cfg.topic_raw,
        output_topic=consumer_cfg.topic_processed,
    )

    processed_count = 0
    error_count = 0

    try:
        while not _shutdown:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(
                        "partition_eof",
                        partition=msg.partition(),
                        offset=msg.offset(),
                    )
                else:
                    logger.error("consumer_error", error=str(msg.error()))
                    error_count += 1
                continue

            try:
                raw = deserialize_tweet(msg.value())

                if not validate_article_message(raw):
                    logger.warning(
                        "invalid_article_skipped",
                        article_id=raw.get("article_id"),
                    )
                    continue

                enriched = process_post(raw)

                # Publish to processed topic
                producer.produce(
                    topic=consumer_cfg.topic_processed,
                    key=enriched["article_id"].encode("utf-8"),
                    value=serialize_tweet(enriched),
                    callback=_delivery_report,
                )
                producer.poll(0)

                processed_count += 1
                if processed_count % 100 == 0:
                    logger.info("consumer_progress", processed=processed_count)
                else:
                    logger.debug(
                        "post_processed",
                        post_id=enriched["post_id"],
                        subreddit=enriched.get("subreddit"),
                        engagement=enriched.get("engagement_tier"),
                    )

            except Exception as exc:  # noqa: BLE001
                logger.error("message_processing_error", error=str(exc))
                error_count += 1

    finally:
        logger.info(
            "consumer_shutdown",
            processed=processed_count,
            errors=error_count,
        )
        consumer.close()
        producer.flush(timeout=30)
        logger.info("consumer_stopped")
