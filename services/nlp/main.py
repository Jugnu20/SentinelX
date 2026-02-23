"""
services/nlp/main.py

NLP Kafka microservice entrypoint.

Consumes:  news-raw, raw-social
Produces:  enriched-nlp
DLQ:       nlp-errors  (failed articles)

Flow:
  1. Poll Kafka for messages (up to 16 at a time, max 2s wait)
  2. Deserialize JSON batch
  3. Call NLPProcessor.batch_process()
  4. Publish enriched articles to enriched-nlp
  5. Route failed articles to nlp-errors DLQ
"""

import json
import os
import signal
import sys
import time

from confluent_kafka import Consumer, Producer, KafkaException, KafkaError

from shared.logging_config import get_logger
from shared.metrics import get_metrics, start_metrics_server

# Ensure project root is on path when run inside Docker
sys.path.insert(0, "/app")

logger = get_logger("nlp-service")
metrics = get_metrics("nlp-service")

BOOTSTRAP  = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "16"))
MAX_WAIT_S = 2.0          # max seconds to accumulate a batch

from config.topics import RAW_NEWS, RAW_SOCIAL, ENRICHED_NLP, NLP_ERRORS

_shutdown = False


def _handle_signal(sig, frame):
    global _shutdown
    logger.info(f"Signal {sig} received — shutting down")
    _shutdown = True


def _make_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-nlp-service",
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
        "max.poll.interval.ms": 600000,   # 10 min — NLP is slow
        "session.timeout.ms":   30000,
    })


def _make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks":              "all",
        "retries":           5,
        "compression.type":  "snappy",
    })


def _delivery_report(err, msg):
    if err:
        logger.error(f"Delivery failed: {msg.topic()} — {err}")
    else:
        logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}] @{msg.offset()}")


def run():
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    # Start Prometheus metrics server
    start_metrics_server(port=9090)
    logger.info("Metrics server started on port 9090")

    logger.info("Loading NLPProcessor (this takes ~60s on first run)...")
    from services.nlp.processor import NLPProcessor
    nlp = NLPProcessor()
    logger.info("NLPProcessor ready")

    consumer = _make_consumer()
    producer = _make_producer()
    consumer.subscribe([RAW_NEWS, RAW_SOCIAL])
    logger.info(f"Subscribed to [{RAW_NEWS}, {RAW_SOCIAL}] → publishing to {ENRICHED_NLP}")

    buffer:    list[dict] = []
    raw_msgs:  list       = []
    batch_start = time.time()
    total_processed = 0

    while not _shutdown:
        msg = consumer.poll(timeout=0.5)

        if msg is not None and msg.error() is None:
            try:
                article = json.loads(msg.value().decode("utf-8"))
                buffer.append(article)
                raw_msgs.append(msg)
            except json.JSONDecodeError as exc:
                logger.warning(f"Bad JSON on {msg.topic()}: {exc}")

        elapsed = time.time() - batch_start
        if buffer and (len(buffer) >= BATCH_SIZE or elapsed >= MAX_WAIT_S):
            t0 = time.time()
            metrics.set_batch_size(len(buffer))
            
            with metrics.timer():
                results = nlp.batch_process(buffer)
            
            processing_ms = int((time.time() - t0) * 1000)

            for article in results:
                article_id = article.get("article_id", "?")
                crisis     = article.get("crisis_type", "unknown")

                if article.get("_nlp_error"):
                    # Route to dead-letter queue
                    logger.warning(f"DLQ: {article_id} — {article['_nlp_error']}")
                    metrics.record_error("nlp_processing_error")
                    producer.produce(
                        topic=NLP_ERRORS,
                        key=article_id.encode("utf-8"),
                        value=json.dumps(article).encode("utf-8"),
                        callback=_delivery_report,
                    )
                else:
                    metrics.record_processed(crisis_type=crisis)
                    producer.produce(
                        topic=ENRICHED_NLP,
                        key=article_id.encode("utf-8"),
                        value=json.dumps(article, default=str).encode("utf-8"),
                        callback=_delivery_report,
                    )
                    logger.info(
                        "article_processed",
                        extra={
                            "article_id":        article_id,
                            "crisis_type":       crisis,
                            "processing_time_ms": processing_ms,
                        }
                    )

            producer.poll(0)
            total_processed += len(buffer)
            logger.info(f"Batch of {len(buffer)} processed in {processing_ms}ms | total={total_processed}")

            buffer.clear()
            raw_msgs.clear()
            batch_start = time.time()

    logger.info("Flushing producer...")
    producer.flush(timeout=30)
    consumer.close()
    logger.info(f"NLP service stopped — total processed: {total_processed}")


if __name__ == "__main__":
    run()
