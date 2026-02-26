"""
services/aggregator/main.py

Lightweight aggregator for source counting via Redis.
Consumes: news-raw, raw-social
Produces: enriched-counted
"""

import json
import os
import signal
import sys
import redis
from confluent_kafka import Consumer, Producer

# Ensure project root is on path
sys.path.insert(0, "/app")

from shared.logging_config import get_logger
from config.topics import RAW_NEWS, RAW_SOCIAL, ENRICHED_COUNTED

logger = get_logger("aggregator-service")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

_shutdown = False

def _handle_signal(sig, frame):
    global _shutdown
    logger.info(f"Signal {sig} received — shutting down")
    _shutdown = True

def run():
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-aggregator-service-v2",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": True,
    })
    
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks":              "all",
        "retries":           5,
    })

    consumer.subscribe([RAW_NEWS, RAW_SOCIAL])
    logger.info(f"Aggregator subscribed to [{RAW_NEWS}, {RAW_SOCIAL}] → {ENRICHED_COUNTED}")

    while not _shutdown:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            logger.error(f"Kafka error: {msg.error()}")
            continue

        try:
            article = json.loads(msg.value().decode("utf-8"))
            article_id = article.get("article_id")
            
            if article_id:
                # INCR source count in Redis
                key = f"article:{article_id}:source_count"
                count = r.incr(key)
                article["source_count"] = count
                
                producer.produce(
                    topic=ENRICHED_COUNTED,
                    key=article_id.encode("utf-8"),
                    value=json.dumps(article).encode("utf-8")
                )
                producer.poll(0)
                logger.debug("article_counted", article_id=article_id, count=count)

        except Exception as exc:
            logger.error(f"Aggregation failed: {exc}")

    producer.flush()
    consumer.close()
    logger.info("Aggregator service stopped")

if __name__ == "__main__":
    run()
