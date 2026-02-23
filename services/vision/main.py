"""
services/vision/main.py

Vision Kafka microservice.

Consumes:  raw-social  (social posts with image_url)
Produces:  enriched-vision
"""

from confluent_kafka import Consumer, Producer
import json
import os
import signal
import sys

from shared.logging_config import get_logger
from shared.metrics import get_metrics, start_metrics_server

# Ensure project root is on path when run inside Docker
sys.path.insert(0, "/app")

logger = get_logger("vision-service")
metrics = get_metrics("vision-service")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

from config.topics import RAW_SOCIAL, ENRICHED_VISION
from services.vision.processor import VisionProcessor

_shutdown = False


def _sig(sig, frame):
    global _shutdown
    _shutdown = True


def _delivery(err, msg):
    if err:
        logger.error(f"Delivery failed: {err}")


def run():
    signal.signal(signal.SIGINT,  _sig)
    signal.signal(signal.SIGTERM, _sig)

    # Start Prometheus metrics server
    start_metrics_server(port=9090)
    logger.info("Metrics server started on port 9090")

    logger.info("Loading VisionProcessor...")
    vision = VisionProcessor()

    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-vision-service",
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "compression.type": "snappy"})
    consumer.subscribe([RAW_SOCIAL])

    logger.info(f"Vision service ready — consuming {RAW_SOCIAL} → {ENRICHED_VISION}")
    total = 0

    while not _shutdown:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue

        try:
            event   = json.loads(msg.value().decode("utf-8"))
            result  = vision.process(event)
            key     = result.get("article_id", "?").encode("utf-8")
            payload = json.dumps(result, default=str).encode("utf-8")

            producer.produce(topic=ENRICHED_VISION, key=key, value=payload, callback=_delivery)
            producer.poll(0)
            total += 1
            
            label = result.get("image_crisis_label", "unknown")
            metrics.record_processed(crisis_type=label)
            conf  = result.get("image_crisis_confidence", 0.0)
            if label not in ("no_image", "fetch_failed", "error", "normal scene"):
                logger.warning(f"🖼️  Vision {label} ({conf:.2f}) | {event.get('title', '')[:60]}")
            else:
                logger.debug(f"vision_processed | {label} | total={total}")

        except Exception as exc:
            logger.error(f"Vision error: {exc}", exc_info=True)
            metrics.record_error("vision_processing_error")

    producer.flush(30)
    consumer.close()
    logger.info(f"Vision service stopped — total: {total}")


if __name__ == "__main__":
    run()
