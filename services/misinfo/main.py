"""
services/misinfo/main.py

Misinformation Detection Kafka microservice.

Consumes:  enriched-nlp
Produces:  enriched-misinfo
           alerts-high-priority  (if misinfo_flag is True, tagged MISINFO)
"""

import json
import os
import signal
import sys
import logging

from confluent_kafka import Consumer, Producer

sys.path.insert(0, "/app")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("misinfo.service")

BOOTSTRAP  = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "16"))
MAX_WAIT_S = 2.0

import time
from config.topics import ENRICHED_NLP, ENRICHED_MISINFO, ALERTS_HIGH_PRIORITY
from services.misinfo.detector import MisinfoDetector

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

    logger.info("Loading MisinfoDetector...")
    detector = MisinfoDetector()

    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-misinfo-service",
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "compression.type": "snappy"})
    consumer.subscribe([ENRICHED_NLP])
    logger.info(f"Misinfo service ready — consuming {ENRICHED_NLP}")

    buffer = []
    batch_start = time.time()
    total = 0

    while not _shutdown:
        msg = consumer.poll(timeout=0.5)
        if msg is not None and not msg.error():
            try:
                buffer.append(json.loads(msg.value().decode("utf-8")))
            except Exception:
                pass

        elapsed = time.time() - batch_start
        if buffer and (len(buffer) >= BATCH_SIZE or elapsed >= MAX_WAIT_S):
            results = detector.batch_analyze(buffer)
            for event in results:
                key     = event.get("article_id", "?").encode("utf-8")
                payload = json.dumps(event, default=str).encode("utf-8")

                producer.produce(topic=ENRICHED_MISINFO, key=key, value=payload, callback=_delivery)

                if event.get("misinfo_flag"):
                    alert = {**event, "alert_tag": "MISINFO"}
                    producer.produce(
                        topic=ALERTS_HIGH_PRIORITY,
                        key=key,
                        value=json.dumps(alert, default=str).encode("utf-8"),
                        callback=_delivery,
                    )
                    logger.warning(f"🚩 MISINFO FLAG | {event.get('title', '')[:80]} | conf={event['misinfo_confidence']}")

            producer.poll(0)
            total += len(buffer)
            logger.info(f"Misinfo batch {len(buffer)} processed | total={total}")
            buffer.clear()
            batch_start = time.time()

    producer.flush(30)
    consumer.close()
    logger.info(f"Misinfo service stopped — total: {total}")


if __name__ == "__main__":
    run()
