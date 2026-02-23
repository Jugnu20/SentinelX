"""
services/risk/main.py

Risk Scoring Kafka microservice.

Consumes:  enriched-nlp
Produces:  enriched-risk
           alerts-high-priority  (if alert_level == "HIGH")
"""

from confluent_kafka import Consumer, Producer, KafkaException
import json
import os
import signal
import sys

from shared.logging_config import get_logger
from shared.metrics import get_metrics, start_metrics_server

# Ensure project root is on path when run inside Docker
sys.path.insert(0, "/app")

logger = get_logger("risk-service")
metrics = get_metrics("risk-service")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

from config.topics import ENRICHED_NLP, ENRICHED_RISK, ALERTS_HIGH_PRIORITY
from services.risk.scorer import RiskScorer

_shutdown = False


def _handle_signal(sig, frame):
    global _shutdown
    _shutdown = True
    logger.info(f"Signal {sig} — shutting down")


def _delivery_report(err, msg):
    if err:
        logger.error(f"Delivery failed: {msg.topic()} — {err}")


def run():
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    # Start Prometheus metrics server
    start_metrics_server(port=9090)
    logger.info("Metrics server started on port 9090")

    scorer   = RiskScorer()
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-risk-service",
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
    })
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "compression.type": "snappy",
    })

    consumer.subscribe([ENRICHED_NLP])
    logger.info(f"Risk scorer ready — consuming {ENRICHED_NLP}")

    total = 0
    while not _shutdown:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue

        try:
            event = json.loads(msg.value().decode("utf-8"))
            scored = scorer.score(event)

            payload = json.dumps(scored, default=str).encode("utf-8")
            key     = scored.get("article_id", "?").encode("utf-8")

            # Always publish to enriched-risk
            producer.produce(
                topic=ENRICHED_RISK,
                key=key,
                value=payload,
                callback=_delivery_report,
            )

            # Also publish HIGH alerts to the priority topic
            if scored["alert_level"] == "HIGH":
                producer.produce(
                    topic=ALERTS_HIGH_PRIORITY,
                    key=key,
                    value=payload,
                    callback=_delivery_report,
                )
                logger.warning(
                    f"🚨 HIGH ALERT | {scored.get('crisis_type')} "
                    f"score={scored['risk_score']} | {scored.get('title', '')[:80]}"
                )

            producer.poll(0)
            total += 1
            metrics.record_processed(crisis_type=scored.get("crisis_type", "unknown"))
            
            logger.info(
                "risk_scored",
                extra={
                    "article_id": scored.get("article_id"), 
                    "alert_level": scored["alert_level"], 
                    "score": scored["risk_score"]
                }
            )

        except Exception as exc:
            logger.error(f"Risk scoring error: {exc}", exc_info=True)
            metrics.record_error("risk_scoring_error")

    producer.flush(30)
    consumer.close()
    logger.info(f"Risk service stopped — total scored: {total}")


if __name__ == "__main__":
    run()
