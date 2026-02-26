"""
services/briefing/main.py

AI Briefing Generator service.
Periodically aggregates high-risk events and generates situational briefings.
"""

import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from apscheduler.schedulers.background import BackgroundScheduler
from confluent_kafka import Consumer, Producer

# Ensure project root is on path
sys.path.insert(0, "/app")

from shared.logging_config import get_logger
from config.topics import ENRICHED_RISK, BRIEFINGS

logger = get_logger("briefing-service")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
BRIEFING_INTERVAL_MIN = int(os.getenv("BRIEFING_INTERVAL_MIN", "10"))

_shutdown = False

def _handle_signal(sig, frame):
    global _shutdown
    logger.info(f"Signal {sig} received — shutting down")
    _shutdown = True

def _read_latest_risk(n=50):
    """Temporary helper to read latest risk events from Kafka."""
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-briefing-service-v2",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([ENRICHED_RISK])
    
    events = []
    # Poll for a few seconds to get recent data
    deadline = time.time() + 5.0
    while time.time() < deadline and len(events) < n:
        msg = consumer.poll(0.5)
        if msg and not msg.error():
            events.append(json.loads(msg.value().decode("utf-8")))
    
    consumer.close()
    return events

def generate_briefing(producer: Producer):
    logger.info("Generating situational briefing...")
    events = _read_latest_risk(n=50)
    if not events:
        logger.info("No risk events found for briefing.")
        return

    # Filter for HIGH/MEDIUM risk
    important = [e for e in events if e.get("alert_level") in ["HIGH", "MEDIUM"]]
    if not important:
        logger.info("No high-risk events for briefing.")
        return

    # Simple aggregation logic
    crisis_counts = {}
    regions = {}
    for e in important:
        ctype = e.get("crisis_type", "unknown")
        crisis_counts[ctype] = crisis_counts.get(ctype, 0) + 1
        
        locs = e.get("locations", [])
        for l in locs:
            regions[l] = regions.get(l, 0) + 1

    # Sort and pick top
    top_crisis = sorted(crisis_counts.items(), key=lambda x: x[1], reverse=True)[:3]
    top_regions = sorted(regions.items(), key=lambda x: x[1], reverse=True)[:3]

    summary_text = f"SITUATIONAL BRIEFING - {datetime.now(timezone.utc).isoformat()}\n\n"
    summary_text += f"Total active threats monitored: {len(important)}\n"
    summary_text += "Top threat types: " + ", ".join([f"{k} ({v})" for k, v in top_crisis]) + "\n"
    summary_text += "High-activity regions: " + ", ".join([f"{k} ({v})" for k, v in top_regions]) + "\n\n"
    summary_text += "Latest Critical Highlights:\n"
    
    for e in important[:5]:
        summary_text += f"- [{e.get('alert_level')}] {e.get('title', 'No Title')[:100]}...\n"

    briefing = {
        "briefing_at": datetime.now(timezone.utc).isoformat(),
        "summary": summary_text,
        "event_count": len(important),
        "top_crisis_types": dict(top_crisis),
        "top_regions": dict(top_regions)
    }

    producer.produce(
        topic=BRIEFINGS,
        key=str(time.time()).encode("utf-8"),
        value=json.dumps(briefing).encode("utf-8")
    )
    producer.poll(0)
    logger.info("Briefing published to Kafka.")

def run():
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    
    scheduler = BackgroundScheduler()
    scheduler.add_job(generate_briefing, 'interval', minutes=BRIEFING_INTERVAL_MIN, args=[producer])
    scheduler.start()
    
    logger.info(f"Briefing service started: interval={BRIEFING_INTERVAL_MIN}min")

    # Keep main thread alive
    while not _shutdown:
        time.sleep(1)

    scheduler.shutdown()
    producer.flush()
    logger.info("Briefing service stopped.")

if __name__ == "__main__":
    run()
