"""
services/geo_cluster/main.py

Geo-clustering service using DBSCAN.
Resolves locations via Nominatim with Redis caching.
Consumes: enriched-nlp
Produces: enriched-clustered
"""

import json
import os
import signal
import sys
import time
import redis
import numpy as np
from sklearn.cluster import DBSCAN
from geopy.geocoders import Nominatim
from geopy.exc import GeopyError
from confluent_kafka import Consumer, Producer

# Ensure project root is on path
sys.path.insert(0, "/app")

from shared.logging_config import get_logger
from config.topics import ENRICHED_NLP, ENRICHED_CLUSTERED

logger = get_logger("geo-cluster")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

_shutdown = False
_cluster_buffer = []
_last_cluster_time = time.time()
BUFFER_SIZE = 10
CLUSTER_INTERVAL = 30  # seconds

def _handle_signal(sig, frame):
    global _shutdown
    logger.info(f"Signal {sig} received — shutting down")
    _shutdown = True

def run():
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    geolocator = Nominatim(user_agent="sentinelx_geo_cluster")
    
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-geo-cluster-service-v2",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": True,
    })
    
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks":              "all",
        "retries":           5,
    })

    consumer.subscribe([ENRICHED_NLP])
    logger.info(f"Geo-cluster service subscribed to {ENRICHED_NLP} → {ENRICHED_CLUSTERED}")

    global _cluster_buffer, _last_cluster_time

    while not _shutdown:
        msg = consumer.poll(timeout=1.0)
        if msg is not None and not msg.error():
            try:
                event = json.loads(msg.value().decode("utf-8"))
                locations = event.get("locations", [])
                
                if locations and not (event.get("lat") and event.get("lng")):
                    # Try to geocode the first location
                    loc_str = locations[0]
                    cache_key = f"geo:{loc_str.lower()}"
                    cached = r.get(cache_key)
                    
                    if cached:
                        lat, lng = map(float, cached.split(","))
                        event["lat"], event["lng"] = lat, lng
                    else:
                        try:
                            # Rate limit: Nominatim allows 1 request per second
                            time.sleep(1.1) 
                            location = geolocator.geocode(loc_str)
                            if location:
                                lat, lng = location.latitude, location.longitude
                                event["lat"], event["lng"] = lat, lng
                                r.set(cache_key, f"{lat},{lng}", ex=86400) # 24h cache
                        except GeopyError as e:
                            logger.error(f"Geocoding error for {loc_str}: {e}")

                if event.get("lat") and event.get("lng"):
                    _cluster_buffer.append(event)
                else:
                    # Pass through without clustering if no geo info
                    producer.produce(ENRICHED_CLUSTERED, json.dumps(event).encode("utf-8"))

            except Exception as exc:
                logger.error(f"Error processing event: {exc}")

        # Periodically run DBSCAN on buffer
        now = time.time()
        if len(_cluster_buffer) >= BUFFER_SIZE or (now - _last_cluster_time >= CLUSTER_INTERVAL and _cluster_buffer):
            _run_dbscan(producer)
            _last_cluster_time = now

    producer.flush()
    consumer.close()

def _run_dbscan(producer):
    global _cluster_buffer
    if not _cluster_buffer:
        return

    coords = np.array([[e["lat"], e["lng"]] for e in _cluster_buffer])
    # eps=0.5 degrees is roughly 55km, min_samples=3 as requested
    db = DBSCAN(eps=0.5, min_samples=3).fit(coords)
    labels = db.labels_

    # Group events by cluster for reporting (optional but helpful)
    clusters_info = {}

    for i, event in enumerate(_cluster_buffer):
        cluster_id = int(labels[i])
        event["cluster_id"] = cluster_id
        
        # Publish enriched and clustered event
        producer.produce(ENRICHED_CLUSTERED, json.dumps(event).encode("utf-8"))
        
        if cluster_id != -1:
            if cluster_id not in clusters_info:
                clusters_info[cluster_id] = []
            clusters_info[cluster_id].append(event)

    logger.info(f"DBSCAN complete: {len(_cluster_buffer)} events clustered into {len(set(labels) - {-1})} clusters")
    _cluster_buffer = []

if __name__ == "__main__":
    run()
