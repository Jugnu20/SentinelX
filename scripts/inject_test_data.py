"""
scripts/inject_test_data.py

Quick helper to inject mock crisis data into news-raw and raw-social
to verify the SentinelX pipeline is working.

Usage:
    python scripts/inject_test_data.py
"""

import json
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

# Topics
RAW_NEWS = "news-raw"
RAW_SOCIAL = "raw-social"
BOOTSTRAP_SERVERS = "localhost:9092"

def _delivery_report(err, msg):
    if err:
        print(f"FAILED: {err}")
    else:
        print(f"Success: {msg.topic()} [{msg.partition()}]")

def inject():
    p = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    
    # 1. Mock NEWS article (Earthquake)
    news_article = {
        "article_id": "test-news-001",
        "title": "Major Earthquake Shakes Region; Emergency Declared",
        "description": "A magnitude 7.2 earthquake hit the coast this morning. Emergency services are on the scene.",
        "content": "A magnitude 7.2 earthquake hit the coast this morning. Emergency services are on the scene. Authorities have declared a state of emergency as search and rescue operations begin.",
        "url": "https://news.example.com/earthquake-today",
        "image": "https://news.example.com/earthquake.jpg",
        "published_at": datetime.now(timezone.utc).isoformat(),
        "source_name": "MockNews",
        "source_url": "https://news.example.com",
        "topic": "natural disaster",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    
    # 2. Mock SOCIAL post (Wildfire report)
    social_post = {
        "article_id": "test-social-001",
        "title": "Wildfire spreading fast near the hills",
        "description": "I can see smoke from my balcony! The wildfire is spreading fast. #wildfire #emergency",
        "content": "I can see smoke from my balcony! The wildfire is spreading fast. Stay safe everyone! #wildfire #emergency",
        "url": "https://social.example.com/post/123",
        "image": "https://social.example.com/fire.jpg", 
        "published_at": datetime.now(timezone.utc).isoformat(),
        "source_name": "MockSocial",
        "source_url": "https://social.example.com",
        "topic": "wildfire",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }

    print(f"Injecting test data into {BOOTSTRAP_SERVERS}...")
    
    # Produce News
    p.produce(RAW_NEWS, key="test-news-001", value=json.dumps(news_article).encode('utf-8'), callback=_delivery_report)
    
    # Produce Social
    p.produce(RAW_SOCIAL, key="test-social-001", value=json.dumps(social_post).encode('utf-8'), callback=_delivery_report)
    
    p.flush()
    print("Injection complete.")

if __name__ == "__main__":
    inject()
