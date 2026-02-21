"""
producer/config.py
Loads and validates all configuration from environment variables.
"""

import os
from dataclasses import dataclass, field
from typing import List
from dotenv import load_dotenv

load_dotenv()


@dataclass
class GNewsConfig:
    api_key: str
    topics: list
    lang: str
    country: str
    max_articles: int
    poll_interval: int          # seconds between API polls

    @classmethod
    def from_env(cls) -> "GNewsConfig":
        api_key = os.getenv("GNEWS_API_KEY", "")
        if not api_key:
            raise ValueError(
                "GNEWS_API_KEY is required. "
                "Get a free key at https://gnews.io"
            )

        topics_raw = os.getenv(
            "GNEWS_TOPICS",
            "artificial intelligence,technology,cybersecurity,python,data science",
        )
        topics = [t.strip() for t in topics_raw.split(",") if t.strip()]

        return cls(
            api_key=api_key,
            topics=topics,
            lang=os.getenv("GNEWS_LANG", "en"),
            country=os.getenv("GNEWS_COUNTRY", "us"),
            max_articles=int(os.getenv("GNEWS_MAX_ARTICLES", "10")),
            poll_interval=int(os.getenv("GNEWS_POLL_INTERVAL", "900")),  # 15 min default
        )


@dataclass
class MediastackConfig:
    api_key: str
    topics: list
    languages: str
    countries: str
    max_articles: int
    poll_interval: int

    @classmethod
    def from_env(cls) -> "MediastackConfig":
        api_key = os.getenv("MEDIASTACK_API_KEY", "")
        if not api_key:
            raise ValueError(
                "MEDIASTACK_API_KEY is required. "
                "Get a free key at https://mediastack.com"
            )

        topics_raw = os.getenv(
            "MEDIASTACK_TOPICS",
            "artificial intelligence,technology,cybersecurity,python,data science",
        )
        topics = [t.strip() for t in topics_raw.split(",") if t.strip()]

        return cls(
            api_key=api_key,
            topics=topics,
            languages=os.getenv("MEDIASTACK_LANGUAGES", "en"),
            countries=os.getenv("MEDIASTACK_COUNTRIES", "us,gb"),
            max_articles=int(os.getenv("MEDIASTACK_MAX_ARTICLES", "10")),
            poll_interval=int(os.getenv("MEDIASTACK_POLL_INTERVAL", "900")),
        )


@dataclass
class KafkaProducerConfig:
    bootstrap_servers: str
    topic_raw: str
    topic_processed: str
    retries: int
    batch_size: int
    linger_ms: int

    @classmethod
    def from_env(cls) -> "KafkaProducerConfig":
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic_raw=os.getenv("KAFKA_TOPIC_RAW", "news-raw"),
            topic_processed=os.getenv("KAFKA_TOPIC_PROCESSED", "news-processed"),
            retries=int(os.getenv("KAFKA_PRODUCER_RETRIES", "5")),
            batch_size=int(os.getenv("KAFKA_PRODUCER_BATCH_SIZE", "16384")),
            linger_ms=int(os.getenv("KAFKA_PRODUCER_LINGER_MS", "100")),
        )


@dataclass
class KafkaConsumerConfig:
    bootstrap_servers: str
    topic_raw: str
    topic_processed: str
    group_id: str
    auto_offset_reset: str
    enable_auto_commit: bool
    max_poll_records: int

    @classmethod
    def from_env(cls) -> "KafkaConsumerConfig":
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic_raw=os.getenv("KAFKA_TOPIC_RAW", "news-raw"),
            topic_processed=os.getenv("KAFKA_TOPIC_PROCESSED", "news-processed"),
            group_id=os.getenv("KAFKA_CONSUMER_GROUP", "sentinelx-consumer-group"),
            auto_offset_reset=os.getenv("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "latest"),
            enable_auto_commit=os.getenv(
                "KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "true"
            ).lower()
            == "true",
            max_poll_records=int(os.getenv("KAFKA_CONSUMER_MAX_POLL_RECORDS", "100")),
        )
