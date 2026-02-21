"""
tests/test_producer.py
Unit tests for GNews + Mediastack article serialization and Kafka produce logic.
"""

import json
import pytest
from unittest.mock import MagicMock

from kafka.serializers import (
    build_article_message,
    serialize_tweet,
    deserialize_tweet,
    validate_article_message,
)
from producer.config import GNewsConfig, MediastackConfig, KafkaProducerConfig


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def gnews_article():
    return {
        "title": "OpenAI Releases GPT-5 with Breakthrough Capabilities",
        "description": "OpenAI announced GPT-5, a major advance in artificial intelligence.",
        "content": "The new model surpasses all previous benchmarks in reasoning...",
        "url": "https://techcrunch.com/2024/02/21/openai-gpt5",
        "image": "https://techcrunch.com/wp-content/uploads/2024/openai.jpg",
        "publishedAt": "2024-02-21T12:00:00Z",
        "source": {"name": "TechCrunch", "url": "https://techcrunch.com"},
        "_source_api": "gnews",
    }


@pytest.fixture
def mediastack_article():
    """Already-normalised Mediastack article (as produced by news_producer.py)."""
    return {
        "title": "AI safety researchers publish landmark study",
        "description": "A breakthrough in aligning language models with human values.",
        "content": "A breakthrough in aligning language models with human values.",
        "url": "https://bbc.com/news/technology/ai-safety-2024",
        "image": "",
        "publishedAt": "2024-02-21T13:00:00Z",
        "source": {"name": "BBC News", "url": ""},
        "_source_api": "mediastack",
    }


@pytest.fixture
def kafka_cfg():
    return KafkaProducerConfig(
        bootstrap_servers="localhost:9092",
        topic_raw="news-raw",
        topic_processed="news-processed",
        retries=3,
        batch_size=16384,
        linger_ms=100,
    )


# ── Config Tests ──────────────────────────────────────────────────────────────

class TestGNewsConfig:
    def test_defaults(self):
        cfg = GNewsConfig(
            api_key="k", topics=["ai"], lang="en",
            country="us", max_articles=10, poll_interval=900,
        )
        assert cfg.poll_interval == 900
        assert cfg.topics == ["ai"]


class TestMediastackConfig:
    def test_defaults(self):
        cfg = MediastackConfig(
            api_key="k", topics=["tech"], languages="en",
            countries="us,gb", max_articles=10, poll_interval=900,
        )
        assert cfg.languages == "en"
        assert cfg.countries == "us,gb"


class TestKafkaConfig:
    def test_topic_names(self, kafka_cfg):
        assert kafka_cfg.topic_raw == "news-raw"
        assert kafka_cfg.topic_processed == "news-processed"


# ── Serializer Tests ──────────────────────────────────────────────────────────

class TestBuildArticleMessage:
    def test_gnews_fields(self, gnews_article):
        msg = build_article_message(gnews_article, topic="artificial intelligence")
        assert len(msg["article_id"]) == 16
        assert msg["title"] == gnews_article["title"]
        assert msg["source_name"] == "TechCrunch"
        assert msg["topic"] == "artificial intelligence"
        assert "ingested_at" in msg

    def test_mediastack_fields(self, mediastack_article):
        msg = build_article_message(mediastack_article, topic="technology")
        assert len(msg["article_id"]) == 16
        assert msg["source_name"] == "BBC News"
        assert msg["topic"] == "technology"

    def test_article_id_stable_across_sources(self, gnews_article, mediastack_article):
        """Same URL → same article_id regardless of source."""
        gnews_article["url"] = "https://shared.com/article"
        mediastack_article["url"] = "https://shared.com/article"
        id1 = build_article_message(gnews_article, topic="ai")["article_id"]
        id2 = build_article_message(mediastack_article, topic="tech")["article_id"]
        assert id1 == id2

    def test_missing_image_defaults_to_empty(self, gnews_article):
        gnews_article["image"] = None
        msg = build_article_message(gnews_article, topic="ai")
        assert msg["image"] == ""


class TestSerializeDeserialize:
    def test_gnews_roundtrip(self, gnews_article):
        msg = build_article_message(gnews_article, topic="ai")
        assert deserialize_tweet(serialize_tweet(msg))["article_id"] == msg["article_id"]

    def test_mediastack_roundtrip(self, mediastack_article):
        msg = build_article_message(mediastack_article, topic="tech")
        decoded = deserialize_tweet(serialize_tweet(msg))
        assert decoded["source_name"] == "BBC News"

    def test_non_ascii(self, gnews_article):
        gnews_article["title"] = "AI wins prize 🏆 — révolution!"
        msg = build_article_message(gnews_article, topic="ai")
        decoded = deserialize_tweet(serialize_tweet(msg))
        assert "🏆" in decoded["title"]


class TestValidateArticleMessage:
    def test_valid(self, gnews_article):
        assert validate_article_message(
            build_article_message(gnews_article, topic="ai")
        ) is True

    def test_missing_field(self):
        assert validate_article_message({"article_id": "x", "title": "t"}) is False

    def test_empty_article_id(self, gnews_article):
        msg = build_article_message(gnews_article, topic="ai")
        msg["article_id"] = ""
        assert validate_article_message(msg) is False

    def test_empty_title(self, gnews_article):
        msg = build_article_message(gnews_article, topic="ai")
        msg["title"] = ""
        assert validate_article_message(msg) is False


# ── End-to-end Pipeline ───────────────────────────────────────────────────────

class TestProducePipeline:
    def _run_pipeline(self, article, topic, kafka_topic="news-raw"):
        mock_producer = MagicMock()
        message = build_article_message(article, topic=topic)
        assert validate_article_message(message)
        payload = serialize_tweet(message)
        mock_producer.produce(
            topic=kafka_topic,
            key=message["article_id"].encode("utf-8"),
            value=payload,
            callback=MagicMock(),
        )
        call = mock_producer.produce.call_args[1]
        return call, message

    def test_gnews_pipeline(self, gnews_article):
        call, msg = self._run_pipeline(gnews_article, "ai")
        assert call["topic"] == "news-raw"
        decoded = json.loads(call["value"].decode())
        assert decoded["source_name"] == "TechCrunch"

    def test_mediastack_pipeline(self, mediastack_article):
        call, msg = self._run_pipeline(mediastack_article, "tech")
        decoded = json.loads(call["value"].decode())
        assert decoded["source_name"] == "BBC News"

    def test_shared_dedup_by_url(self, gnews_article, mediastack_article):
        """Same URL from two different APIs → same article_id (dedup works)."""
        shared_url = "https://same-story.com/article"
        gnews_article["url"] = shared_url
        mediastack_article["url"] = shared_url
        id1 = build_article_message(gnews_article, topic="ai")["article_id"]
        id2 = build_article_message(mediastack_article, topic="ai")["article_id"]
        assert id1 == id2
