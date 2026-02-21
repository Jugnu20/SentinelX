"""
tests/test_consumer.py
Unit tests for the GNews article processor and consumer deserialization logic.
"""

import pytest
from consumer.processor import (
    word_count,
    has_url,
    extract_entities,
    sentiment_hint,
    classify_engagement,
    process_post,
)
from kafka.serializers import serialize_tweet, deserialize_tweet, build_article_message


# ── Processor Unit Tests ──────────────────────────────────────────────────────

class TestHelpers:
    def test_word_count(self):
        assert word_count("OpenAI releases new model today") == 5

    def test_word_count_empty(self):
        assert word_count("") == 0

    def test_has_url_true(self):
        assert has_url("Read more at https://example.com") is True

    def test_has_url_false(self):
        assert has_url("No URL here") is False


class TestExtractEntities:
    def test_extracts_proper_nouns(self):
        text = "Elon Musk and Sam Altman discuss artificial intelligence at OpenAI"
        entities = extract_entities(text)
        assert "Elon Musk" in entities
        assert "Sam Altman" in entities

    def test_empty_text(self):
        assert extract_entities("") == []

    def test_deduplication(self):
        text = "Elon Musk is great. Elon Musk tweeted again. Elon Musk is innovative."
        entities = extract_entities(text)
        assert entities.count("Elon Musk") == 1


class TestSentimentHint:
    def test_positive(self):
        result = sentiment_hint("Company achieves record growth and breakthrough success")
        assert result == "positive"

    def test_negative(self):
        result = sentiment_hint("Security breach exposes critical vulnerability in major hack")
        assert result == "negative"

    def test_neutral(self):
        result = sentiment_hint("Company releases quarterly financial report")
        assert result == "neutral"


class TestClassifyEngagement:
    def test_breaking(self):
        result = classify_engagement("BREAKING: Major data breach at tech giant", "")
        assert result == "breaking"

    def test_detailed(self):
        title = "How machine learning is rapidly transforming modern healthcare diagnostics worldwide"
        desc = "A comprehensive look at the latest advances in AI-driven medical imaging tools used by hospitals globally every day"
        assert classify_engagement(title, desc) == "detailed"

    def test_brief(self):
        assert classify_engagement("Stock update", "Markets rose") == "brief"


class TestProcessPost:
    @pytest.fixture
    def raw_article(self):
        return {
            "article_id": "abc123def456gh78",
            "title": "OpenAI achieves breakthrough in artificial intelligence research",
            "description": "A new model surpasses human performance on key benchmarks.",
            "content": "OpenAI researchers published findings showing...",
            "url": "https://techcrunch.com/2024/02/21/openai-breakthrough",
            "image": "https://techcrunch.com/openai.jpg",
            "published_at": "2024-02-21T12:00:00Z",
            "source_name": "TechCrunch",
            "source_url": "https://techcrunch.com",
            "topic": "artificial intelligence",
            "ingested_at": "2024-02-21T12:00:01Z",
        }

    def test_process_adds_metadata(self, raw_article):
        result = process_post(raw_article)
        assert "word_count" in result
        assert result["word_count"] > 0
        assert "sentiment_hint" in result
        assert result["sentiment_hint"] in ("positive", "negative", "neutral")
        assert "entities" in result
        assert isinstance(result["entities"], list)
        assert "content_tier" in result
        assert result["content_tier"] in ("breaking", "detailed", "brief")
        assert result["has_url"] is True
        assert "processed_at" in result

    def test_process_preserves_original_fields(self, raw_article):
        result = process_post(raw_article)
        assert result["article_id"] == "abc123def456gh78"
        assert result["source_name"] == "TechCrunch"
        assert result["topic"] == "artificial intelligence"

    def test_positive_sentiment_for_breakthrough(self, raw_article):
        result = process_post(raw_article)
        assert result["sentiment_hint"] == "positive"


# ── Consumer Deserialization ──────────────────────────────────────────────────

class TestConsumerDeserialization:
    def test_roundtrip_through_kafka_bytes(self):
        article = {
            "title": "AI safety researchers publish landmark study 🤖",
            "description": "A breakthrough in aligning language models with human values.",
            "content": "Researchers at major AI labs collaborated on...",
            "url": "https://nature.com/articles/ai-safety-2024",
            "image": "",
            "publishedAt": "2024-02-21T00:00:00Z",
            "source": {"name": "Nature", "url": "https://nature.com"},
        }
        original = build_article_message(article, topic="artificial intelligence")
        serialized = serialize_tweet(original)
        deserialized = deserialize_tweet(serialized)
        processed = process_post(deserialized)

        assert processed["article_id"] == original["article_id"]
        assert processed["source_name"] == "Nature"
        assert "🤖" in processed["title"]
        assert "processed_at" in processed
