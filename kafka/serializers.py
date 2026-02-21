"""
kafka/serializers.py
JSON serializer and deserializer for GNews article messages with schema validation.
"""

import json
from datetime import datetime, timezone
from typing import Any, Dict


# ── Article schema ────────────────────────────────────────────────────────────

ARTICLE_SCHEMA_FIELDS = {
    "article_id",
    "title",
    "description",
    "content",
    "url",
    "image",
    "published_at",
    "source_name",
    "source_url",
    "topic",
    "ingested_at",
}


def build_article_message(article: Dict[str, Any], topic: str) -> Dict[str, Any]:
    """
    Convert a GNews API article dict into a standardised dict
    ready for Kafka serialisation.

    GNews article fields:
        title, description, content, url, image, publishedAt,
        source: { name, url }
    """
    import hashlib

    url = article.get("url", "")
    # Stable ID from URL hash
    article_id = hashlib.md5(url.encode()).hexdigest()[:16]

    source = article.get("source", {})

    return {
        "article_id": article_id,
        "title": article.get("title", ""),
        "description": article.get("description", "") or "",
        "content": article.get("content", "") or "",
        "url": url,
        "image": article.get("image", "") or "",
        "published_at": article.get("publishedAt", datetime.now(timezone.utc).isoformat()),
        "source_name": source.get("name", ""),
        "source_url": source.get("url", ""),
        "topic": topic,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }


def validate_article_message(message: Dict[str, Any]) -> bool:
    """
    Basic structural validation.
    Returns True if required fields are present and non-empty.
    """
    required = {"article_id", "title", "url", "published_at", "ingested_at"}
    missing = required - message.keys()
    if missing:
        return False
    if not message.get("article_id") or not message.get("title"):
        return False
    return True


def serialize_tweet(message: Dict[str, Any]) -> bytes:
    """Serialize a message dict to UTF-8 JSON bytes for Kafka produce."""
    return json.dumps(message, ensure_ascii=False, default=str).encode("utf-8")


def deserialize_tweet(data: bytes) -> Dict[str, Any]:
    """Deserialize UTF-8 JSON bytes from Kafka into a message dict."""
    return json.loads(data.decode("utf-8"))


# Aliases
serialize_article = serialize_tweet
deserialize_article = deserialize_tweet
# Backward compat
validate_post_message = validate_article_message
build_post_message = build_article_message
