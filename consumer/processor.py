"""
consumer/processor.py
GNews article processing logic: enriches raw article messages before they
flow to the 'news-processed' topic and any downstream sinks.
"""

import re
from datetime import datetime, timezone
from typing import Any, Dict


# Text helpers
_WORD_RE = re.compile(r"\b\w+\b")
_URL_RE = re.compile(r"https?://\S+")

# Basic sentiment word lists
_POSITIVE_WORDS = {
    "breakthrough", "growth", "success", "innovative", "advance", "record",
    "improve", "gain", "boost", "profit", "launch", "win", "best", "great",
    "excellent", "surpass", "expand", "achieve", "lead", "rise",
}
_NEGATIVE_WORDS = {
    "crash", "hack", "breach", "vulnerability", "attack", "failure", "loss",
    "decline", "drop", "ban", "risk", "threat", "crisis", "warn", "fall",
    "scam", "fraud", "bug", "exploit", "leak", "outage", "scandal",
}

# Named-entity style: extract capitalised multi-word phrases (simple heuristic)
_ENTITY_RE = re.compile(r"\b([A-Z][a-z]+(?: [A-Z][a-z]+)+)\b")


def word_count(text: str) -> int:
    return len(_WORD_RE.findall(text))


def has_url(text: str) -> bool:
    return bool(_URL_RE.search(text))


def extract_entities(text: str) -> list[str]:
    """Extract capitalised proper-noun phrases (e.g. 'OpenAI', 'Elon Musk')."""
    return list(dict.fromkeys(_ENTITY_RE.findall(text)))  # deduped, order preserved


def sentiment_hint(text: str) -> str:
    """Simple rule-based sentiment from headline/description."""
    words = set(w.lower() for w in _WORD_RE.findall(text))
    pos = len(words & _POSITIVE_WORDS)
    neg = len(words & _NEGATIVE_WORDS)
    if pos > neg:
        return "positive"
    elif neg > pos:
        return "negative"
    return "neutral"


def classify_engagement(title: str, description: str) -> str:
    """
    Heuristic engagement tier based on content richness.
    (GNews doesn't expose view/share counts.)
    Returns: 'breaking', 'detailed', 'brief'
    """
    full_text = f"{title} {description}"
    wc = word_count(full_text)
    # Breaking news keywords
    breaking_keywords = {"breaking", "just in", "urgent", "alert", "exclusive"}
    has_breaking = any(kw in full_text.lower() for kw in breaking_keywords)

    if has_breaking:
        return "breaking"
    elif wc >= 20:
        return "detailed"
    return "brief"


def process_post(raw_message: Dict[str, Any]) -> Dict[str, Any]:
    """
    Enrich a raw GNews article message dict with extracted metadata.

    Input  (from kafka/serializers.py::build_article_message):
        article_id, title, description, content, url, image,
        published_at, source_name, source_url, topic, ingested_at

    Output adds:
        word_count, sentiment_hint, entities, content_tier,
        has_url, processed_at
    """
    title: str = raw_message.get("title", "")
    description: str = raw_message.get("description", "") or ""
    full_text = f"{title} {description}"

    processed = {
        **raw_message,
        "word_count": word_count(full_text),
        "sentiment_hint": sentiment_hint(full_text),
        "entities": extract_entities(full_text),
        "content_tier": classify_engagement(title, description),
        "has_url": True,  # GNews articles always have URLs
        "processed_at": datetime.now(timezone.utc).isoformat(),
    }
    return processed


# Alias kept for generic consumer code compatibility
def process_tweet(raw_message: Dict[str, Any]) -> Dict[str, Any]:
    return process_post(raw_message)
