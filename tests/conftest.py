"""
tests/conftest.py

Shared pytest fixtures for unit and integration tests.
"""

import pytest


@pytest.fixture
def sample_crisis_article():
    """A clearly crisis-related article used for NLP and risk tests."""
    return {
        "article_id":    "abc123",
        "title":         "Major explosion reported at industrial facility in Baghdad",
        "description":   "A large explosion has rocked an industrial district in Baghdad, "
                         "causing multiple casualties and significant property damage. "
                         "Emergency services are responding to the scene.",
        "content":       "A large explosion has rocked an industrial district in Baghdad, "
                         "Iraq, causing multiple casualties and significant property damage. "
                         "Witnesses report a massive fireball visible for miles. Emergency "
                         "services including fire brigades and ambulances are responding. "
                         "Local authorities have declared a state of emergency.",
        "url":           "https://example.com/crisis/baghdad-explosion",
        "image":         "",
        "published_at":  "2024-02-21T12:00:00Z",
        "source_name":   "Reuters",
        "source_url":    "https://reuters.com",
        "topic":         "disaster",
        "source_api":    "gnews",
        "language":      "en",
    }


@pytest.fixture
def sample_normal_article():
    """A factual, low-risk article for misinfo and risk baseline tests."""
    return {
        "article_id":    "def456",
        "title":         "Python 3.13 Released with Performance Improvements",
        "description":   "The Python Software Foundation has released Python 3.13, "
                         "featuring a faster interpreter and improved type hints support.",
        "content":       "The Python Software Foundation has officially released Python 3.13, "
                         "bringing a significant boost to interpreter performance through a "
                         "new optimization tier. The release also includes improved support "
                         "for type hints and several standard library additions.",
        "url":           "https://example.com/python-313",
        "image":         "",
        "published_at":  "2024-02-21T09:00:00Z",
        "source_name":   "TechCrunch",
        "source_url":    "https://techcrunch.com",
        "topic":         "technology",
        "source_api":    "mediastack",
        "language":      "en",
    }


@pytest.fixture
def enriched_nlp_event(sample_crisis_article):
    """A pre-enriched event as if it had passed through NLPProcessor."""
    return {
        **sample_crisis_article,
        "crisis_type":       "explosion",
        "crisis_confidence": 0.92,
        "summary":           "An explosion in Baghdad caused casualties and property damage.",
        "locations":         ["Baghdad"],
        "orgs":              ["Reuters", "Emergency Services"],
        "processed_at":      "2024-02-21T12:01:00Z",
    }


@pytest.fixture
def fake_news_article():
    """A clearly fabricated article for misinfo tests."""
    return {
        "article_id":   "miss001",
        "title":        "SHOCKING: Government secretly poisons water supply with mind control chemicals",
        "description":  "Leaked documents prove that the government has been adding mind control "
                        "chemicals to public water supplies for decades according to anonymous sources.",
        "content":      "SHOCKING: Government secretly poisons water supply with mind control chemicals. "
                        "Leaked documents prove that the government has been adding mind control "
                        "chemicals to public water supplies for decades. Anonymous whistleblowers claim...",
        "url":          "https://fake-news-site.com/mind-control",
        "source_name":  "Unknown Blog",
        "language":     "en",
    }
