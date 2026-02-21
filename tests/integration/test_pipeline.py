"""
tests/integration/test_pipeline.py

Integration tests for the SentinelX AI pipeline.
These tests load real HuggingFace models — run with:
    pytest -m integration tests/integration/

Not run in CI by default (see pytest.ini).
"""

import time
import pytest
from datetime import datetime


# ── TASK 11 Test 1: NLP Processor ─────────────────────────────────────────────

@pytest.mark.integration
def test_nlp_processor(sample_crisis_article):
    """NLPProcessor.process() returns valid crisis enrichments."""
    from services.nlp.processor import NLPProcessor, CRISIS_LABELS

    nlp    = NLPProcessor()
    result = nlp.process(sample_crisis_article)

    assert result["crisis_type"] in CRISIS_LABELS, \
        f"Expected a valid crisis label, got: {result['crisis_type']}"
    assert result["summary"], "Summary should be non-empty"
    assert isinstance(result["locations"], list)
    assert isinstance(result["orgs"], list)

    # Validate ISO timestamp
    dt = datetime.fromisoformat(result["processed_at"].replace("Z", "+00:00"))
    assert dt is not None


# ── TASK 11 Test 2: Risk Scorer ───────────────────────────────────────────────

@pytest.mark.integration
def test_risk_scorer(enriched_nlp_event):
    """RiskScorer produces HIGH alert for explosion with 0.92 confidence."""
    from services.risk.scorer import RiskScorer

    scorer = RiskScorer()
    result = scorer.score(enriched_nlp_event)

    assert result["risk_score"] > 0.8, \
        f"Expected risk_score > 0.8 for explosion/Baghdad, got {result['risk_score']}"
    assert result["alert_level"] == "HIGH", \
        f"Expected HIGH alert, got {result['alert_level']}"
    assert "risk_factors" in result
    assert result["risk_factors"]["location_boost"] == 0.05  # Baghdad is high-risk


# ── TASK 11 Test 3: Misinfo Detector ─────────────────────────────────────────

@pytest.mark.integration
def test_misinfo_detector(fake_news_article):
    """MisinfoDetector returns a valid misinfo_label."""
    from services.misinfo.detector import MisinfoDetector

    detector = MisinfoDetector()
    result   = detector.analyze(fake_news_article)

    assert result["misinfo_label"] in ("REAL", "FAKE"), \
        f"Expected REAL or FAKE, got: {result['misinfo_label']}"
    assert 0.0 <= result["misinfo_confidence"] <= 1.0
    assert isinstance(result["misinfo_flag"], bool)


# ── TASK 11 Test 4: Batch Processing ─────────────────────────────────────────

@pytest.mark.integration
def test_batch_processing(sample_normal_article):
    """batch_process() handles 20 articles and completes in < 30 seconds."""
    from services.nlp.processor import NLPProcessor

    nlp      = NLPProcessor()
    articles = [
        {**sample_normal_article, "article_id": f"batch_{i:03d}"}
        for i in range(20)
    ]

    t0      = time.time()
    results = nlp.batch_process(articles)
    elapsed = time.time() - t0

    assert len(results) == 20, f"Expected 20 results, got {len(results)}"
    assert elapsed < 30.0, f"Batch took too long: {elapsed:.1f}s"

    for r in results:
        assert "crisis_type" in r
        assert "processed_at" in r


# ── TASK 11 Test 5: QA API (requires running service) ────────────────────────

@pytest.mark.e2e
def test_qa_api_endpoint():
    """POST /ask returns a non-empty answer. Requires qa-api running on :8000."""
    import requests as req

    try:
        resp = req.post(
            "http://localhost:8000/ask",
            json={"question": "Where did the explosion happen?",
                  "context":  "A large explosion occurred in Baghdad causing casualties."},
            timeout=30,
        )
    except Exception as exc:
        pytest.skip(f"QA API not reachable: {exc}")

    assert resp.status_code == 200
    data = resp.json()
    assert "answer" in data
    assert len(data["answer"]) > 0
    assert "confidence" in data
