"""
services/risk/scorer.py

RiskScorer — deterministic, rule-based risk scoring for enriched NLP articles.

Scoring formula:
  base     = CRISIS_WEIGHTS[crisis_type] * crisis_confidence
  boost1   = min(source_count * 0.05, 0.2)          (source corroboration)
  boost2   = 0.05 if high-risk location detected     (geographic risk)
  score    = clamp(base + boost1 + boost2, 0.0, 1.0)
  level    = "HIGH" if score > 0.75 | "MEDIUM" if > 0.5 | "LOW" otherwise
"""

from config.high_risk_regions import is_high_risk_location

# Base weights per crisis type (higher = more inherently dangerous)
CRISIS_WEIGHTS: dict[str, float] = {
    "explosion": 0.95,
    "disaster":  0.90,
    "riot":      0.85,
    "fire":      0.80,
    "flood":     0.75,
    "medical":   0.70,
    "earthquake":0.85,
    "protest":   0.60,
    "unknown":   0.50,
    "error":     0.10,
}


class RiskScorer:
    """
    Produces a risk_score ∈ [0.0, 1.0] and alert_level for each
    enriched NLP article.
    """

    def score(self, event: dict) -> dict:
        """
        Input: enriched NLP article dict (output of NLPProcessor.process())
        Returns: event dict + risk_score, alert_level, risk_factors
        """
        crisis_type       = event.get("crisis_type", "unknown")
        crisis_confidence = float(event.get("crisis_confidence", 0.0))
        source_count      = int(event.get("source_count", 1))
        locations         = event.get("locations", []) or []

        # 1 — Base score
        base_weight = CRISIS_WEIGHTS.get(crisis_type, CRISIS_WEIGHTS["unknown"])
        base_score  = base_weight * crisis_confidence

        # 2 — Source corroboration boost
        source_boost = min(source_count * 0.05, 0.2)

        # 3 — Geographic risk boost
        location_boost = 0.05 if is_high_risk_location(locations) else 0.0

        # 4 — Final clamped score
        raw_score  = base_score + source_boost + location_boost
        risk_score = round(max(0.0, min(1.0, raw_score)), 4)

        # 5 — Alert level
        if risk_score > 0.75:
            alert_level = "HIGH"
        elif risk_score > 0.50:
            alert_level = "MEDIUM"
        else:
            alert_level = "LOW"

        risk_factors = {
            "base_score":     round(base_score, 4),
            "source_boost":   round(source_boost, 4),
            "location_boost": round(location_boost, 4),
        }

        return {
            **event,
            "risk_score":   risk_score,
            "alert_level":  alert_level,
            "risk_factors": risk_factors,
        }

    def score_batch(self, events: list[dict]) -> list[dict]:
        return [self.score(e) for e in events]
