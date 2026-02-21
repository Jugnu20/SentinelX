"""
services/misinfo/detector.py

MisinfoDetector — fake news classification using
hamzab/roberta-fake-news-classification.
"""

import logging
import os
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

BATCH_SIZE = 16


class MisinfoDetector:
    """
    Loads the fake-news classifier once at init.
    analyze()       → single article
    batch_analyze() → list of articles (up to BATCH_SIZE)
    """

    def __init__(self) -> None:
        from transformers import pipeline
        logger.info("Loading fake-news classifier...")
        self._clf = pipeline(
            "text-classification",
            model="hamzab/roberta-fake-news-classification",
        )
        logger.info("MisinfoDetector ready")

    def analyze(self, event: dict) -> dict:
        """
        Returns event enriched with:
          misinfo_label:      "REAL" or "FAKE"
          misinfo_confidence: float [0, 1]
          misinfo_flag:       True if label=="FAKE" and confidence > 0.75
          misinfo_at:         ISO timestamp
        """
        text = f"{event.get('title', '')}. {event.get('summary', '') or event.get('description', '')}".strip()

        try:
            result = self._clf(text[:512])[0]
            label  = result["label"].upper()          # already REAL/FAKE
            conf   = float(result["score"])
        except Exception as exc:
            logger.error(f"Misinfo classification failed: {exc}")
            label, conf = "REAL", 0.0

        return {
            **event,
            "misinfo_label":      label,
            "misinfo_confidence": round(conf, 4),
            "misinfo_flag":       label == "FAKE" and conf > 0.75,
            "misinfo_at":         datetime.now(timezone.utc).isoformat(),
        }

    def batch_analyze(self, events: list[dict]) -> list[dict]:
        results = []
        for i in range(0, len(events), BATCH_SIZE):
            batch = events[i : i + BATCH_SIZE]
            for event in batch:
                try:
                    results.append(self.analyze(event))
                except Exception as exc:
                    logger.error(f"batch misinfo error: {exc}")
                    results.append({
                        **event,
                        "misinfo_label":      "REAL",
                        "misinfo_confidence": 0.0,
                        "misinfo_flag":       False,
                        "misinfo_at":         datetime.now(timezone.utc).isoformat(),
                    })
        return results
