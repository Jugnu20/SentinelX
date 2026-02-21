"""
services/nlp/processor.py

NLPProcessor — loads all five Hugging Face pipelines once at init
and provides per-article and batch processing.

Pipelines:
  - zero-shot-classification → facebook/bart-large-mnli
  - summarization            → facebook/bart-large-cnn
  - token-classification     → dslim/bert-base-NER
  - translation              → Helsinki-NLP/opus-mt-ROMANCE-en
  - question-answering       → deepset/roberta-base-squad2
"""

import os
import time
import logging
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

TRANSFORMERS_CACHE = os.getenv("TRANSFORMERS_CACHE", None)

CRISIS_LABELS = [
    "disaster", "riot", "fire", "medical",
    "flood", "earthquake", "protest", "explosion",
]

NER_KEEP_GROUPS = {"LOC", "ORG"}

BATCH_SIZE = 16


class NLPProcessor:
    """
    Loads all HuggingFace pipelines at initialisation (not per request).
    All heavy model loading happens in __init__ so it's paid once per
    container / process startup.
    """

    def __init__(self) -> None:
        from transformers import pipeline  # lazy import keeps unit-tests fast

        logger.info("Loading NLP pipelines — this may take a minute on first run...")
        t0 = time.time()

        cache_kwargs: dict[str, Any] = {}
        if TRANSFORMERS_CACHE:
            cache_kwargs = {"model_kwargs": {"cache_dir": TRANSFORMERS_CACHE}}

        self._classifier = pipeline(
            "zero-shot-classification",
            model="facebook/bart-large-mnli",
        )
        logger.info("zero-shot classifier loaded")

        self._summarizer = pipeline(
            "summarization",
            model="facebook/bart-large-cnn",
        )
        logger.info("summarizer loaded")

        self._ner = pipeline(
            "token-classification",
            model="dslim/bert-base-NER",
            aggregation_strategy="simple",
        )
        logger.info("NER loaded")

        self._translator = pipeline(
            "translation_xx_to_yy",
            model="Helsinki-NLP/opus-mt-ROMANCE-en",
        )
        logger.info("translator loaded")

        self._qa = pipeline(
            "question-answering",
            model="deepset/roberta-base-squad2",
        )
        logger.info("QA pipeline loaded")

        logger.info(f"All pipelines ready in {time.time() - t0:.1f}s")

    # ── Internal helpers ───────────────────────────────────────────────────────

    def _translate_if_needed(self, text: str, lang: str) -> str:
        """Translate to English if article language is not English."""
        if lang and lang.lower() != "en" and text:
            try:
                result = self._translator(text, max_length=512)
                return result[0]["translation_text"]
            except Exception as exc:
                logger.warning(f"Translation failed for lang={lang}: {exc}")
        return text

    def _classify(self, text: str) -> tuple[str, float]:
        """Return (crisis_type, confidence)."""
        try:
            result = self._classifier(text[:1024], candidate_labels=CRISIS_LABELS)
            return result["labels"][0], float(result["scores"][0])
        except Exception as exc:
            logger.error(f"Classification failed: {exc}")
            return "unknown", 0.0

    def _summarize(self, text: str) -> str:
        """Return a summary string, or empty string on failure."""
        if not text or len(text.split()) < 30:
            return text  # too short to summarize meaningfully
        try:
            result = self._summarizer(
                text[:1024],
                max_length=130,
                min_length=30,
                do_sample=False,
            )
            return result[0]["summary_text"]
        except Exception as exc:
            logger.error(f"Summarization failed: {exc}")
            return ""

    def _extract_entities(self, text: str) -> tuple[list[str], list[str]]:
        """Return (locations, orgs) from NER output."""
        try:
            entities = self._ner(text[:512])
            locations = list({e["word"] for e in entities if e.get("entity_group") == "LOC"})
            orgs      = list({e["word"] for e in entities if e.get("entity_group") == "ORG"})
            return locations, orgs
        except Exception as exc:
            logger.error(f"NER failed: {exc}")
            return [], []

    # ── Public API ────────────────────────────────────────────────────────────

    def process(self, article: dict) -> dict:
        """
        Enrich a single article dict with NLP fields.

        Input fields used: title, description, content, language
        Added fields: crisis_type, crisis_confidence, summary,
                      locations, orgs, processed_at
        """
        lang    = article.get("language", "en") or "en"
        title   = article.get("title", "") or ""
        body    = article.get("content") or article.get("description") or ""
        full    = f"{title}. {body}".strip()

        # Step 1 — Translate if not English
        full_en = self._translate_if_needed(full, lang)

        # Step 2 — Crisis classification
        crisis_type, crisis_confidence = self._classify(full_en)

        # Step 3 — Summarisation
        summary = self._summarize(full_en)

        # Step 4 — NER
        locations, orgs = self._extract_entities(full_en)

        return {
            **article,
            "crisis_type":       crisis_type,
            "crisis_confidence": crisis_confidence,
            "summary":           summary,
            "locations":         locations,
            "orgs":              orgs,
            "processed_at":      datetime.now(timezone.utc).isoformat(),
        }

    def batch_process(self, articles: list[dict]) -> list[dict]:
        """
        Process a list of articles in batches of BATCH_SIZE.
        Errors on individual articles are caught and the article is
        returned with crisis_type='error' so the caller can DLQ it.
        """
        results = []
        for i in range(0, len(articles), BATCH_SIZE):
            batch = articles[i : i + BATCH_SIZE]
            for article in batch:
                try:
                    results.append(self.process(article))
                except Exception as exc:  # noqa: BLE001
                    logger.error(f"batch article failed: {exc}", exc_info=True)
                    results.append({
                        **article,
                        "crisis_type":       "error",
                        "crisis_confidence": 0.0,
                        "summary":           "",
                        "locations":         [],
                        "orgs":              [],
                        "processed_at":      datetime.now(timezone.utc).isoformat(),
                        "_nlp_error":        str(exc),
                    })
        return results

    def answer(self, question: str, context: str) -> dict:
        """
        Run QA pipeline. Returns {answer, score}.
        Used by the QA API service.
        """
        try:
            result = self._qa(question=question, context=context[:2048])
            return {"answer": result["answer"], "score": float(result["score"])}
        except Exception as exc:
            logger.error(f"QA failed: {exc}")
            return {"answer": "", "score": 0.0}
