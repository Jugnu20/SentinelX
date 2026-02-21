"""
services/vision/processor.py

VisionProcessor — zero-shot image classification using CLIP.
Model: openai/clip-vit-base-patch32

Labels: fire, flood, riot, explosion, smoke, crowd, normal scene
"""

import io
import logging
import os
import requests
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

CRISIS_IMAGE_LABELS = [
    "fire", "flood", "riot", "explosion",
    "smoke", "crowd", "normal scene",
]

REQUEST_TIMEOUT = 10  # seconds


class VisionProcessor:
    """
    Loads CLIP once at init; process() runs inference per article.
    Articles without an image_url are gracefully skipped.
    """

    def __init__(self) -> None:
        from transformers import pipeline
        logger.info("Loading CLIP vision pipeline...")
        self._clf = pipeline(
            "zero-shot-image-classification",
            model="openai/clip-vit-base-patch32",
        )
        logger.info("VisionProcessor ready")

    def _fetch_image(self, url: str):
        """Download image and return a PIL Image, or None on failure."""
        try:
            from PIL import Image
            response = requests.get(url, timeout=REQUEST_TIMEOUT, stream=True)
            response.raise_for_status()
            return Image.open(io.BytesIO(response.content)).convert("RGB")
        except Exception as exc:
            logger.warning(f"Image fetch failed for {url}: {exc}")
            return None

    def process(self, event: dict) -> dict:
        """
        Enrich event with image_crisis_label and image_crisis_confidence.
        If no image_url, return event unchanged.
        """
        image_url = event.get("image") or event.get("image_url") or ""

        if not image_url:
            return {
                **event,
                "image_crisis_label":      "no_image",
                "image_crisis_confidence": 0.0,
                "vision_processed_at":     datetime.now(timezone.utc).isoformat(),
            }

        image = self._fetch_image(image_url)
        if image is None:
            return {
                **event,
                "image_crisis_label":      "fetch_failed",
                "image_crisis_confidence": 0.0,
                "vision_processed_at":     datetime.now(timezone.utc).isoformat(),
            }

        try:
            results = self._clf(image, candidate_labels=CRISIS_IMAGE_LABELS)
            top = results[0]
            return {
                **event,
                "image_crisis_label":      top["label"],
                "image_crisis_confidence": round(float(top["score"]), 4),
                "vision_processed_at":     datetime.now(timezone.utc).isoformat(),
            }
        except Exception as exc:
            logger.error(f"CLIP inference failed: {exc}")
            return {
                **event,
                "image_crisis_label":      "error",
                "image_crisis_confidence": 0.0,
                "vision_processed_at":     datetime.now(timezone.utc).isoformat(),
            }
