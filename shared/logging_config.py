"""
shared/logging_config.py

Structured JSON logging for all SentinelX AI services.
Import and call `get_logger(service_name)` in each service.

Fields produced in every log record:
  service_name, level, message, timestamp,
  article_id, processing_time_ms, crisis_type  (when provided via extra={})
"""

import logging
import json
import os
import sys
from datetime import datetime, timezone


class _JSONFormatter(logging.Formatter):
    """Formats log records as single-line JSON objects."""

    _EXTRA_FIELDS = ("article_id", "processing_time_ms", "crisis_type", "alert_level")

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self._service = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict = {
            "timestamp":    datetime.now(timezone.utc).isoformat(),
            "level":        record.levelname,
            "service_name": self._service,
            "message":      record.getMessage(),
        }

        # Attach any structured fields passed via extra={}
        for field in self._EXTRA_FIELDS:
            val = getattr(record, field, None)
            if val is not None:
                payload[field] = val

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, ensure_ascii=False)


def get_logger(service_name: str) -> logging.Logger:
    """
    Return a logger that emits structured JSON to stdout.
    Respects LOG_LEVEL env var (default: INFO).
    """
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level      = getattr(logging, level_name, logging.INFO)

    logger  = logging.getLogger(service_name)
    if logger.handlers:
        return logger       # already configured

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JSONFormatter(service_name))
    logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    return logger
