"""
services/qa_api/main.py

QA REST API — FastAPI service for querying live crisis events in natural language.

Endpoints:
  GET  /health    → {"status": "ok"}
  POST /ask       → QA on latest enriched-nlp summaries
  GET  /hotspots  → Latest entity snapshot from enriched-entities
  GET  /alerts    → Last 10 messages from alerts-high-priority
"""

from confluent_kafka import Consumer, KafkaError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional
import json
import os
import sys
import time
from datetime import datetime, timezone

from shared.logging_config import get_logger
from shared.metrics import get_metrics, start_metrics_server

# Ensure project root is on path when run inside Docker
sys.path.insert(0, "/app")

logger = get_logger("qa-api")
metrics = get_metrics("qa-api")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

from config.topics import ENRICHED_NLP, ENRICHED_ENTITIES, ALERTS_HIGH_PRIORITY, ENRICHED_CLUSTERED, BRIEFINGS

from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(
    title="SentinelX QA API",
    description="Natural language queries on live crisis event data",
    version="1.0.0",
)

# Enable CORS for frontend integration
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Lazy-loaded NLP processor (shared with NLP service) ───────────────────────
_nlp = None

def get_nlp():
    global _nlp
    if _nlp is None:
        from services.nlp.processor import NLPProcessor
        logger.info("Loading NLPProcessor for QA...")
        _nlp = NLPProcessor()
    return _nlp


# ── Kafka helpers ─────────────────────────────────────────────────────────────

def _read_latest(topic: str, n: int = 20, timeout: float = 5.0) -> list[dict]:
    """
    Read up to `n` latest messages from a topic using a temporary consumer group.
    This is intentionally simple (not offset-seeking) for a dev/demo API.
    """
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           f"sentinelx-qa-reader-{topic.replace('-','_')}-{time.time()}",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])

    messages = []
    deadline = time.time() + timeout
    while time.time() < deadline and len(messages) < n:
        msg = consumer.poll(timeout=0.5)
        if msg is None or msg.error():
            continue
        try:
            messages.append(json.loads(msg.value().decode("utf-8")))
        except Exception:
            pass

    consumer.close()
    return messages


# ── Request / Response models ─────────────────────────────────────────────────

class AskRequest(BaseModel):
    question: str
    context:  Optional[str] = None


class AskResponse(BaseModel):
    answer:       str
    confidence:   float
    source_count: int
    asked_at:     str


# ── Routes ────────────────────────────────────────────────────────────────────

@app.get("/")
def read_root():
    return {
        "message": "Welcome to SentinelX QA API",
        "endpoints": {
            "health": "/health",
            "ask": "/ask (POST)",
            "hotspots": "/hotspots",
            "alerts": "/alerts",
            "docs": "/docs"
        }
    }

@app.get("/health")
def health():
    return {"status": "ok", "service": "sentinelx-qa-api"}

@app.on_event("startup")
def startup_event():
    # Start Prometheus metrics server on port 9090
    start_metrics_server(port=9090)
    logger.info("Metrics server started on port 9090")


@app.post("/ask", response_model=AskResponse)
def ask(req: AskRequest):
    """
    Answer a natural language question using the latest crisis event summaries
    as context (or a caller-provided context override).
    """
    if req.context:
        context      = req.context
        source_count = 1
    else:
        # Pull latest enriched-nlp summaries as context
        articles     = _read_latest(ENRICHED_NLP, n=20, timeout=3.0)
        source_count = len(articles)
        if not articles:
            raise HTTPException(
                status_code=503,
                detail="No enriched articles available yet — is the NLP service running?"
            )
        context = " ".join(
            a.get("summary") or a.get("description") or a.get("title", "")
            for a in articles
        ).strip()

    if not context:
        raise HTTPException(status_code=422, detail="Could not build context from available articles")

    nlp    = get_nlp()
    with metrics.timer():
        result = nlp.answer(req.question, context)

    metrics.record_processed(count=1)

    return AskResponse(
        answer=result["answer"],
        confidence=result["score"],
        source_count=source_count,
        asked_at=datetime.now(timezone.utc).isoformat(),
    )


@app.get("/hotspots")
def hotspots():
    """Return the latest entity snapshot from the entity aggregation service."""
    snaps = _read_latest(ENRICHED_ENTITIES, n=1, timeout=3.0)
    if not snaps:
        return {
            "snapshot_at": None,
            "hot_locations": [],
            "hot_organizations": [],
            "active_crisis_types": {},
            "note": "No snapshots yet — entity service may still be aggregating.",
        }
    return snaps[-1]


@app.get("/alerts")
def alerts():
    """Return the last 10 high-priority alerts."""
    items = _read_latest(ALERTS_HIGH_PRIORITY, n=10, timeout=3.0)
    return {
        "count":    len(items),
        "alerts":   items,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/clusters")
def clusters():
    """Return the latest geo-clustered events."""
    items = _read_latest(ENRICHED_CLUSTERED, n=100, timeout=3.0)
    return {
        "count": len(items),
        "events": items,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/briefing/latest")
def latest_briefing():
    """Return the latest AI-generated situational briefing."""
    items = _read_latest(BRIEFINGS, n=1, timeout=3.0)
    if not items:
        return {
            "briefing_at": None,
            "summary": "No briefings available yet.",
        }
    return items[-1]


# ── Entrypoint ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    uvicorn.run("services.qa_api.main:app", host="0.0.0.0", port=8000, reload=False)
