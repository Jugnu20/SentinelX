"""
config/topics.py

Single source of truth for all Kafka topic names used by SentinelX.
Every service imports from here — no hardcoded topic strings anywhere.
"""

# ── Ingestion topics ──────────────────────────────────────────────────────────
RAW_NEWS        = "news-raw"        # GNews + Mediastack articles
RAW_SOCIAL      = "raw-social"      # Social media posts (future: Reddit, etc.)

# ── Enriched / processed topics ───────────────────────────────────────────────
NEWS_PROCESSED  = "news-processed"  # Basic consumer enrichment (existing)
ENRICHED_NLP    = "enriched-nlp"    # After NLP processor (crisis type, summary, NER)
ENRICHED_RISK   = "enriched-risk"   # After risk scoring
ENRICHED_ENTITIES = "enriched-entities"  # Entity aggregation snapshots
ENRICHED_VISION = "enriched-vision" # After image classification
ENRICHED_COUNTED = "enriched-counted" # After source count aggregation
ENRICHED_CLUSTERED = "enriched-clustered" # After geo-clustering

# ── Misinfo ───────────────────────────────────────────────────────────────────
ENRICHED_MISINFO = "enriched-misinfo"   # Misinformation detection output

# ── Briefings ─────────────────────────────────────────────────────────────────
BRIEFINGS       = "briefings"       # Periodic AI briefings

# ── Alerts ────────────────────────────────────────────────────────────────────
ALERTS_HIGH_PRIORITY = "alerts-high-priority"  # HIGH risk or MISINFO flagged

# ── Dead-letter queues ────────────────────────────────────────────────────────
NLP_ERRORS      = "nlp-errors"      # Articles that failed NLP processing

# ── All topics as a list (used by kafka/admin.py) ─────────────────────────────
ALL_TOPICS = [
    RAW_NEWS,
    RAW_SOCIAL,
    NEWS_PROCESSED,
    ENRICHED_NLP,
    ENRICHED_RISK,
    ENRICHED_ENTITIES,
    ENRICHED_VISION,
    ENRICHED_COUNTED,
    ENRICHED_CLUSTERED,
    ENRICHED_MISINFO,
    BRIEFINGS,
    ALERTS_HIGH_PRIORITY,
    NLP_ERRORS,
]
