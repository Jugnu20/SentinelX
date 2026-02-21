"""
services/entities/aggregator.py

EntityAggregator — builds a live activity map from NLP-enriched articles.

Maintains an in-memory count of:
  - location activity (from `locations` field)
  - organisation activity (from `orgs` field)
  - crisis type counts

Every 60 seconds flushes a snapshot to `enriched-entities` Kafka topic.
"""

import threading
from collections import defaultdict, Counter
from datetime import datetime, timezone
from typing import Any


class EntityAggregator:
    """
    Thread-safe entity counter that builds a rolling live snapshot.
    """

    def __init__(self, flush_interval_sec: int = 60) -> None:
        self._lock               = threading.Lock()
        self._location_counts:   Counter = Counter()
        self._org_counts:        Counter = Counter()
        self._crisis_counts:     Counter = Counter()
        self._flush_interval     = flush_interval_sec

    def ingest(self, event: dict) -> None:
        """Record entities from one enriched NLP article."""
        with self._lock:
            for loc in event.get("locations", []) or []:
                self._location_counts[loc] += 1

            for org in event.get("orgs", []) or []:
                self._org_counts[org] += 1

            crisis = event.get("crisis_type", "unknown")
            self._crisis_counts[crisis] += 1

    def snapshot(self) -> dict:
        """
        Return the current state as a snapshot dict — suitable for Kafka publish.
        Also resets the counters so each snapshot is a fresh window.
        """
        with self._lock:
            hot_locations  = [loc  for loc,  _ in self._location_counts.most_common(10)]
            hot_orgs       = [org  for org,  _ in self._org_counts.most_common(5)]
            crisis_summary = dict(self._crisis_counts)

            snap = {
                "snapshot_at":         datetime.now(timezone.utc).isoformat(),
                "hot_locations":       hot_locations,
                "hot_organizations":   hot_orgs,
                "active_crisis_types": crisis_summary,
            }

            # Reset for next window
            self._location_counts.clear()
            self._org_counts.clear()
            self._crisis_counts.clear()

        return snap
