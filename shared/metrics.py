"""
shared/metrics.py

Prometheus metrics for all SentinelX AI services.

Usage in any service:
    from shared.metrics import get_metrics, start_metrics_server

    m = get_metrics("nlp-service")
    m.messages_processed.labels(crisis_type="explosion").inc()

Exposes /metrics on port 9090 via start_metrics_server().
"""

import os
from prometheus_client import (
    Counter, Histogram, Gauge,
    start_http_server, CollectorRegistry, REGISTRY,
)


class ServiceMetrics:
    """Container for a service's Prometheus metrics."""

    def __init__(self, service: str, registry: CollectorRegistry = REGISTRY) -> None:
        labels = ["service", "crisis_type"]
        self._service = service

        self.messages_processed = Counter(
            "sentinelx_messages_processed_total",
            "Total messages processed",
            ["service", "crisis_type"],
            registry=registry,
        )

        self.processing_duration = Histogram(
            "sentinelx_processing_duration_seconds",
            "Time spent processing a batch",
            ["service"],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0],
            registry=registry,
        )

        self.errors_total = Counter(
            "sentinelx_errors_total",
            "Total processing errors",
            ["service", "error_type"],
            registry=registry,
        )

        self.batch_size = Gauge(
            "sentinelx_batch_size_current",
            "Current batch size being processed",
            ["service"],
            registry=registry,
        )

    # ── Convenience helpers ───────────────────────────────────────────────────

    def record_processed(self, crisis_type: str = "unknown", count: int = 1) -> None:
        self.messages_processed.labels(
            service=self._service,
            crisis_type=crisis_type,
        ).inc(count)

    def record_error(self, error_type: str = "unknown") -> None:
        self.errors_total.labels(
            service=self._service,
            error_type=error_type,
        ).inc()

    def set_batch_size(self, size: int) -> None:
        self.batch_size.labels(service=self._service).set(size)

    def timer(self):
        """Context manager for timing operations."""
        return self.processing_duration.labels(service=self._service).time()


_instances: dict[str, ServiceMetrics] = {}


def get_metrics(service_name: str) -> ServiceMetrics:
    """Return (or create) the ServiceMetrics instance for this service."""
    if service_name not in _instances:
        _instances[service_name] = ServiceMetrics(service_name)
    return _instances[service_name]


def start_metrics_server(port: int = 9090) -> None:
    """Start Prometheus HTTP server on given port (non-blocking)."""
    start_http_server(port)
