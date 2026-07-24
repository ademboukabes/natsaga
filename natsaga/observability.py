"""
Prometheus metrics for natsaga.

This module is optional — the library works without prometheus-client installed.
Install it with: pip install natsaga[metrics]

Metrics exposed
---------------
saga_started_total (Counter):
    One increment per saga.start() call.
    Labels: saga_type

saga_completed_total (Counter):
    One increment when a saga reaches status='completed'.
    Labels: saga_type

saga_failed_total (Counter):
    One increment when a saga reaches status='failed' (all compensations done).
    Labels: saga_type

saga_compensation_failed_total (Counter):
    One increment when a saga reaches status='compensation_failed'.
    Labels: saga_type
    Alert: this metric > 0 requires human intervention.
    V1 policy: no automatic retry. See orchestrator.on_compensation_failure().

saga_step_duration_seconds (Histogram):
    Time from step command dispatch (started_at) to response received (finished_at).
    Labels: saga_type, step_name, direction ('forward'|'compensate')

Usage (programmatic)::

    from natsaga.observability import SagaMetrics, start_metrics_server

    metrics = SagaMetrics()
    await start_metrics_server(port=9091)

    # Pass to SagaOrchestrator (not yet wired — V1 metrics are incremented
    # directly in the orchestrator methods via the metrics instance).
"""

import asyncio
import logging
from typing import Any

logger = logging.getLogger(__name__)

try:
    from prometheus_client import (  # pyright: ignore[reportMissingImports]
        Counter,
        Histogram,
        start_http_server,
    )

    _PROMETHEUS_AVAILABLE = True
except ImportError:
    _PROMETHEUS_AVAILABLE = False

    class _DummyMetric:
        def __call__(self, *args: Any, **kwargs: Any) -> Any:
            return self

        def labels(self, *args: Any, **kwargs: Any) -> Any:
            return self

        def inc(self, *args: Any, **kwargs: Any) -> None:
            pass

        def observe(self, *args: Any, **kwargs: Any) -> None:
            pass

    Counter = Histogram = start_http_server = _DummyMetric()


class SagaMetrics:
    """
    Container for all natsaga Prometheus metric objects.

    Instantiate once and pass to SagaOrchestrator. Creating multiple instances
    with the same metric names will raise a ValueError from prometheus-client.
    Use a module-level singleton or a dependency-injection container.

    Parameters
    ----------
    namespace:
        Prefix for all metric names. Default: "saga".
        Change this if you have multiple saga orchestrators in the same process.
    """

    def __init__(self, namespace: str = "saga") -> None:
        if not _PROMETHEUS_AVAILABLE:
            raise ImportError(
                "prometheus-client is not installed. "
                "Install it with: pip install natsaga[metrics]"
            )

        self.started_total = Counter(
            f"{namespace}_started_total",
            "Total number of saga instances started.",
            ["saga_type"],
        )

        self.completed_total = Counter(
            f"{namespace}_completed_total",
            "Total number of saga instances that reached status=completed.",
            ["saga_type"],
        )

        self.failed_total = Counter(
            f"{namespace}_failed_total",
            "Total number of saga instances that reached status=failed "
            "(forward step failed, all compensations succeeded).",
            ["saga_type"],
        )

        self.compensation_failed_total = Counter(
            f"{namespace}_compensation_failed_total",
            "Total number of saga instances that reached status=compensation_failed. "
            "Non-zero value requires human intervention (V1 policy: no auto-retry).",
            ["saga_type"],
        )

        self.step_duration_seconds = Histogram(
            f"{namespace}_step_duration_seconds",
            "Time in seconds from step command dispatch to response received. "
            "Measures end-to-end step latency including NATS roundtrip and "
            "microservice processing time.",
            ["saga_type", "step_name", "direction"],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0],
        )

        logger.info(
            "SagaMetrics initialized (namespace=%r). "
            "Expose via start_metrics_server() or an existing Prometheus endpoint.",
            namespace,
        )


async def start_metrics_server(port: int, addr: str = "") -> None:
    """
    Start a Prometheus HTTP server in a background thread.

    Parameters
    ----------
    port:
        TCP port to listen on. Set to 0 to disable (no-op).
    addr:
        Interface to bind to. Default: all interfaces.
    """
    if not _PROMETHEUS_AVAILABLE:
        logger.warning(
            "prometheus-client not installed; metrics server not started. "
            "Install with: pip install natsaga[metrics]"
        )
        return

    if port == 0:
        logger.debug("Metrics port=0, Prometheus metrics server disabled.")
        return

    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, lambda: start_http_server(port, addr=addr))
    logger.info("Prometheus metrics server started on :%d/metrics", port)
