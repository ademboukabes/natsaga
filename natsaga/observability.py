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
    from natsaga.orchestrator import SagaOrchestrator

    metrics = SagaMetrics()
    orchestrator = SagaOrchestrator(session_factory, metrics=metrics)
    await start_metrics_server(port=9091)

Counters are incremented after the corresponding transaction commits, so a
metric never reports a transition that was rolled back.
"""

import asyncio
import logging
from typing import TYPE_CHECKING, Any

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    # Imported only during type-checking (prometheus_client may not be installed).
    # At runtime, we check _PROMETHEUS_AVAILABLE and raise ImportError if needed.
    pass  # pyright: ignore[reportMissingImports]

try:
    from prometheus_client import (  # pyright: ignore[reportMissingImports]
        Counter as _Counter,
    )
    from prometheus_client import (
        Histogram as _Histogram,
    )
    from prometheus_client import (
        start_http_server as _start_http_server,
    )

    _PROMETHEUS_AVAILABLE = True

    # Expose under the canonical names for use in SagaMetrics.__init__.
    _counter_cls: Any = _Counter
    _histogram_cls: Any = _Histogram
    _start_server: Any = _start_http_server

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

    _counter_cls = _DummyMetric()
    _histogram_cls = _DummyMetric()
    _start_server = _DummyMetric()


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
    registry:
        Optional prometheus_client CollectorRegistry. Defaults to the global
        REGISTRY. Pass a dedicated registry in tests to avoid duplicate-name
        errors when several SagaMetrics instances are created.
    """

    def __init__(self, namespace: str = "saga", registry: Any = None) -> None:
        if not _PROMETHEUS_AVAILABLE:
            raise ImportError(
                "prometheus-client is not installed. "
                "Install it with: pip install natsaga[metrics]"
            )

        extra: dict[str, Any] = {} if registry is None else {"registry": registry}

        self.started_total: Any = _counter_cls(
            f"{namespace}_started_total",
            "Total number of saga instances started.",
            ["saga_type"],
            **extra,
        )

        self.completed_total: Any = _counter_cls(
            f"{namespace}_completed_total",
            "Total number of saga instances that reached status=completed.",
            ["saga_type"],
            **extra,
        )

        self.failed_total: Any = _counter_cls(
            f"{namespace}_failed_total",
            "Total number of saga instances that reached status=failed "
            "(forward step failed, all compensations succeeded).",
            ["saga_type"],
            **extra,
        )

        self.compensation_failed_total: Any = _counter_cls(
            f"{namespace}_compensation_failed_total",
            "Total number of saga instances that reached status=compensation_failed. "
            "Non-zero value requires human intervention (V1 policy: no auto-retry).",
            ["saga_type"],
            **extra,
        )

        self.step_duration_seconds: Any = _histogram_cls(
            f"{namespace}_step_duration_seconds",
            "Time in seconds from step command dispatch to response received. "
            "Measures end-to-end step latency including NATS roundtrip and "
            "microservice processing time.",
            ["saga_type", "step_name", "direction"],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0],
            **extra,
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
    await loop.run_in_executor(None, lambda: _start_server(port, addr=addr))
    logger.info("Prometheus metrics server started on :%d/metrics", port)
