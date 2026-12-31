"""
Command-line interface for natsaga workers.

Usage:
    natsaga listener start --app myapp.main:orchestrator
    natsaga timeout-checker start --app myapp.main:orchestrator
"""

import asyncio
import importlib
import logging
import os
import signal
import sys
from collections.abc import Awaitable, Callable
from typing import NoReturn

import nats
import typer

from natsaga.listener import SagaListener
from natsaga.observability import start_metrics_server
from natsaga.orchestrator import SagaOrchestrator
from natsaga.timeout_checker import TimeoutChecker

logger = logging.getLogger("natsaga.cli")

app = typer.Typer(help="natsaga worker CLI")
listener_app = typer.Typer(help="SagaListener worker commands")
checker_app = typer.Typer(help="TimeoutChecker worker commands")

app.add_typer(listener_app, name="listener")
app.add_typer(checker_app, name="timeout-checker")


@app.callback()
def _configure(
    log_level: str = typer.Option("INFO", "--log-level", envvar="NATSAGA_LOG_LEVEL"),
) -> None:
    """Configure logging for every command (not at import time)."""
    logging.basicConfig(
        level=log_level.upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )


_APP_OPTION = typer.Option(
    ...,
    "--app",
    "-A",
    help="Path to the SagaOrchestrator instance (e.g. myapp.main:orchestrator)",
    envvar="NATSAGA_APP",
)
_METRICS_PORT_OPTION = typer.Option(
    0,
    "--metrics-port",
    help=(
        "Expose Prometheus metrics on this port (0 disables). Metrics are only "
        "recorded if the orchestrator was created with metrics=SagaMetrics()."
    ),
    envvar="NATSAGA_METRICS_PORT",
)


def load_orchestrator(path: str) -> SagaOrchestrator:
    """Import 'module.path:attribute' and check it is a usable SagaOrchestrator."""
    sys.path.insert(0, os.getcwd())
    module_path, sep, attr_name = path.partition(":")
    if not sep or not module_path or not attr_name:
        _fail("Invalid --app format. Use 'module.path:variable_name'.")

    try:
        module = importlib.import_module(module_path)
    except ImportError as exc:
        _fail(f"Could not import module {module_path!r}: {exc}")

    orchestrator = getattr(module, attr_name, None)
    if not isinstance(orchestrator, SagaOrchestrator):
        _fail(f"{path} is not a SagaOrchestrator instance.")
    if not orchestrator.registered_sagas():
        _fail(f"{path} has no registered saga. Call orchestrator.register(...) at import.")
    return orchestrator


def _fail(message: str) -> NoReturn:
    logger.error(message)
    raise typer.Exit(1)


async def _run_until_signal(
    start: Callable[[], Awaitable[None]],
    stop: Callable[[], Awaitable[None]],
) -> None:
    """Run start(), wait for SIGINT/SIGTERM, then run stop()."""
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await start()
    logger.info("Running. Press Ctrl+C to stop.")
    await stop_event.wait()
    logger.info("Shutting down...")
    await stop()


@listener_app.command("start")
def start_listener(
    app_path: str = _APP_OPTION,
    nats_url: str = typer.Option(
        "nats://localhost:4222", "--nats-url", help="NATS server URL", envvar="NATSAGA_NATS_URL"
    ),
    stream_name: str = typer.Option(
        "SAGA_RESPONSES",
        "--stream-name",
        help="JetStream stream name for saga responses",
        envvar="NATSAGA_STREAM_NAME",
    ),
    consumer_name: str = typer.Option(
        "natsaga",
        "--consumer-name",
        help="Durable consumer name, shared by all listener instances of one app",
        envvar="NATSAGA_CONSUMER_NAME",
    ),
    batch_size: int = typer.Option(
        32,
        "--batch-size",
        help="Messages fetched and processed concurrently per batch",
        envvar="NATSAGA_BATCH_SIZE",
    ),
    metrics_port: int = _METRICS_PORT_OPTION,
) -> None:
    """Start the SagaListener worker."""
    orchestrator = load_orchestrator(app_path)

    async def run() -> None:
        await start_metrics_server(metrics_port)
        logger.info("Connecting to NATS at %s...", nats_url)
        nc = await nats.connect(nats_url)
        listener = SagaListener(
            nc.jetstream(),
            orchestrator,
            stream_name,
            consumer_name=consumer_name,
            batch_size=batch_size,
        )

        async def stop() -> None:
            await listener.stop()
            await nc.close()

        await _run_until_signal(listener.start, stop)

    asyncio.run(run())


@checker_app.command("start")
def start_checker(
    app_path: str = _APP_OPTION,
    poll_interval: float = typer.Option(
        5.0,
        "--poll-interval",
        help="Poll interval in seconds",
        envvar="NATSAGA_TIMEOUT_POLL_INTERVAL",
    ),
    metrics_port: int = _METRICS_PORT_OPTION,
) -> None:
    """Start the TimeoutChecker worker."""
    orchestrator = load_orchestrator(app_path)

    async def run() -> None:
        await start_metrics_server(metrics_port)
        checker = TimeoutChecker(
            session_factory=orchestrator.session_factory,
            orchestrator=orchestrator,
            poll_interval_seconds=poll_interval,
        )
        await _run_until_signal(checker.start, checker.stop)

    asyncio.run(run())


if __name__ == "__main__":
    app()
