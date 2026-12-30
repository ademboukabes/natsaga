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
from typing import Any

import nats
import typer

from natsaga.listener import SagaListener
from natsaga.observability import start_metrics_server
from natsaga.orchestrator import SagaOrchestrator
from natsaga.timeout_checker import TimeoutChecker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

app = typer.Typer(help="natsaga worker CLI")
listener_app = typer.Typer(help="SagaListener worker commands")
checker_app = typer.Typer(help="TimeoutChecker worker commands")

app.add_typer(listener_app, name="listener")
app.add_typer(checker_app, name="timeout-checker")

_METRICS_PORT_OPTION = typer.Option(
    0,
    "--metrics-port",
    help=(
        "Expose Prometheus metrics on this port (0 disables). Metrics are only "
        "recorded if the orchestrator was created with metrics=SagaMetrics()."
    ),
    envvar="NATSAGA_METRICS_PORT",
)


def import_attribute(path: str) -> Any:
    """Import an attribute from a module, e.g. 'myapp.orchestrator:orchestrator'."""
    try:
        module_path, attr_name = path.split(":")
    except ValueError:
        logger.error("Invalid --app format. Use 'module.path:variable_name'")
        raise typer.Exit(1) from None

    try:
        module = importlib.import_module(module_path)
    except ImportError as exc:
        logger.error(f"Could not import module {module_path!r}: {exc}")
        raise typer.Exit(1) from exc

    try:
        return getattr(module, attr_name)
    except AttributeError:
        logger.error(f"Module {module_path!r} has no attribute {attr_name!r}")
        raise typer.Exit(1) from None


@listener_app.command("start")
def start_listener(
    app_path: str = typer.Option(
        ...,
        "--app",
        "-A",
        help="Path to the SagaOrchestrator instance (e.g. myapp.main:orchestrator)",
        envvar="NATSAGA_APP",
    ),
    nats_url: str = typer.Option(
        "nats://localhost:4222",
        "--nats-url",
        help="NATS server URL",
        envvar="NATSAGA_NATS_URL",
    ),
    stream_name: str = typer.Option(
        "SAGA_RESPONSES",
        "--stream-name",
        help="JetStream stream name for saga responses",
        envvar="NATSAGA_STREAM_NAME",
    ),
    metrics_port: int = _METRICS_PORT_OPTION,
) -> None:
    """Start the SagaListener worker."""
    sys.path.insert(0, os.getcwd())
    orchestrator = import_attribute(app_path)
    if not isinstance(orchestrator, SagaOrchestrator):
        logger.error(f"{app_path} is not a SagaOrchestrator instance.")
        raise typer.Exit(1)

    async def run() -> None:
        await start_metrics_server(metrics_port)
        logger.info(f"Connecting to NATS at {nats_url}...")
        nc = await nats.connect(nats_url)
        listener = await SagaListener.from_nats_client(
            nc,
            orchestrator=orchestrator,
            stream_name=stream_name,
        )
        logger.info(f"Starting SagaListener (stream={stream_name})...")
        await listener.subscribe_all()

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop_event.set)

        logger.info("SagaListener is running. Press Ctrl+C to stop.")
        await stop_event.wait()
        logger.info("Shutting down...")
        await listener.stop()
        await nc.close()

    asyncio.run(run())


@checker_app.command("start")
def start_checker(
    app_path: str = typer.Option(
        ...,
        "--app",
        "-A",
        help="Path to the SagaOrchestrator instance (e.g. myapp.main:orchestrator)",
        envvar="NATSAGA_APP",
    ),
    poll_interval: float = typer.Option(
        5.0,
        "--poll-interval",
        help="Poll interval in seconds",
        envvar="NATSAGA_TIMEOUT_POLL_INTERVAL",
    ),
    metrics_port: int = _METRICS_PORT_OPTION,
) -> None:
    """Start the TimeoutChecker worker."""
    sys.path.insert(0, os.getcwd())
    orchestrator = import_attribute(app_path)
    if not isinstance(orchestrator, SagaOrchestrator):
        logger.error(f"{app_path} is not a SagaOrchestrator instance.")
        raise typer.Exit(1)

    session_factory = orchestrator.session_factory

    async def run() -> None:
        await start_metrics_server(metrics_port)
        checker = TimeoutChecker(
            session_factory=session_factory,
            orchestrator=orchestrator,
            poll_interval_seconds=poll_interval,
        )
        logger.info(f"Starting TimeoutChecker (poll_interval={poll_interval}s)...")
        await checker.start()

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop_event.set)

        logger.info("TimeoutChecker is running. Press Ctrl+C to stop.")
        await stop_event.wait()
        logger.info("Shutting down...")
        await checker.stop()

    asyncio.run(run())


if __name__ == "__main__":
    app()
