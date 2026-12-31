"""
Command-line interface for natsaga workers.

Usage:
    natsaga listener start --app myapp.main:orchestrator
    natsaga timeout-checker start --app myapp.main:orchestrator

    natsaga saga list --app myapp.main:orchestrator --status compensation_failed
    natsaga saga show <saga_id> --app myapp.main:orchestrator
    natsaga saga retry-compensation <saga_id> --app myapp.main:orchestrator
"""

import asyncio
import importlib
import json
import logging
import os
import signal
import sys
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, NoReturn

import nats
import typer

from natsaga.admin import SagaAdmin
from natsaga.core.models import SagaState, SagaStepLog
from natsaga.listener import SagaListener
from natsaga.observability import start_metrics_server
from natsaga.orchestrator import SagaOrchestrator
from natsaga.timeout_checker import TimeoutChecker

logger = logging.getLogger("natsaga.cli")

app = typer.Typer(help="natsaga worker CLI")
listener_app = typer.Typer(help="SagaListener worker commands")
checker_app = typer.Typer(help="TimeoutChecker worker commands")
saga_app = typer.Typer(help="Inspect sagas and act on stuck ones")

app.add_typer(listener_app, name="listener")
app.add_typer(checker_app, name="timeout-checker")
app.add_typer(saga_app, name="saga")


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


def _run(orchestrator: SagaOrchestrator, main: Callable[[], Awaitable[None]]) -> None:
    """
    asyncio.run(main()), then dispose the orchestrator's engine pool inside the
    same loop so connections are closed cleanly (no "Event loop is closed").
    """

    async def wrapper() -> None:
        try:
            await main()
        finally:
            engine = orchestrator.session_factory.kw.get("bind")
            if engine is not None:
                await engine.dispose()

    asyncio.run(wrapper())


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

    _run(orchestrator, run)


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

    _run(orchestrator, run)


# ── Operator commands ───────────────────────────────────────────────────────

_JSON_OPTION = typer.Option(False, "--json", help="Print JSON instead of text.")


def _parse_saga_id(value: str) -> uuid.UUID:
    try:
        return uuid.UUID(value)
    except ValueError:
        _fail(f"Invalid saga id {value!r}.")


def _state_dict(state: SagaState) -> dict[str, Any]:
    return {
        "id": str(state.id),
        "saga_type": state.saga_type,
        "status": state.status,
        "current_step": state.current_step,
        "last_error": state.last_error,
        "step_deadline": state.step_deadline.isoformat() if state.step_deadline else None,
        "created_at": state.created_at.isoformat(),
        "updated_at": state.updated_at.isoformat(),
        "payload": state.payload,
        "context": state.context,
    }


def _step_dict(step: SagaStepLog) -> dict[str, Any]:
    return {
        "step_index": step.step_index,
        "step_name": step.step_name,
        "direction": step.direction,
        "attempt": step.attempt,
        "outcome": step.outcome,
        "error": step.error,
        "started_at": step.started_at.isoformat(),
        "finished_at": step.finished_at.isoformat() if step.finished_at else None,
    }


@saga_app.command("list")
def list_sagas(
    app_path: str = _APP_OPTION,
    status: str | None = typer.Option(None, "--status", help="Filter by status"),
    saga_type: str | None = typer.Option(None, "--type", help="Filter by saga_type"),
    stale_minutes: int | None = typer.Option(
        None, "--stale-minutes", help="Only sagas not updated for this many minutes"
    ),
    limit: int = typer.Option(50, "--limit"),
    as_json: bool = _JSON_OPTION,
) -> None:
    """List sagas, most recently updated first."""
    orchestrator = load_orchestrator(app_path)
    updated_before = (
        datetime.now(tz=UTC) - timedelta(minutes=stale_minutes) if stale_minutes else None
    )

    async def run() -> None:
        try:
            sagas = await SagaAdmin(orchestrator.session_factory).list_sagas(
                status=status, saga_type=saga_type, updated_before=updated_before, limit=limit
            )
        except ValueError as exc:
            _fail(str(exc))
        if as_json:
            typer.echo(json.dumps([_state_dict(s) for s in sagas], indent=2))
            return
        if not sagas:
            typer.echo("No saga found.")
            return
        for s in sagas:
            error = f"  {s.last_error[:80]}" if s.last_error else ""
            typer.echo(
                f"{s.id}  {s.status:<19} {s.saga_type:<24} step={s.current_step:<3} "
                f"updated={s.updated_at:%Y-%m-%d %H:%M:%S}{error}"
            )

    _run(orchestrator, run)


@saga_app.command("show")
def show_saga(
    saga_id: str = typer.Argument(..., help="Saga id"),
    app_path: str = _APP_OPTION,
    as_json: bool = _JSON_OPTION,
) -> None:
    """Show one saga and its full step log."""
    orchestrator = load_orchestrator(app_path)
    sid = _parse_saga_id(saga_id)

    async def run() -> None:
        history = await SagaAdmin(orchestrator.session_factory).get_saga(sid)
        if history is None:
            _fail(f"Saga {sid} not found.")
        if as_json:
            data = _state_dict(history.state)
            data["steps"] = [_step_dict(step) for step in history.steps]
            typer.echo(json.dumps(data, indent=2))
            return
        s = history.state
        typer.echo(f"saga     {s.id}  ({s.saga_type})")
        typer.echo(f"status   {s.status}  current_step={s.current_step}")
        if s.last_error:
            typer.echo(f"error    {s.last_error}")
        typer.echo("steps")
        for step in history.steps:
            retry = f" attempt={step.attempt}" if step.attempt else ""
            error = f"  {step.error[:100]}" if step.error else ""
            typer.echo(
                f"  #{step.step_index} {step.step_name:<24} {step.direction:<10} "
                f"{step.outcome:<8}{retry}{error}"
            )

    _run(orchestrator, run)


@saga_app.command("retry-compensation")
def retry_compensation(
    saga_id: str = typer.Argument(..., help="Saga id (must be compensation_failed)"),
    app_path: str = _APP_OPTION,
) -> None:
    """
    Re-send the failed compensation of a 'compensation_failed' saga.

    The listener, timeout checker and relay must be running for the retried
    compensation to be delivered and its response processed.
    """
    orchestrator = load_orchestrator(app_path)
    sid = _parse_saga_id(saga_id)

    async def run() -> None:
        try:
            attempt = await orchestrator.retry_compensation(sid)
        except (LookupError, ValueError) as exc:
            _fail(str(exc))
        typer.echo(f"Compensation re-dispatched for saga {sid} (attempt {attempt}).")

    _run(orchestrator, run)


if __name__ == "__main__":
    app()
