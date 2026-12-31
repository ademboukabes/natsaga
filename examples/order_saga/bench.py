"""
End-to-end demo and throughput benchmark.

Runs the system the way it is deployed — every component in its own process,
started with its real CLI: nats-outbox relays, natsaga listeners and the fake
services. This process only starts N order sagas, waits until every one
reaches a terminal state, and reports throughput and step latency.

    docker compose -f examples/order_saga/docker-compose.yml up -d
    python -m examples.order_saga.bench --count 2000 --relays 4 --listeners 2

Every saga goes through real Postgres transactions and real JetStream round
trips. The numbers depend on your machine (Docker Desktop on macOS adds a lot
of I/O overhead); use them to compare configurations, not as absolute figures.

WARNING: truncates the saga and outbox tables of the example database first.
"""

import argparse
import asyncio
import contextlib
import os
import random
import signal
import sys
import tempfile
import time
from pathlib import Path
from typing import IO

import nats
from nats.js import JetStreamContext
from sqlalchemy import func, select, text

from natsaga.core.models import SagaState

from .app import COMMAND_STREAM, DATABASE_URL, NATS_URL, RESPONSE_STREAM, OrderSaga, engine
from .app import orchestrator as orch
from .infra import setup
from .services import CONSUMER as SERVICES_CONSUMER

TERMINAL = ("completed", "failed", "compensation_failed")
BIN = Path(sys.executable).parent


class Workers:
    """The worker processes of one benchmark run."""

    def __init__(self, relays: int, listeners: int, services: int, batch_size: int) -> None:
        self._specs: list[tuple[str, list[str]]] = (
            [("relay", [str(BIN / "nats-outbox"), "relay", "start", "--log-level", "ERROR"])]
            * relays
            + [
                (
                    "listener",
                    [
                        str(BIN / "natsaga"),
                        "listener",
                        "start",
                        "--batch-size",
                        str(batch_size),
                    ],
                )
            ]
            * listeners
            + [("services", [sys.executable, "-m", "examples.order_saga.services"])] * services
        )
        self.listeners = listeners
        self.services = services
        self._procs: list[tuple[str, asyncio.subprocess.Process, IO[bytes]]] = []

    async def start(self) -> None:
        env = {
            **os.environ,
            "PYTHONPATH": os.getcwd(),
            "OUTBOX_DATABASE_URL": DATABASE_URL,
            "OUTBOX_NATS_URL": NATS_URL,
            "OUTBOX_POLLING_INTERVAL": "0.05",
            "OUTBOX_BATCH_SIZE": "100",
            "NATSAGA_APP": "examples.order_saga.app:orchestrator",
            "NATSAGA_NATS_URL": NATS_URL,
            "NATSAGA_LOG_LEVEL": "ERROR",
        }
        for name, cmd in self._specs:
            log = tempfile.TemporaryFile()  # noqa: SIM115 - closed in stop()
            proc = await asyncio.create_subprocess_exec(
                *cmd, env=env, stdout=asyncio.subprocess.DEVNULL, stderr=log
            )
            self._procs.append((name, proc, log))

    def check_alive(self) -> None:
        for name, proc, log in self._procs:
            if proc.returncode is not None:
                log.seek(0)
                tail = log.read().decode(errors="replace")[-2000:]
                raise RuntimeError(f"{name} exited with {proc.returncode}:\n{tail}")

    async def stop(self) -> None:
        for _, proc, _ in self._procs:
            if proc.returncode is None:
                proc.send_signal(signal.SIGTERM)
        for _, proc, log in self._procs:
            try:
                await asyncio.wait_for(proc.wait(), timeout=10)
            except TimeoutError:
                proc.kill()
                await proc.wait()
            log.close()


async def _reset() -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text("TRUNCATE saga_state, saga_step_log, outbox_events RESTART IDENTITY CASCADE")
        )


async def _wait_ready(js: JetStreamContext, workers: Workers, timeout: float = 30.0) -> None:
    """Wait until every listener and service process has a pull request pending."""
    deadline = time.monotonic() + timeout
    while True:
        workers.check_alive()
        try:
            listener = await js.consumer_info(RESPONSE_STREAM, "natsaga")
            services = await js.consumer_info(COMMAND_STREAM, SERVICES_CONSUMER)
            if (listener.num_waiting or 0) >= workers.listeners and (
                services.num_waiting or 0
            ) >= workers.services:
                break
        except Exception:
            pass  # consumers not created yet
        if time.monotonic() > deadline:
            raise TimeoutError("workers did not become ready")
        await asyncio.sleep(0.2)
    await asyncio.sleep(1.0)  # relays have no readiness signal; let them connect


async def _wait_all_terminal(count: int, workers: Workers, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while True:
        workers.check_alive()
        async with orch.session_factory() as session:
            done = await session.scalar(
                select(func.count()).where(SagaState.status.in_(TERMINAL))
            )
        if done == count:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"only {done}/{count} sagas finished within {timeout}s")
        await asyncio.sleep(0.1)


async def _percentiles(sql_interval: str, table: str, where: str) -> tuple[float, ...]:
    async with engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP "
                    f"(ORDER BY extract(epoch FROM {sql_interval})) FROM {table} WHERE {where}"
                )
            )
        ).scalar_one()
    return tuple(v * 1000 for v in row)


async def _report(count: int, elapsed: float) -> None:
    async with engine.connect() as conn:
        rows = await conn.execute(text("SELECT status, count(*) FROM saga_state GROUP BY 1"))
        statuses = {str(status): int(n) for status, n in rows.all()}
    step = await _percentiles(
        "finished_at - started_at", "saga_step_log", "finished_at IS NOT NULL"
    )
    relay = await _percentiles(
        "published_at - created_at", "outbox_events", "published_at IS NOT NULL"
    )
    print()
    print(f"sagas        {count}  ({', '.join(f'{k}={v}' for k, v in sorted(statuses.items()))})")
    print(f"elapsed      {elapsed:.2f}s")
    print(f"throughput   {count / elapsed:.0f} sagas/s  ({count * 3 / elapsed:.0f} steps/s)")
    pct = "p50={:.0f}ms p95={:.0f}ms p99={:.0f}ms"
    print(f"step latency {pct.format(*step)} (dispatch → response applied)")
    print(f"  outbox→NATS {pct.format(*relay)} (relay share of it)")


async def main(args: argparse.Namespace) -> None:
    nc = await nats.connect(NATS_URL)
    js = nc.jetstream()
    await setup(js)
    await _reset()

    workers = Workers(args.relays, args.listeners, args.service_procs, args.batch_size)
    try:
        await workers.start()
        await _wait_ready(js, workers)

        print(
            f"Starting {args.count} sagas ({args.failure_rate:.0%} rejected by inventory) — "
            f"{args.relays} relay(s), {args.listeners} listener(s) "
            f"[batch {args.batch_size}], {args.service_procs} service process(es)"
        )
        started = time.monotonic()
        gate = asyncio.Semaphore(args.start_concurrency)

        async def start_one(i: int) -> None:
            amount = 500.0 if random.random() < args.failure_rate else 50.0
            async with gate:
                await orch.start(OrderSaga, payload={"order": i, "amount": amount})

        await asyncio.gather(*(start_one(i) for i in range(args.count)))
        await _wait_all_terminal(args.count, workers, timeout=max(60.0, args.count / 10))
        await _report(args.count, time.monotonic() - started)
    finally:
        await workers.stop()
        with contextlib.suppress(Exception):
            await nc.close()
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="natsaga end-to-end benchmark")
    parser.add_argument("--count", type=int, default=1000, help="number of sagas")
    parser.add_argument("--failure-rate", type=float, default=0.2)
    parser.add_argument("--relays", type=int, default=4, help="nats-outbox relay processes")
    parser.add_argument("--listeners", type=int, default=2, help="natsaga listener processes")
    parser.add_argument("--service-procs", type=int, default=2, help="fake service processes")
    parser.add_argument("--batch-size", type=int, default=32, help="listener batch size")
    parser.add_argument("--start-concurrency", type=int, default=20)
    asyncio.run(main(parser.parse_args()))
