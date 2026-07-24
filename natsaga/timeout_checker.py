"""
TimeoutChecker — background worker that detects and handles timed-out saga steps.

Design
------
The orchestrator dispatches a step command and sets saga_state.step_deadline to
now() + step.timeout_seconds. If the target microservice never responds within
that window, the step_deadline passes without on_step_success/on_step_failure
being called. Without an active detector, the saga would remain stuck in
status='running' indefinitely — which is a correctness bug, not a feature gap.

The TimeoutChecker polls the partial index idx_saga_timeout at a configurable
interval (default: 5s). For each expired saga, it calls
orchestrator.on_step_failure() with a synthetic timeout error, triggering the
normal compensation cascade.

Polling vs LISTEN/NOTIFY
-------------------------
A more sophisticated approach would use a PostgreSQL AFTER UPDATE trigger to
fire pg_notify('saga_deadline', saga_id) whenever step_deadline is set, with
the worker running LISTEN saga_deadline and a fallback poll. This would reduce
mean detection latency to sub-second.

V1 uses polling for simplicity: one fewer DDL artifact (trigger) to manage in
migrations, and the 5s poll interval is acceptable in practice — the minimum
recommended step.timeout_seconds is 30s, giving a worst-case 5s/30s ≈ 16%
overshoot. LISTEN/NOTIFY is the correct V2 upgrade if sub-second detection
is needed. Complexity deferred, not dismissed.

Idempotency
-----------
on_step_failure() uses the SELECT FOR UPDATE guard: if the saga was already
handled between the poll SELECT and the on_step_failure() call (e.g. a real
response arrived concurrently), the guard detects the state mismatch and skips.
No double-compensation is possible.

Multiple instances
------------------
Multiple TimeoutChecker instances can run in parallel safely. The poll query
uses FOR UPDATE SKIP LOCKED, so each worker locks only the rows it is
processing. Expired sagas are distributed across workers without contention.
"""

import asyncio
import logging
import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .core.models import SagaState
from .orchestrator import SagaOrchestrator

logger = logging.getLogger(__name__)

# Maximum number of expired sagas processed per poll tick.
# Keeps each poll transaction short; remaining expired sagas are picked up
# on the next tick. Adjust upward if your saga volume justifies it.
_POLL_BATCH_SIZE = 50


class TimeoutChecker:
    """
    Background worker that detects expired saga step deadlines and triggers compensation.

    Usage::

        checker = TimeoutChecker(
            session_factory=session_factory,
            orchestrator=orchestrator,
            poll_interval_seconds=5.0,
        )
        await checker.start()

        # In your shutdown handler:
        await checker.stop()

    Or as an async context manager::

        async with TimeoutChecker(session_factory, orchestrator) as checker:
            await checker.run_forever()
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        orchestrator: SagaOrchestrator,
        *,
        poll_interval_seconds: float = 5.0,
    ) -> None:
        """
        Parameters
        ----------
        session_factory:
            SQLAlchemy async session factory. A fresh session is used per poll tick.
        orchestrator:
            The SagaOrchestrator instance. Its on_step_failure() is called for
            each expired saga.
        poll_interval_seconds:
            Seconds between poll ticks. Default 5s.
            Minimum recommended value: 1.0.
            The actual detection latency is at most poll_interval_seconds +
            the time to process the batch. For step timeouts ≥ 30s, 5s gives
            a worst-case 16% overshoot.
        """
        if poll_interval_seconds < 1.0:
            raise ValueError(
                f"poll_interval_seconds must be >= 1.0, got {poll_interval_seconds}."
            )
        self._session_factory = session_factory
        self._orchestrator = orchestrator
        self._poll_interval = poll_interval_seconds
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """
        Start the background polling loop as an asyncio task.

        Returns immediately. Call stop() to shut down gracefully.
        """
        if self._task is not None and not self._task.done():
            raise RuntimeError("TimeoutChecker is already running.")
        self._stop_event.clear()
        self._task = asyncio.create_task(self._loop(), name="natsaga-timeout-checker")
        logger.info(
            "TimeoutChecker started (poll_interval=%.1fs batch_size=%d)",
            self._poll_interval,
            _POLL_BATCH_SIZE,
        )

    async def stop(self) -> None:
        """
        Signal the polling loop to stop and wait for it to finish.

        Safe to call multiple times.
        """
        self._stop_event.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=self._poll_interval + 5.0)
            except TimeoutError:
                logger.warning("TimeoutChecker did not stop cleanly — cancelling task.")
                self._task.cancel()
            self._task = None
        logger.info("TimeoutChecker stopped.")

    async def run_forever(self) -> None:
        """
        Run the polling loop in the current coroutine until stop() is called.

        Use this instead of start() when you want to await the loop directly
        (e.g. as the main coroutine of a dedicated worker process).
        """
        await self._loop()

    async def __aenter__(self) -> "TimeoutChecker":
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.stop()

    # ── Poll loop ─────────────────────────────────────────────────────────────

    async def _loop(self) -> None:
        """Main polling loop. Runs until _stop_event is set."""
        while not self._stop_event.is_set():
            try:
                expired = await self._fetch_expired()
                if expired:
                    logger.info(
                        "TimeoutChecker: %d expired saga(s) detected.", len(expired)
                    )
                    for saga_id, step_index, status, saga_type, deadline in expired:
                        await self._handle_timeout(saga_id, step_index, status, saga_type, deadline)
            except Exception as exc:
                # Log and continue — a transient DB error should not kill the worker.
                logger.exception(
                    "TimeoutChecker poll tick error: %s. Retrying after %.1fs.",
                    exc,
                    self._poll_interval,
                )

            try:
                await asyncio.wait_for(
                    asyncio.shield(self._stop_event.wait()),
                    timeout=self._poll_interval,
                )
                break  # stop_event was set
            except TimeoutError:
                pass  # normal: poll interval elapsed, run next tick

    async def _fetch_expired(
        self,
    ) -> list[tuple[uuid.UUID, int, str, str, datetime]]:
        """
        Fetch up to _POLL_BATCH_SIZE sagas whose step_deadline has passed.

        Uses FOR UPDATE SKIP LOCKED so parallel TimeoutChecker instances
        do not process the same saga concurrently.

        Returns a list of (saga_id, current_step, saga_type, step_deadline) tuples.
        The lock is released immediately after the SELECT — the actual state
        mutation happens in on_step_failure() with its own SELECT FOR UPDATE.
        """
        now = datetime.now(tz=UTC)
        async with self._session_factory() as session, session.begin():
            result = await session.execute(
                select(
                    SagaState.id,
                    SagaState.current_step,
                    SagaState.status,
                    SagaState.saga_type,
                    SagaState.step_deadline,
                )
                .where(
                    SagaState.status.in_(["running", "compensating"]),
                    SagaState.step_deadline.is_not(None),
                    SagaState.step_deadline < now,
                )
                .order_by(SagaState.step_deadline)
                .limit(_POLL_BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
            rows = result.all()

        return [
            (
                uuid.UUID(str(r.id)),
                int(r.current_step),
                str(r.status),
                str(r.saga_type),
                r.step_deadline,
            )
            for r in rows
        ]

    async def _handle_timeout(
        self,
        saga_id: uuid.UUID,
        step_index: int,
        status: str,
        saga_type: str,
        deadline: datetime,
    ) -> None:
        """
        Trigger compensation for a single timed-out saga step.

        Delegates to on_step_failure() with a synthetic timeout error message.
        The SELECT FOR UPDATE inside on_step_failure() re-validates the state
        before any mutation — if the step was completed between the poll and
        this call, the guard skips it cleanly.
        """
        overdue_seconds = (datetime.now(tz=UTC) - deadline).total_seconds()
        error = (
            f"Step timeout: no response received within the configured deadline. "
            f"Overdue by {overdue_seconds:.1f}s. "
            f"saga_id={saga_id} step_index={step_index} saga_type={saga_type!r}."
        )
        logger.warning(
            "Timeout detected: saga_id=%s step=%d type=%r overdue=%.1fs",
            saga_id,
            step_index,
            saga_type,
            overdue_seconds,
        )
        try:
            if status == "running":
                await self._orchestrator.on_step_failure(saga_id, step_index, error)
            elif status == "compensating":
                await self._orchestrator.on_compensation_failure(saga_id, step_index, error)
        except Exception as exc:
            logger.exception(
                "Error handling timeout for saga_id=%s step=%d: %s",
                saga_id,
                step_index,
                exc,
            )
