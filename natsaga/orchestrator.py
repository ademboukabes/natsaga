"""
SagaOrchestrator — the central coordinator for orchestration-based sagas.

Responsibilities
----------------
1. start()                    — persist a new SagaState row and dispatch the first step command.
2. on_step_success()          — advance the saga to the next step (or complete it).
3. on_step_failure()          — begin the compensation sequence in reverse order.
4. on_compensation_success()  — dispatch the next compensation command (or finalize).
5. on_compensation_failure()  — mark the saga compensation_failed (terminal).

Atomic guarantee
----------------
Every state transition (SagaState update + next command publication) is
performed inside a single outbox_transaction() call from nats-outbox. This
reuses the Transactional Outbox Pattern to guarantee that the state update and
the NATS command publication either both succeed or both fail — no partial state.

Idempotency guarantee
---------------------
Each step command is published with a deterministic UUID v5 event_id derived
from (saga_id, step_index, direction). If the process crashes after committing
but before the relay publishes, the relay retries the already-persisted outbox
row with the same event_id, which JetStream deduplicates via its Nats-Msg-Id
window. The saga never re-dispatches a command that was already committed.

Concurrency safety (duplicate response guard)
---------------------------------------------
Every on_* handler begins with:
    SELECT saga_state WHERE id = ? FOR UPDATE  (within outbox_transaction)
This acquires a row-level lock that is held until COMMIT. Concurrent workers
processing the same response are serialized: the second worker reads the
post-commit state, detects that (status, current_step) no longer matches what
the response expects, and skips.

Compensation failure policy (V1)
---------------------------------
If a compensation itself fails, the saga is marked compensation_failed and the
failure is logged at ERROR level. No automatic retry is attempted. This is a
documented V1 trade-off: compensation retry requires careful deduplication and
backoff logic that is deferred to V2. The compensation_failed status is exposed
as a Prometheus metric for human intervention.
"""

import logging
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from nats_outbox.core.outbox import OutboxTransaction, outbox_transaction
from sqlalchemy import Interval, func, select, type_coerce, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .core.models import SagaState, SagaStepLog
from .core.saga import Saga
from .observability import SagaMetrics

logger = logging.getLogger(__name__)

_MAX_ERROR_LENGTH = 2000

FORWARD = "forward"
COMPENSATE = "compensate"


def _deterministic_event_id(
    saga_id: uuid.UUID,
    step_index: int,
    direction: str,
    attempt: int = 0,
) -> uuid.UUID:
    """
    Produce a deterministic UUID v5 for the outbox event that dispatches a step.

    Inputs: (saga_id, step_index, direction[, attempt]). attempt 0 — the normal
    execution — keeps the original 3-part name, so ids are stable across
    versions; an operator retry (attempt >= 1) gets a distinct id, otherwise
    JetStream would deduplicate the retried command away.
    Namespace: uuid.NAMESPACE_URL (stable, well-known, cross-process)

    This UUID is passed as event_id= to outbox_transaction.publish_event().
    nats-outbox freezes it as the Nats-Msg-Id NATS header at write time.
    On relay retry or process restart, the same UUID is produced — JetStream's
    dedup window silently drops the re-published message.

    At-least-once delivery guarantee: within the JetStream dedup window
    (configurable on the stream, default 2 minutes), this prevents duplicate
    command delivery. Outside the window, the target microservice is responsible
    for its own idempotency.
    """
    name = f"{saga_id}:{step_index}:{direction}"
    if attempt:
        name += f":{attempt}"
    return uuid.uuid5(uuid.NAMESPACE_URL, name)


def _truncate_error(error: str) -> str:
    """Truncate error strings to _MAX_ERROR_LENGTH characters for storage."""
    if len(error) <= _MAX_ERROR_LENGTH:
        return error
    return error[:_MAX_ERROR_LENGTH] + f"... [truncated to {_MAX_ERROR_LENGTH} chars]"


@dataclass(frozen=True)
class _Transition:
    """
    What a committed transition should report to metrics.

    Built inside the transaction, emitted only after it commits, so metrics
    never count a transition that was rolled back.
    """

    saga_type: str
    step_name: str
    direction: str
    duration_seconds: float | None
    terminal_status: str | None = None


class SagaOrchestrator:
    """
    Central coordinator for orchestration-based sagas.

    Usage::

        engine = create_async_engine(settings.database_url)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)

        orchestrator = SagaOrchestrator(session_factory, metrics=SagaMetrics())
        orchestrator.register(OrderCreationSaga)

        # Start a new saga
        saga_id = await orchestrator.start(
            OrderCreationSaga,
            payload={"order_id": str(order.id), "amount": 99.90},
        )

        # Called by SagaListener on receiving a step success/failure response
        await orchestrator.on_step_success(saga_id, step_index=0, result={"payment_ref": "ch_123"})
        await orchestrator.on_step_failure(saga_id, step_index=1, error="Inventory exhausted")
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        metrics: SagaMetrics | None = None,
    ) -> None:
        """
        Parameters
        ----------
        session_factory:
            SQLAlchemy async session factory. Each transition opens its own session.
        metrics:
            Optional SagaMetrics instance. When given, counters and the step
            duration histogram are updated after each committed transition.
        """
        self._session_factory = session_factory
        self._metrics = metrics
        self._registry: dict[str, type[Saga]] = {}
        # Command subject → direction it serves, across all registered sagas.
        self._directions: dict[str, str] = {}

    # ── Public accessors ─────────────────────────────────────────────────────

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        """The session factory this orchestrator uses (shared with the workers)."""
        return self._session_factory

    def registered_sagas(self) -> list[type[Saga]]:
        """All registered Saga subclasses, in registration order."""
        return list(self._registry.values())

    def subject_directions(self) -> dict[str, str]:
        """
        Map every registered command subject to the direction it serves
        (FORWARD for action subjects, COMPENSATE for compensation subjects).

        Responses arrive on "{subject}.response.{saga_id}.{step_index}"; this
        mapping is how the listener knows which handler a response belongs to.
        """
        return dict(self._directions)

    # ── Registration ─────────────────────────────────────────────────────────

    def register(self, saga_cls: type[Saga]) -> None:
        """
        Register a Saga subclass with this orchestrator.

        Validates the saga definition (saga_type, steps, unique step names)
        and stores it in the registry keyed by saga_type.

        Raises
        ------
        ValueError
            If the saga definition is invalid or if a saga with the same
            saga_type is already registered.
        """
        saga_cls.validate()
        if saga_cls.saga_type in self._registry:
            existing = self._registry[saga_cls.saga_type]
            raise ValueError(
                f"Saga type {saga_cls.saga_type!r} is already registered "
                f"(registered class: {existing.__name__!r}, "
                f"new class: {saga_cls.__name__!r}). "
                "saga_type must be unique across all registered Saga subclasses."
            )

        new_directions: dict[str, str] = {}
        for step in saga_cls.step_list():
            new_directions[step.action_subject] = FORWARD
            new_directions[step.compensation_subject] = COMPENSATE
        conflicts = sorted(
            subject
            for subject, direction in new_directions.items()
            if self._directions.get(subject, direction) != direction
        )
        if conflicts:
            raise ValueError(
                f"Saga {saga_cls.saga_type!r}: subjects {conflicts} are already used "
                "in the opposite direction (action vs compensation) by another "
                "registered saga. A subject must serve a single direction."
            )

        self._registry[saga_cls.saga_type] = saga_cls
        self._directions.update(new_directions)
        logger.info(
            "Registered saga type %r (%d steps)",
            saga_cls.saga_type,
            saga_cls.num_steps(),
        )

    def _get_saga_cls(self, saga_type: str) -> type[Saga]:
        """Look up a registered Saga class by type string. Raises KeyError if not found."""
        try:
            return self._registry[saga_type]
        except KeyError:
            raise KeyError(
                f"Unknown saga_type {saga_type!r}. "
                f"Registered types: {list(self._registry.keys())}. "
                "Did you call orchestrator.register(YourSagaClass)?"
            ) from None

    # ── Start ─────────────────────────────────────────────────────────────────

    async def start(
        self,
        saga_cls: type[Saga],
        payload: dict[str, Any],
        *,
        saga_id: uuid.UUID | None = None,
        session: AsyncSession | None = None,
    ) -> uuid.UUID:
        """
        Persist a new SagaState row and dispatch the first step command.

        Atomicity: the INSERT into saga_state and the INSERT into outbox_events
        (first step command) are committed in a single transaction via
        outbox_transaction(). Either both succeed or neither does.

        Parameters
        ----------
        saga_cls:
            The Saga subclass defining the steps. Must be registered.
        payload:
            Immutable input data for this saga instance. Stored verbatim in
            saga_state.payload and never modified.
        saga_id:
            Optional: provide a pre-generated UUID. Useful when the caller
            needs to know the saga_id before creation (e.g. to store it on a
            domain object). If omitted, a UUID4 is generated.
        session:
            Optional: an AsyncSession owned by the caller. When given, the saga
            rows are added to it and committed **together with whatever the
            caller already added to that session** (e.g. the Order row), so the
            domain write and the saga start are atomic. The session is committed
            by this call — do not commit it yourself afterward, and do not call
            this inside an ``async with session.begin():`` block (a
            nats-outbox limitation). The session is not closed. When omitted, a
            fresh session is opened from the session factory.

        Returns
        -------
        uuid.UUID
            The saga_id of the newly created saga instance.
        """
        saga_type = getattr(saga_cls, "saga_type", None)
        if saga_type is None or self._registry.get(saga_type) is not saga_cls:
            raise KeyError(
                f"Saga {saga_cls.__name__!r} (saga_type={saga_type!r}) is not "
                "registered. Call orchestrator.register() first: the listener and "
                "timeout checker cannot drive an unregistered saga."
            )
        _saga_id = saga_id if saga_id is not None else uuid.uuid4()

        if session is not None:
            await self._start_in_session(session, saga_cls, payload, _saga_id)
        else:
            async with self._session_factory() as own_session:
                await self._start_in_session(own_session, saga_cls, payload, _saga_id)

        if self._metrics is not None:
            self._metrics.started_total.labels(saga_type=saga_type).inc()

        logger.info(
            "Saga started: saga_id=%s type=%r first_step=%r timeout=%ds",
            _saga_id,
            saga_type,
            saga_cls.step_at(0).name,
            saga_cls.step_at(0).timeout_seconds,
        )
        return _saga_id

    async def _start_in_session(
        self,
        session: AsyncSession,
        saga_cls: type[Saga],
        payload: dict[str, Any],
        saga_id: uuid.UUID,
    ) -> None:
        """Insert the saga row and dispatch step 0 inside one outbox transaction."""
        async with outbox_transaction(session) as tx:
            state = SagaState(
                id=saga_id,
                saga_type=saga_cls.saga_type,
                current_step=0,
                status="running",
                payload=payload,
                context={},
            )
            tx.add(state)
            self._dispatch(tx, state, saga_cls, 0, FORWARD, {})

    # ── On Step Success ───────────────────────────────────────────────────────

    async def on_step_success(
        self,
        saga_id: uuid.UUID,
        step_index: int,
        result: dict[str, Any],
    ) -> None:
        """
        Handle a successful step response from a microservice.

        If there is a next step, advance current_step and dispatch its command.
        If this was the last step, mark the saga as completed.

        Concurrency safety: the saga row is locked via SELECT FOR UPDATE at the
        start of the transaction. Duplicate calls for the same (saga_id,
        step_index) — e.g. from JetStream redelivery — are detected by
        comparing (status, current_step) after acquiring the lock. The second
        call is a no-op (empty commit).

        Parameters
        ----------
        saga_id:
            ID of the saga instance.
        step_index:
            Zero-based index of the step that just succeeded.
        result:
            The response payload from the microservice. Merged into
            saga_state.context for use by subsequent steps.
        """
        transition: _Transition | None = None

        async with self._session_factory() as session, outbox_transaction(session) as tx:
            state = await self._lock_if_expected(
                session, saga_id, step_index, "running", "on_step_success"
            )
            if state is None:
                return

            saga_cls = self._get_saga_cls(state.saga_type)
            step = saga_cls.step_at(step_index)
            duration = await self._finish_log(
                session, saga_id, step_index, FORWARD, "success", None
            )

            new_context = {**state.context, **result}
            state.context = new_context

            if step_index == saga_cls.num_steps() - 1:
                state.status = "completed"
                state.step_deadline = None
                transition = _Transition(
                    state.saga_type, step.name, FORWARD, duration, "completed"
                )
                logger.info(
                    "Saga completed: saga_id=%s type=%r steps=%d",
                    saga_id,
                    state.saga_type,
                    saga_cls.num_steps(),
                )
            else:
                next_index = step_index + 1
                next_step = saga_cls.step_at(next_index)
                self._dispatch(tx, state, saga_cls, next_index, FORWARD, new_context)
                transition = _Transition(state.saga_type, step.name, FORWARD, duration)
                logger.info(
                    "Saga advanced: saga_id=%s step %d→%d (%r→%r) timeout=%ds",
                    saga_id,
                    step_index,
                    next_index,
                    step.name,
                    next_step.name,
                    next_step.timeout_seconds,
                )

        self._emit(transition)

    # ── On Step Failure ───────────────────────────────────────────────────────

    async def on_step_failure(
        self,
        saga_id: uuid.UUID,
        step_index: int,
        error: str,
        *,
        timed_out: bool = False,
    ) -> None:
        """
        Handle a failed (or timed-out) step response.

        Transitions the saga to 'compensating' and dispatches the compensation
        command for the last successfully completed step (step_index - 1).
        If no prior steps succeeded (step_index == 0), transitions directly to
        'failed' without dispatching any compensation.

        The error parameter is truncated and stored in saga_state.last_error
        and in the saga_step_log row for the failed step, whose outcome is
        'timeout' when timed_out is True and 'failure' otherwise.

        Concurrency safety: same SELECT FOR UPDATE guard as on_step_success.
        """
        truncated_error = _truncate_error(error)
        transition: _Transition | None = None

        async with self._session_factory() as session, outbox_transaction(session) as tx:
            state = await self._lock_if_expected(
                session, saga_id, step_index, "running", "on_step_failure"
            )
            if state is None:
                return

            saga_cls = self._get_saga_cls(state.saga_type)
            step = saga_cls.step_at(step_index)
            duration = await self._finish_log(
                session,
                saga_id,
                step_index,
                FORWARD,
                "timeout" if timed_out else "failure",
                truncated_error,
            )
            state.last_error = truncated_error

            logger.warning(
                "Saga step %s: saga_id=%s step=%d (%r) error=%r",
                "timed out" if timed_out else "failed",
                saga_id,
                step_index,
                step.name,
                truncated_error[:200],
            )

            # Steps 0 .. step_index-1 have succeeded and need compensation,
            # in reverse order. step_index itself failed — its action was never
            # completed, so there is nothing to compensate for it.
            first_compensation_index = step_index - 1

            if first_compensation_index < 0:
                state.status = "failed"
                state.step_deadline = None
                transition = _Transition(
                    state.saga_type, step.name, FORWARD, duration, "failed"
                )
                logger.info(
                    "Saga failed with no compensation needed: saga_id=%s",
                    saga_id,
                )
            else:
                state.status = "compensating"
                self._dispatch(
                    tx, state, saga_cls, first_compensation_index, COMPENSATE, state.context
                )
                transition = _Transition(state.saga_type, step.name, FORWARD, duration)

        self._emit(transition)

    # ── Compensation ──────────────────────────────────────────────────────────

    async def on_compensation_success(
        self,
        saga_id: uuid.UUID,
        step_index: int,
    ) -> None:
        """
        Handle a successful compensation response.

        If more steps need compensating (step_index > 0), dispatch the next
        compensation (step_index - 1). Otherwise, mark the saga as 'failed'
        (all compensations complete).

        Concurrency safety: SELECT FOR UPDATE guard on saga_state.
        Expected state: status='compensating', current_step=step_index.
        """
        transition: _Transition | None = None

        async with self._session_factory() as session, outbox_transaction(session) as tx:
            state = await self._lock_if_expected(
                session, saga_id, step_index, "compensating", "on_compensation_success"
            )
            if state is None:
                return

            saga_cls = self._get_saga_cls(state.saga_type)
            step = saga_cls.step_at(step_index)
            duration = await self._finish_log(
                session, saga_id, step_index, COMPENSATE, "success", None
            )

            next_comp_index = step_index - 1
            if next_comp_index < 0:
                state.status = "failed"
                state.step_deadline = None
                transition = _Transition(
                    state.saga_type, step.name, COMPENSATE, duration, "failed"
                )
                logger.info(
                    "Saga fully compensated → failed: saga_id=%s type=%r",
                    saga_id,
                    state.saga_type,
                )
            else:
                self._dispatch(
                    tx, state, saga_cls, next_comp_index, COMPENSATE, state.context
                )
                transition = _Transition(state.saga_type, step.name, COMPENSATE, duration)

        self._emit(transition)

    async def on_compensation_failure(
        self,
        saga_id: uuid.UUID,
        step_index: int,
        error: str,
        *,
        timed_out: bool = False,
    ) -> None:
        """
        Handle a failed (or timed-out) compensation response.

        V1 policy: mark the saga as 'compensation_failed', log at ERROR level,
        and stop. No automatic retry. This is a documented trade-off:
        compensation retry requires careful deduplication and idempotency that
        is deferred to V2. The saga_compensation_failed_total counter is
        incremented (when metrics are configured) for alerting.

        Human intervention is required to resolve compensation_failed sagas.
        """
        truncated_error = _truncate_error(error)

        async with self._session_factory() as session, outbox_transaction(session):
            state = await self._lock_if_expected(
                session, saga_id, step_index, "compensating", "on_compensation_failure"
            )
            if state is None:
                return

            saga_cls = self._get_saga_cls(state.saga_type)
            step = saga_cls.step_at(step_index)
            duration = await self._finish_log(
                session,
                saga_id,
                step_index,
                COMPENSATE,
                "timeout" if timed_out else "failure",
                truncated_error,
            )

            state.status = "compensation_failed"
            state.last_error = truncated_error
            state.step_deadline = None
            saga_type = state.saga_type

        # Alert only AFTER commit so the state is durable before anyone is paged.
        self._emit(
            _Transition(saga_type, step.name, COMPENSATE, duration, "compensation_failed")
        )
        logger.error(
            "COMPENSATION FAILED — human intervention required: "
            "saga_id=%s type=%r step=%d (%r) error=%r. "
            "Saga is in status=compensation_failed. "
            "V1 policy: no automatic retry.",
            saga_id,
            saga_type,
            step_index,
            step.name,
            truncated_error[:200],
        )

    # ── Operator actions ──────────────────────────────────────────────────────

    async def retry_compensation(self, saga_id: uuid.UUID) -> int:
        """
        Re-dispatch the failed compensation of a saga in 'compensation_failed'.

        Use after fixing the cause of the failure (e.g. the downstream service
        is back up). The saga returns to 'compensating' and the compensation of
        its current step is sent again as a new attempt, with its own event id
        (so JetStream does not deduplicate it) and its own step log row (so the
        earlier failure stays in the audit trail). The remaining compensations
        then continue as usual.

        Returns the attempt number dispatched (1 for the first retry).

        Raises
        ------
        LookupError
            If the saga does not exist.
        ValueError
            If the saga is not in 'compensation_failed'.

        Note: the response subject carries no attempt number, so a very late
        response to an earlier attempt is applied to the current one.
        """
        async with self._session_factory() as session, outbox_transaction(session) as tx:
            state = await session.scalar(
                select(SagaState).where(SagaState.id == saga_id).with_for_update()
            )
            if state is None:
                raise LookupError(f"Saga {saga_id} not found.")
            if state.status != "compensation_failed":
                raise ValueError(
                    f"Saga {saga_id} is {state.status!r}; only 'compensation_failed' "
                    "sagas can be retried."
                )

            saga_cls = self._get_saga_cls(state.saga_type)
            previous = await session.scalar(
                select(func.max(SagaStepLog.attempt)).where(
                    SagaStepLog.saga_id == saga_id,
                    SagaStepLog.step_index == state.current_step,
                    SagaStepLog.direction == COMPENSATE,
                )
            )
            attempt = (previous or 0) + 1

            state.status = "compensating"
            self._dispatch(
                tx, state, saga_cls, state.current_step, COMPENSATE, state.context,
                attempt=attempt,
            )
            step_index = state.current_step

        logger.warning(
            "Compensation retried by operator: saga_id=%s step=%d attempt=%d",
            saga_id,
            step_index,
            attempt,
        )
        return attempt

    # ── Internals ─────────────────────────────────────────────────────────────

    async def _lock_if_expected(
        self,
        session: AsyncSession,
        saga_id: uuid.UUID,
        step_index: int,
        expected_status: str,
        handler: str,
    ) -> SagaState | None:
        """
        Lock the saga row (SELECT FOR UPDATE) and return it only if it is in the
        state the response expects. Returns None — after logging — when the saga
        does not exist or the response is a duplicate/stale one.
        """
        row = await session.execute(
            select(SagaState).where(SagaState.id == saga_id).with_for_update()
        )
        state = row.scalar_one_or_none()
        if state is None:
            logger.error("%s: saga_id=%s not found.", handler, saga_id)
            return None

        if state.current_step != step_index or state.status != expected_status:
            logger.warning(
                "%s: saga_id=%s step_index=%d — guard failed "
                "(current_step=%d status=%r, expected status=%r). "
                "Duplicate delivery or stale response — skipping.",
                handler,
                saga_id,
                step_index,
                state.current_step,
                state.status,
                expected_status,
            )
            return None
        return state

    async def _finish_log(
        self,
        session: AsyncSession,
        saga_id: uuid.UUID,
        step_index: int,
        direction: str,
        outcome: str,
        error: str | None,
    ) -> float | None:
        """
        Record the final outcome on the step's pending log row (the current
        attempt), in a single UPDATE ... RETURNING round trip.

        Both timestamps come from the database clock, so the duration is not
        skewed when dispatch and response run on different machines.

        Returns the step duration in seconds, or None if no pending row exists.
        """
        duration = await session.scalar(
            update(SagaStepLog)
            .where(
                SagaStepLog.saga_id == saga_id,
                SagaStepLog.step_index == step_index,
                SagaStepLog.direction == direction,
                SagaStepLog.outcome == "pending",
            )
            .values(outcome=outcome, error=error, finished_at=func.now())
            .returning(
                type_coerce(SagaStepLog.finished_at - SagaStepLog.started_at, Interval())
            )
            .execution_options(synchronize_session=False)
        )
        if duration is None:
            logger.warning(
                "No pending saga_step_log row for saga_id=%s step=%d direction=%s.",
                saga_id,
                step_index,
                direction,
            )
            return None
        return duration.total_seconds()

    def _dispatch(
        self,
        tx: OutboxTransaction,
        state: SagaState,
        saga_cls: type[Saga],
        index: int,
        direction: str,
        context: dict[str, Any],
        *,
        attempt: int = 0,
    ) -> None:
        """
        Point the saga at step `index`, log the attempt as pending, and stage
        its command (action or compensation) in the current outbox transaction.

        The deadline and started_at are computed by the database (now()), so
        every worker compares deadlines against the same clock regardless of
        the machine it runs on. Does not open a transaction.
        """
        step = saga_cls.step_at(index)
        event_id = _deterministic_event_id(state.id, index, direction, attempt)
        subject = step.action_subject if direction == FORWARD else step.compensation_subject

        state.current_step = index
        state.step_deadline = func.now() + timedelta(seconds=step.timeout_seconds)

        tx.add(
            SagaStepLog(
                saga_id=state.id,
                step_index=index,
                step_name=step.name,
                direction=direction,
                attempt=attempt,
                outcome="pending",
                error=None,
                event_id=event_id,
                finished_at=None,
            )
        )
        tx.publish_event(
            subject=subject,
            payload={
                "saga_id": str(state.id),
                "step_index": index,
                "step_name": step.name,
                "attempt": attempt,
                "saga_payload": state.payload,
                "saga_context": context,
            },
            aggregate_id=str(state.id),
            aggregate_type="Saga",
            event_id=event_id,
        )

        if direction == COMPENSATE:
            logger.info(
                "Compensation dispatched: saga_id=%s step=%d (%r) attempt=%d timeout=%ds",
                state.id,
                index,
                step.name,
                attempt,
                step.timeout_seconds,
            )

    def _emit(self, transition: _Transition | None) -> None:
        """Report a committed transition to Prometheus, if metrics are configured."""
        if self._metrics is None or transition is None:
            return
        try:
            if transition.duration_seconds is not None:
                self._metrics.step_duration_seconds.labels(
                    saga_type=transition.saga_type,
                    step_name=transition.step_name,
                    direction=transition.direction,
                ).observe(transition.duration_seconds)

            counter = {
                "completed": self._metrics.completed_total,
                "failed": self._metrics.failed_total,
                "compensation_failed": self._metrics.compensation_failed_total,
            }.get(transition.terminal_status or "")
            if counter is not None:
                counter.labels(saga_type=transition.saga_type).inc()
        except Exception:
            # Metrics must never break saga processing — the state is already committed.
            logger.exception("Failed to record saga metrics for %r", transition)
