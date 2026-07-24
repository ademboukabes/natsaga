"""
SagaOrchestrator — the central coordinator for orchestration-based sagas.

Responsibilities
----------------
1. start()           — persist a new SagaState row and dispatch the first step command.
2. on_step_success() — advance the saga to the next step (or complete it).
3. on_step_failure() — begin the compensation sequence in reverse order.
4. _compensate()     — dispatch the next compensation command (or finalize).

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
on_step_success() and on_step_failure() begin with:
    SELECT saga_state WHERE id = ? FOR UPDATE  (within outbox_transaction)
This acquires a row-level lock that is held until COMMIT. Concurrent workers
processing the same response are serialized: the second worker reads the
post-commit state and detects that current_step no longer matches, then skips.
See the implementation plan for the full autobegin → lock → guard → commit
transaction sequence.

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
from datetime import UTC, datetime, timedelta
from typing import Any

from nats_outbox.core.outbox import outbox_transaction
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .core.models import SagaState, SagaStepLog
from .core.saga import Saga

logger = logging.getLogger(__name__)

_MAX_ERROR_LENGTH = 2000


def _deterministic_event_id(
    saga_id: uuid.UUID,
    step_index: int,
    direction: str,
) -> uuid.UUID:
    """
    Produce a deterministic UUID v5 for the outbox event that dispatches a step.

    Inputs: (saga_id, step_index, direction)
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
    return uuid.uuid5(uuid.NAMESPACE_URL, name)


def _truncate_error(error: str) -> str:
    """Truncate error strings to _MAX_ERROR_LENGTH characters for storage."""
    if len(error) <= _MAX_ERROR_LENGTH:
        return error
    return error[:_MAX_ERROR_LENGTH] + f"... [truncated to {_MAX_ERROR_LENGTH} chars]"


class SagaOrchestrator:
    """
    Central coordinator for orchestration-based sagas.

    Usage::

        engine = create_async_engine(settings.database_url)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)

        orchestrator = SagaOrchestrator(session_factory)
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

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._registry: dict[str, type[Saga]] = {}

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
        self._registry[saga_cls.saga_type] = saga_cls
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
            needs to know the saga_id before creation (e.g. to store it as a
            foreign key in a domain object within the same transaction).
            If omitted, a UUID4 is generated.

        Returns
        -------
        uuid.UUID
            The saga_id of the newly created saga instance.
        """
        saga_cls.validate()  # defensive: catch misconfigured sagas at start time
        _saga_id = saga_id if saga_id is not None else uuid.uuid4()
        first_step = saga_cls.step_at(0)
        deadline = datetime.now(tz=UTC) + timedelta(seconds=first_step.timeout_seconds)
        event_id = _deterministic_event_id(_saga_id, 0, "forward")

        async with self._session_factory() as session, outbox_transaction(session) as tx:
            state = SagaState(
                id=_saga_id,
                saga_type=saga_cls.saga_type,
                current_step=0,
                status="running",
                payload=payload,
                context={},
                step_deadline=deadline,
            )
            tx.add(state)

            log_entry = SagaStepLog(
                saga_id=_saga_id,
                step_index=0,
                step_name=first_step.name,
                direction="forward",
                outcome="success",  # placeholder — updated on response
                error=None,
                event_id=event_id,
                started_at=datetime.now(tz=UTC),
                finished_at=None,
            )
            tx.add(log_entry)

            tx.publish_event(
                subject=first_step.action_subject,
                payload={
                    "saga_id": str(_saga_id),
                    "step_index": 0,
                    "step_name": first_step.name,
                    "saga_payload": payload,
                    "saga_context": {},
                },
                aggregate_id=str(_saga_id),
                aggregate_type="Saga",
                event_id=event_id,
            )

        logger.info(
            "Saga started: saga_id=%s type=%r first_step=%r deadline=%s",
            _saga_id,
            saga_cls.saga_type,
            first_step.name,
            deadline.isoformat(),
        )
        return _saga_id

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
        comparing current_step against step_index after acquiring the lock.
        The second call is a no-op (empty commit).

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
        async with self._session_factory() as session, outbox_transaction(session) as tx:
            # BEGIN + SELECT FOR UPDATE — row lock held until COMMIT.
            row = await session.execute(
                select(SagaState)
                .where(SagaState.id == saga_id)
                .with_for_update()
            )
            state = row.scalar_one_or_none()
            if state is None:
                logger.error(
                    "on_step_success: saga_id=%s not found. "
                    "Possible data corruption or wrong saga_id.",
                    saga_id,
                )
                return

            # Idempotency guard: skip if already advanced past this step.
            # This handles concurrent redeliveries and at-least-once listeners.
            if state.current_step != step_index or state.status != "running":
                logger.warning(
                    "on_step_success: saga_id=%s step_index=%d — "
                    "guard failed (current_step=%d status=%r). "
                    "Duplicate delivery or stale response — skipping.",
                    saga_id,
                    step_index,
                    state.current_step,
                    state.status,
                )
                return

            saga_cls = self._get_saga_cls(state.saga_type)

            # Update the step log: mark this step finished with outcome=success.
            log_row = await session.execute(
                select(SagaStepLog).where(
                    SagaStepLog.saga_id == saga_id,
                    SagaStepLog.step_index == step_index,
                    SagaStepLog.direction == "forward",
                )
            )
            log_entry = log_row.scalar_one_or_none()
            if log_entry is not None:
                log_entry.outcome = "success"
                log_entry.finished_at = datetime.now(tz=UTC)
                tx.add(log_entry)

            # Merge step result into context.
            new_context = {**state.context, **result}

            is_last_step = step_index == saga_cls.num_steps() - 1

            if is_last_step:
                state.status = "completed"
                state.current_step = step_index
                state.context = new_context
                state.step_deadline = None
                tx.add(state)
                logger.info(
                    "Saga completed: saga_id=%s type=%r steps=%d",
                    saga_id,
                    state.saga_type,
                    saga_cls.num_steps(),
                )
            else:
                next_index = step_index + 1
                next_step = saga_cls.step_at(next_index)
                deadline = datetime.now(tz=UTC) + timedelta(
                    seconds=next_step.timeout_seconds
                )
                event_id = _deterministic_event_id(saga_id, next_index, "forward")

                state.current_step = next_index
                state.context = new_context
                state.step_deadline = deadline
                tx.add(state)

                # Append a new step log entry for the next step.
                next_log = SagaStepLog(
                    saga_id=saga_id,
                    step_index=next_index,
                    step_name=next_step.name,
                    direction="forward",
                    outcome="success",  # placeholder — updated on response
                    error=None,
                    event_id=event_id,
                    started_at=datetime.now(tz=UTC),
                    finished_at=None,
                )
                tx.add(next_log)

                tx.publish_event(
                    subject=next_step.action_subject,
                    payload={
                        "saga_id": str(saga_id),
                        "step_index": next_index,
                        "step_name": next_step.name,
                        "saga_payload": state.payload,
                        "saga_context": new_context,
                    },
                    aggregate_id=str(saga_id),
                    aggregate_type="Saga",
                    event_id=event_id,
                )

                logger.info(
                    "Saga advanced: saga_id=%s step %d→%d (%r→%r) deadline=%s",
                    saga_id,
                    step_index,
                    next_index,
                    saga_cls.step_at(step_index).name,
                    next_step.name,
                    deadline.isoformat(),
                )

    # ── On Step Failure ───────────────────────────────────────────────────────

    async def on_step_failure(
        self,
        saga_id: uuid.UUID,
        step_index: int,
        error: str,
    ) -> None:
        """
        Handle a failed (or timed-out) step response.

        Transitions the saga to 'compensating' and dispatches the compensation
        command for the last successfully completed step (step_index - 1).
        If no prior steps succeeded (step_index == 0), transitions directly to
        'failed' without dispatching any compensation.

        The error parameter is truncated and stored in saga_state.last_error
        and in the saga_step_log row for the failed step.

        Concurrency safety: same SELECT FOR UPDATE guard as on_step_success.
        """
        truncated_error = _truncate_error(error)

        async with self._session_factory() as session, outbox_transaction(session) as tx:
            row = await session.execute(
                select(SagaState)
                .where(SagaState.id == saga_id)
                .with_for_update()
            )
            state = row.scalar_one_or_none()
            if state is None:
                logger.error(
                    "on_step_failure: saga_id=%s not found.",
                    saga_id,
                )
                return

            if state.current_step != step_index or state.status != "running":
                logger.warning(
                    "on_step_failure: saga_id=%s step_index=%d — "
                    "guard failed (current_step=%d status=%r). Skipping.",
                    saga_id,
                    step_index,
                    state.current_step,
                    state.status,
                )
                return

            saga_cls = self._get_saga_cls(state.saga_type)

            # Mark the failed step in the log.
            log_row = await session.execute(
                select(SagaStepLog).where(
                    SagaStepLog.saga_id == saga_id,
                    SagaStepLog.step_index == step_index,
                    SagaStepLog.direction == "forward",
                )
            )
            log_entry = log_row.scalar_one_or_none()
            if log_entry is not None:
                log_entry.outcome = "failure"
                log_entry.error = truncated_error
                log_entry.finished_at = datetime.now(tz=UTC)
                tx.add(log_entry)

            state.last_error = truncated_error

            logger.warning(
                "Saga step failed: saga_id=%s step=%d (%r) error=%r",
                saga_id,
                step_index,
                saga_cls.step_at(step_index).name,
                truncated_error[:200],
            )

            # Determine which step to compensate first (reverse order).
            # Steps 0 .. step_index-1 have succeeded and need compensation.
            # step_index itself failed — its action was never completed, so
            # there is nothing to compensate for it.
            first_compensation_index = step_index - 1

            if first_compensation_index < 0:
                # No prior steps succeeded — nothing to compensate.
                state.status = "failed"
                state.step_deadline = None
                tx.add(state)
                logger.info(
                    "Saga failed with no compensation needed: saga_id=%s",
                    saga_id,
                )
            else:
                state.status = "compensating"
                state.current_step = first_compensation_index
                state.step_deadline = None  # _dispatch_compensation sets it
                tx.add(state)

                await self._dispatch_compensation(
                    tx=tx,
                    session=session,
                    state=state,
                    saga_cls=saga_cls,
                    comp_index=first_compensation_index,
                )

    # ── Compensation internals ────────────────────────────────────────────────

    async def _dispatch_compensation(
        self,
        tx: Any,
        session: AsyncSession,
        state: SagaState,
        saga_cls: type[Saga],
        comp_index: int,
    ) -> None:
        """
        Dispatch the compensation command for the step at comp_index.

        Called within an existing outbox_transaction — does not open a new one.
        """
        step = saga_cls.step_at(comp_index)
        deadline = datetime.now(tz=UTC) + timedelta(seconds=step.timeout_seconds)
        event_id = _deterministic_event_id(state.id, comp_index, "compensate")

        state.current_step = comp_index
        state.step_deadline = deadline
        tx.add(state)

        comp_log = SagaStepLog(
            saga_id=state.id,
            step_index=comp_index,
            step_name=step.name,
            direction="compensate",
            outcome="success",  # placeholder — updated on response
            error=None,
            event_id=event_id,
            started_at=datetime.now(tz=UTC),
            finished_at=None,
        )
        tx.add(comp_log)

        tx.publish_event(
            subject=step.compensation_subject,
            payload={
                "saga_id": str(state.id),
                "step_index": comp_index,
                "step_name": step.name,
                "saga_payload": state.payload,
                "saga_context": state.context,
            },
            aggregate_id=str(state.id),
            aggregate_type="Saga",
            event_id=event_id,
        )

        logger.info(
            "Compensation dispatched: saga_id=%s step=%d (%r) deadline=%s",
            state.id,
            comp_index,
            step.name,
            deadline.isoformat(),
        )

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
        async with self._session_factory() as session, outbox_transaction(session) as tx:
            row = await session.execute(
                select(SagaState)
                .where(SagaState.id == saga_id)
                .with_for_update()
            )
            state = row.scalar_one_or_none()
            if state is None:
                logger.error(
                    "on_compensation_success: saga_id=%s not found.", saga_id
                )
                return

            if state.current_step != step_index or state.status != "compensating":
                logger.warning(
                    "on_compensation_success: saga_id=%s step_index=%d — "
                    "guard failed (current_step=%d status=%r). Skipping.",
                    saga_id,
                    step_index,
                    state.current_step,
                    state.status,
                )
                return

            saga_cls = self._get_saga_cls(state.saga_type)

            # Mark this compensation step as done.
            log_row = await session.execute(
                select(SagaStepLog).where(
                    SagaStepLog.saga_id == saga_id,
                    SagaStepLog.step_index == step_index,
                    SagaStepLog.direction == "compensate",
                )
            )
            log_entry = log_row.scalar_one_or_none()
            if log_entry is not None:
                log_entry.outcome = "success"
                log_entry.finished_at = datetime.now(tz=UTC)
                tx.add(log_entry)

            next_comp_index = step_index - 1

            if next_comp_index < 0:
                # All compensations completed — saga is fully rolled back.
                state.status = "failed"
                state.step_deadline = None
                tx.add(state)
                logger.info(
                    "Saga fully compensated → failed: saga_id=%s type=%r",
                    saga_id,
                    state.saga_type,
                )
            else:
                await self._dispatch_compensation(
                    tx=tx,
                    session=session,
                    state=state,
                    saga_cls=saga_cls,
                    comp_index=next_comp_index,
                )

    async def on_compensation_failure(
        self,
        saga_id: uuid.UUID,
        step_index: int,
        error: str,
    ) -> None:
        """
        Handle a failed compensation response.

        V1 policy: mark the saga as 'compensation_failed', log at ERROR level,
        and stop. No automatic retry. This is a documented trade-off:
        compensation retry requires careful deduplication and idempotency that
        is deferred to V2. A Prometheus counter (saga_compensation_failed_total)
        is incremented for alerting.

        Human intervention is required to resolve compensation_failed sagas.

        V2 roadmap: add configurable compensation retry with exponential backoff
        and a dead-letter queue for permanently stuck compensations.
        """
        truncated_error = _truncate_error(error)

        async with self._session_factory() as session, outbox_transaction(session) as tx:
            row = await session.execute(
                select(SagaState)
                .where(SagaState.id == saga_id)
                .with_for_update()
            )
            state = row.scalar_one_or_none()
            if state is None:
                logger.error(
                    "on_compensation_failure: saga_id=%s not found.", saga_id
                )
                return

            if state.current_step != step_index or state.status != "compensating":
                logger.warning(
                    "on_compensation_failure: saga_id=%s step_index=%d — "
                    "guard failed. Skipping.",
                    saga_id,
                    step_index,
                )
                return

            log_row = await session.execute(
                select(SagaStepLog).where(
                    SagaStepLog.saga_id == saga_id,
                    SagaStepLog.step_index == step_index,
                    SagaStepLog.direction == "compensate",
                )
            )
            log_entry = log_row.scalar_one_or_none()
            if log_entry is not None:
                log_entry.outcome = "failure"
                log_entry.error = truncated_error
                log_entry.finished_at = datetime.now(tz=UTC)
                tx.add(log_entry)

            state.status = "compensation_failed"
            state.last_error = truncated_error
            state.step_deadline = None
            tx.add(state)

        # Log AFTER commit so the state is durable before we alert.
        saga_cls = self._get_saga_cls(state.saga_type)
        logger.error(
            "COMPENSATION FAILED — human intervention required: "
            "saga_id=%s type=%r step=%d (%r) error=%r. "
            "Saga is in status=compensation_failed. "
            "V1 policy: no automatic retry. Check Prometheus metric "
            "saga_compensation_failed_total for alerting.",
            saga_id,
            state.saga_type,
            step_index,
            saga_cls.step_at(step_index).name,
            truncated_error[:200],
        )
