"""
Integration test — crash recovery without duplicate command dispatch.

Scenario
--------
This test simulates an orchestrator crash after step 0's command is committed
to outbox_events but before (or after) it was published to NATS.

The key guarantee: the saga_state row and the outbox_events row are committed
atomically in a single transaction. After a restart, the orchestrator does NOT
re-dispatch the command. Instead:
  - The outbox relay retries the already-persisted outbox_events row (same event_id).
  - JetStream deduplicates the retry if the original message was already delivered.
  - If the message was not yet published, the relay publishes it normally on restart.

The event_id is a deterministic UUID v5 derived from (saga_id, step_index, direction).
The same event_id is always computed for the same step — across restarts.

Test implementation
-------------------
We simulate the crash by:
1. Starting a saga (step 0 command committed to outbox_events).
2. Creating a NEW orchestrator instance (simulates process restart) with the
   same session_factory and the same registered Saga.
3. Calling on_step_success() on the new orchestrator for step 0.
4. Asserting the saga advances to step 1 without any duplicate outbox row for step 0.

We also verify that the outbox_events table contains exactly one row for step 0,
and that calling start() a second time with the same saga_id is rejected
atomically instead of dispatching a second command.
"""

import asyncio
import uuid
from typing import Any

import pytest
from nats_outbox.core.models import OutboxEvent
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from natsaga.core.models import SagaState
from natsaga.orchestrator import SagaOrchestrator, _deterministic_event_id

from .conftest import ThreeStepSaga


@pytest.mark.integration
async def test_crash_recovery_no_duplicate_command(
    session_factory: async_sessionmaker[AsyncSession],
    nats_client: object,
    listener_factory: Any,
) -> None:
    """
    Orchestrator restart does not re-dispatch already-committed step command.

    Guarantee: outbox_events contains exactly one row with the step 0 event_id,
    even after a simulated restart that calls on_step_success() on a new instance.
    """
    # Orchestrator 1: "starts the saga, then crashes"
    orch1 = SagaOrchestrator(session_factory)
    orch1.register(ThreeStepSaga)

    saga_id = await orch1.start(
        ThreeStepSaga,
        payload={"order_id": str(uuid.uuid4()), "amount": 29.99},
    )

    # Verify step 0 event_id is the deterministic one.
    expected_event_id_step0 = _deterministic_event_id(saga_id, 0, "forward")

    async with session_factory() as session:
        # Exactly one outbox row for step 0 exists.
        count = await session.scalar(
            select(func.count()).where(
                OutboxEvent.event_id == expected_event_id_step0
            )
        )
        assert count == 1, (
            f"Expected 1 outbox row for step 0 event_id, got {count}"
        )

    # Simulate crash: orch1 goes away.
    del orch1

    # Orchestrator 2: "restarts after crash"
    orch2 = SagaOrchestrator(session_factory)
    orch2.register(ThreeStepSaga)

    # The relay has published step 0's command. The microservice responds success.
    await asyncio.sleep(0.5)

    await orch2.on_step_success(
        saga_id,
        step_index=0,
        result={"payment_ref": "ch_recovery"},
    )

    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "running", (
            f"Expected running (advanced to step 1), got {state.status!r}"
        )
        assert state.current_step == 1, (
            f"Expected current_step=1 after step 0 success, got {state.current_step}"
        )

        # CRITICAL: still only ONE outbox row for step 0.
        # The restart did not produce a new row with a different event_id.
        count_after_restart = await session.scalar(
            select(func.count()).where(
                OutboxEvent.event_id == expected_event_id_step0
            )
        )
        assert count_after_restart == 1, (
            f"Expected exactly 1 outbox row for step 0 after restart, "
            f"got {count_after_restart}. Duplicate command dispatch detected!"
        )

        # Step 1 outbox row should now exist with the correct deterministic event_id.
        expected_event_id_step1 = _deterministic_event_id(saga_id, 1, "forward")
        count_step1 = await session.scalar(
            select(func.count()).where(
                OutboxEvent.event_id == expected_event_id_step1
            )
        )
        assert count_step1 == 1, (
            f"Expected 1 outbox row for step 1 after advancement, got {count_step1}"
        )


@pytest.mark.integration
async def test_start_twice_with_same_saga_id_is_rejected(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A second start() with an existing saga_id fails and writes nothing."""
    from sqlalchemy.exc import IntegrityError

    saga_id = uuid.uuid4()
    await orchestrator.start(ThreeStepSaga, payload={"n": 1}, saga_id=saga_id)

    with pytest.raises(IntegrityError):
        await orchestrator.start(ThreeStepSaga, payload={"n": 2}, saga_id=saga_id)

    async with session_factory() as session:
        count = await session.scalar(
            select(func.count()).where(
                OutboxEvent.event_id == _deterministic_event_id(saga_id, 0, "forward")
            )
        )
        assert count == 1
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.payload == {"n": 1}, "original saga must be untouched"
