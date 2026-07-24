"""
Integration test — duplicate microservice response (concurrent redelivery).

Scenario
--------
This test covers the case where JetStream delivers the same response message
twice to two concurrent listener workers (at-least-once redelivery on
reconnection). Both workers call on_step_success() for the same
(saga_id, step_index=0) concurrently.

Expected behaviour:
- current_step advances exactly once (0 → 1)
- Exactly ONE outbox_events row is created for step 1
- No data corruption in saga_state

The concurrency guarantee is provided by:
    BEGIN (autobegin)
    SELECT saga_state WHERE id = ? FOR UPDATE  ← row lock
    if current_step != expected_step → SKIP
    UPDATE current_step → N+1
    INSERT outbox_events
    COMMIT  ← lock released

Worker B blocks on SELECT FOR UPDATE until Worker A commits, then reads
current_step=1, fails the guard (1 != 0), and skips cleanly.

Test implementation
-------------------
We simulate two concurrent workers by calling on_step_success() twice
concurrently using asyncio.gather(). The database enforces serialization
via SELECT FOR UPDATE — this is tested against a real Postgres instance.
"""

import asyncio
import uuid

import pytest
from nats_outbox.core.models import OutboxEvent
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from natsaga.core.models import SagaState
from natsaga.orchestrator import SagaOrchestrator, _deterministic_event_id

from .conftest import ThreeStepSaga


@pytest.mark.integration
async def test_duplicate_response_is_idempotent_concurrent(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    running_relay: None,
) -> None:
    """
    Two concurrent on_step_success() calls for the same step → exactly one advancement.

    Verifies the SELECT FOR UPDATE guard serializes concurrent workers and that
    the second call is a clean no-op (no exception, no data corruption).
    """
    saga_id = await orchestrator.start(
        ThreeStepSaga,
        payload={"order_id": str(uuid.uuid4()), "amount": 79.99},
    )
    await asyncio.sleep(0.3)

    # Fire two concurrent on_step_success() for step 0.
    # asyncio.gather() runs them concurrently in the same event loop.
    # The actual concurrency at the DB level depends on the event loop scheduler,
    # but the SELECT FOR UPDATE ensures safe serialization regardless.
    result1, result2 = await asyncio.gather(
        orchestrator.on_step_success(
            saga_id,
            step_index=0,
            result={"payment_ref": "ch_dup_1"},
        ),
        orchestrator.on_step_success(
            saga_id,
            step_index=0,
            result={"payment_ref": "ch_dup_2"},
        ),
        return_exceptions=True,
    )

    # Neither call should raise an exception.
    assert not isinstance(result1, Exception), f"First call raised: {result1}"
    assert not isinstance(result2, Exception), f"Second call raised: {result2}"

    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None

        # current_step must have advanced exactly once: 0 → 1.
        assert state.current_step == 1, (
            f"Expected current_step=1 (advanced exactly once), "
            f"got {state.current_step}. "
            "Possible double-advance from duplicate response handling bug."
        )
        assert state.status == "running", (
            f"Expected running, got {state.status!r}"
        )

        # Exactly ONE outbox_events row for step 1's command.
        # If both workers advanced the saga, there would be two rows
        # (second with a different event_id since current_step would be 2,
        # producing a different UUID v5 input).
        expected_event_id_step1 = _deterministic_event_id(saga_id, 1, "forward")
        count_step1 = await session.scalar(
            select(func.count()).where(
                OutboxEvent.event_id == expected_event_id_step1
            )
        )
        assert count_step1 == 1, (
            f"Expected exactly 1 outbox row for step 1 after concurrent responses, "
            f"got {count_step1}. "
            "Possible duplicate command dispatch."
        )

        # No outbox row for step 2 should exist — saga is at step 1, not 2.
        expected_event_id_step2 = _deterministic_event_id(saga_id, 2, "forward")
        count_step2 = await session.scalar(
            select(func.count()).where(
                OutboxEvent.event_id == expected_event_id_step2
            )
        )
        assert count_step2 == 0, (
            f"Step 2 outbox row should not exist yet, got {count_step2}. "
            "Saga was advanced twice — double processing detected!"
        )
