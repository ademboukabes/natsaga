"""
Integration test — happy path: all 3 steps succeed.

Scenario
--------
1. Start a saga (3 steps: reserve_payment, reserve_inventory, schedule_shipping)
2. Simulate each microservice responding with success
3. Assert: saga status = 'completed', current_step = 2
4. Assert: 3 forward entries in saga_step_log, all outcome='success'
5. Assert: context accumulates results from all 3 steps
"""

import uuid
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from natsaga.core.models import SagaState, SagaStepLog
from natsaga.orchestrator import SagaOrchestrator

from .conftest import ThreeStepSaga, publish_response, wait_for_saga


@pytest.mark.integration
async def test_happy_path_all_steps_succeed(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    nats_client: object,
    jetstream: object,
    running_relay: None,
    listener_factory: Any,
) -> None:
    """All 3 steps succeed → saga reaches status=completed."""
    listener = listener_factory(orchestrator)
    await listener.subscribe_all()

    saga_id = await orchestrator.start(
        ThreeStepSaga,
        payload={"order_id": str(uuid.uuid4()), "amount": 99.90},
    )

    # Step 0: reserve_payment succeeds
    await publish_response(
        nats_client,
        "payment.reserve",
        saga_id,
        step_index=0,
        outcome="success",
        payload={"result": {"payment_ref": "ch_123"}},
    )
    await wait_for_saga(session_factory, saga_id, status="running", current_step=1)

    # Step 1: reserve_inventory succeeds
    await publish_response(
        nats_client,
        "inventory.reserve",
        saga_id,
        step_index=1,
        outcome="success",
        payload={"result": {"reservation_id": "inv_456"}},
    )
    await wait_for_saga(session_factory, saga_id, status="running", current_step=2)

    # Step 2: schedule_shipping succeeds
    await publish_response(
        nats_client,
        "shipping.schedule",
        saga_id,
        step_index=2,
        outcome="success",
        payload={"result": {"tracking_id": "trk_789"}},
    )
    await wait_for_saga(session_factory, saga_id, status="completed")

    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "completed", f"Expected completed, got {state.status!r}"
        assert state.step_deadline is None, "step_deadline should be cleared on completion"

        # Context must accumulate all step results.
        assert state.context.get("payment_ref") == "ch_123"
        assert state.context.get("reservation_id") == "inv_456"
        assert state.context.get("tracking_id") == "trk_789"

        logs = (
            await session.execute(
                select(SagaStepLog)
                .where(SagaStepLog.saga_id == saga_id)
                .order_by(SagaStepLog.id)
            )
        ).scalars().all()

        assert len(logs) == 3, f"Expected 3 step log entries, got {len(logs)}"
        for log in logs:
            assert log.direction == "forward"
            assert log.outcome == "success"
            assert log.finished_at is not None

