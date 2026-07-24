"""
Integration test — compensation cascade.

Scenario
--------
1. Start a 3-step saga
2. Step 0 (reserve_payment) succeeds
3. Step 1 (reserve_inventory) fails
4. Assert: saga transitions to 'compensating'
5. Assert: compensation for step 0 (payment.release) is dispatched
6. Simulate compensation for step 0 succeeding
7. Assert: saga reaches status='failed'
8. Assert: step_log contains correct entries:
     - step 0 forward: success
     - step 1 forward: failure
     - step 0 compensate: success
9. Assert: NO compensation for step 1 (it never succeeded)
"""

import asyncio
import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from natsaga.core.models import SagaState, SagaStepLog
from natsaga.listener import SagaListener
from natsaga.orchestrator import SagaOrchestrator

from .conftest import ThreeStepSaga, publish_response


@pytest.mark.integration
async def test_failure_at_step_1_triggers_compensation_of_step_0(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    nats_client: object,
    jetstream: object,
    running_relay: None,
) -> None:
    """Step 1 fails → step 0 compensation triggered in reverse order → status=failed."""
    listener = SagaListener(
        js=jetstream,  # type: ignore[arg-type]
        orchestrator=orchestrator,
        stream_name="SAGA_RESPONSES",
    )
    await listener.subscribe_all()

    saga_id = await orchestrator.start(
        ThreeStepSaga,
        payload={"order_id": str(uuid.uuid4()), "amount": 49.99},
    )
    await asyncio.sleep(0.5)

    # Step 0 succeeds.
    await publish_response(
        nats_client,  # type: ignore[arg-type]
        "payment.reserve",
        saga_id,
        step_index=0,
        outcome="success",
        payload={"result": {"payment_ref": "ch_abc"}},
    )
    await asyncio.sleep(0.3)

    # Step 1 fails — inventory out of stock.
    await publish_response(
        nats_client,  # type: ignore[arg-type]
        "inventory.reserve",
        saga_id,
        step_index=1,
        outcome="failure",
        payload={"error": "SKU-999 out of stock"},
    )
    await asyncio.sleep(0.5)

    # At this point saga should be 'compensating', waiting for payment.release response.
    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "compensating", (
            f"Expected compensating after step 1 failure, got {state.status!r}"
        )
        assert state.current_step == 0, (
            f"Should be compensating step 0, got current_step={state.current_step}"
        )
        assert "out of stock" in (state.last_error or "")

    # Compensation for step 0 (payment.release) succeeds.
    await publish_response(
        nats_client,  # type: ignore[arg-type]
        "payment.release",
        saga_id,
        step_index=0,
        outcome="success",
    )
    await asyncio.sleep(0.5)

    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "failed", f"Expected failed, got {state.status!r}"
        assert state.step_deadline is None

        logs = (
            await session.execute(
                select(SagaStepLog)
                .where(SagaStepLog.saga_id == saga_id)
                .order_by(SagaStepLog.id)
            )
        ).scalars().all()

        # Expected: [step0 forward success, step1 forward failure, step0 compensate success]
        assert len(logs) == 3, f"Expected 3 log entries, got {len(logs)}: {logs}"

        step0_fwd = next(
            entry for entry in logs if entry.step_index == 0 and entry.direction == "forward"
        )
        step1_fwd = next(
            entry for entry in logs if entry.step_index == 1 and entry.direction == "forward"
        )
        step0_cmp = next(
            entry for entry in logs if entry.step_index == 0 and entry.direction == "compensate"
        )

        assert step0_fwd.outcome == "success"
        assert step1_fwd.outcome == "failure"
        assert "out of stock" in (step1_fwd.error or "")
        assert step0_cmp.outcome == "success"

        # Step 1 must NOT have a compensation log entry — it never succeeded.
        step1_cmp_count = sum(
            1 for entry in logs if entry.step_index == 1 and entry.direction == "compensate"
        )
        assert step1_cmp_count == 0, (
            "Step 1 compensation should NOT be triggered — it never succeeded."
        )

    await listener.stop()
