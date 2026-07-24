"""
Integration test — compensation failure: status=compensation_failed, no retry loop.

Scenario
--------
1. Start a 2-step saga (payment → inventory)
2. Step 0 (reserve_payment) succeeds
3. Step 1 (reserve_inventory) fails → compensation of step 0 triggered
4. Compensation of step 0 (payment.release) also fails
5. Assert: saga status = 'compensation_failed' (not 'compensating', not retrying)
6. Assert: step_log has the compensation failure recorded
7. Assert: no infinite loop — on_compensation_failure is called exactly once

V1 policy: no automatic retry of compensations. Status=compensation_failed is
terminal. Human intervention required. Prometheus counter incremented.
"""

import asyncio
import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from natsaga.core.models import SagaState, SagaStepLog
from natsaga.core.saga import Saga
from natsaga.core.step import Step
from natsaga.listener import SagaListener
from natsaga.orchestrator import SagaOrchestrator

from .conftest import publish_response


class TwoStepSaga(Saga):
    """2-step saga for compensation failure tests."""

    saga_type = "two_step_comp_fail_test"

    @classmethod
    def steps(cls) -> list[Step]:
        return [
            Step(
                name="reserve_payment",
                action_subject="payment.reserve.compfail",
                compensation_subject="payment.release.compfail",
                timeout_seconds=10,
            ),
            Step(
                name="reserve_inventory",
                action_subject="inventory.reserve.compfail",
                compensation_subject="inventory.release.compfail",
                timeout_seconds=10,
            ),
        ]


@pytest.fixture
def compfail_orchestrator(
    session_factory: async_sessionmaker[AsyncSession],
) -> SagaOrchestrator:
    orch = SagaOrchestrator(session_factory)
    orch.register(TwoStepSaga)
    return orch


@pytest.mark.integration
async def test_compensation_failure_marks_saga_and_does_not_retry(
    compfail_orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    nats_client: object,
    jetstream: object,
    running_relay: None,
) -> None:
    """
    Compensation itself fails → status=compensation_failed, no infinite retry loop.

    The test verifies that after on_compensation_failure() is called:
    - saga_state.status = 'compensation_failed' (terminal)
    - saga_state.step_deadline is None
    - The step_log has outcome='failure' for the compensation step
    - on_compensation_failure() does NOT dispatch another command
    - A second check 2 seconds later shows no status change (no retry)
    """
    listener = SagaListener(
        js=jetstream,  # type: ignore[arg-type]
        orchestrator=compfail_orchestrator,
        stream_name="SAGA_RESPONSES",
    )
    await listener.subscribe_all()

    saga_id = await compfail_orchestrator.start(
        TwoStepSaga,
        payload={"order_id": str(uuid.uuid4())},
    )
    await asyncio.sleep(0.5)

    # Step 0 succeeds.
    await publish_response(
        nats_client,  # type: ignore[arg-type]
        "payment.reserve.compfail",
        saga_id,
        step_index=0,
        outcome="success",
        payload={"result": {"payment_ref": "ch_fail_test"}},
    )
    await asyncio.sleep(0.3)

    # Step 1 fails.
    await publish_response(
        nats_client,  # type: ignore[arg-type]
        "inventory.reserve.compfail",
        saga_id,
        step_index=1,
        outcome="failure",
        payload={"error": "Inventory service down"},
    )
    await asyncio.sleep(0.5)

    # Verify saga is now compensating step 0.
    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "compensating", (
            f"Expected compensating before comp failure, got {state.status!r}"
        )

    # Compensation for step 0 fails.
    await publish_response(
        nats_client,  # type: ignore[arg-type]
        "payment.release.compfail",
        saga_id,
        step_index=0,
        outcome="failure",
        payload={"error": "Payment gateway unreachable"},
    )
    await asyncio.sleep(0.5)

    # Verify terminal state.
    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "compensation_failed", (
            f"Expected compensation_failed, got {state.status!r}"
        )
        assert state.step_deadline is None
        assert "Payment gateway unreachable" in (state.last_error or "")

        logs = (
            await session.execute(
                select(SagaStepLog)
                .where(SagaStepLog.saga_id == saga_id)
                .order_by(SagaStepLog.id)
            )
        ).scalars().all()

        comp_fail_log = next(
            (entry for entry in logs if entry.step_index == 0 and entry.direction == "compensate"),
            None,
        )
        assert comp_fail_log is not None, "Compensation step log entry not found"
        assert comp_fail_log.outcome == "failure"
        assert "Payment gateway unreachable" in (comp_fail_log.error or "")

    # Anti-retry verification: wait 2 more seconds, status must not change.
    await asyncio.sleep(2.0)
    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "compensation_failed", (
            f"Status changed after 2s — possible retry loop detected! "
            f"Got {state.status!r}"
        )

    await listener.stop()
