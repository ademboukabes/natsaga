"""
Integration test — step timeout triggers automatic compensation.

Scenario
--------
1. Start a saga where step 0 has a very short timeout (2 seconds)
2. Do NOT publish any response for step 0
3. Start the TimeoutChecker with a 1-second poll interval
4. Wait longer than the step timeout
5. Assert: TimeoutChecker detected the expired deadline and called on_step_failure()
6. Assert: saga status = 'compensating' (step 0 failed with no prior steps
   to compensate, but step 0 is the first step so status transitions to 'failed')
7. Assert: step_log entry for step 0 has outcome='timeout'

Implementation note on the saga used here
------------------------------------------
To keep the test deterministic and fast, we define a ShortTimeoutSaga with
timeout_seconds=2, distinct from ThreeStepSaga. This avoids interfering with
other tests that share ThreeStepSaga's registered consumers.
"""

import uuid
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from natsaga.core.models import SagaState, SagaStepLog
from natsaga.core.saga import Saga
from natsaga.core.step import Step
from natsaga.orchestrator import SagaOrchestrator
from natsaga.timeout_checker import TimeoutChecker

from .conftest import wait_for_saga


class ShortTimeoutSaga(Saga):
    """Single-step saga with a 2-second timeout for timeout detection tests."""

    saga_type = "short_timeout_test"

    @classmethod
    def steps(cls) -> list[Step]:
        return [
            Step(
                name="reserve_payment",
                action_subject="payment.reserve.timeout_test",
                compensation_subject="payment.release.timeout_test",
                timeout_seconds=2,
            ),
        ]


@pytest.fixture
def timeout_orchestrator(
    session_factory: async_sessionmaker[AsyncSession],
) -> SagaOrchestrator:
    orch = SagaOrchestrator(session_factory)
    orch.register(ShortTimeoutSaga)
    return orch


@pytest.mark.integration
@pytest.mark.timeout(30)
async def test_step_timeout_triggers_compensation(
    timeout_orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    running_relay: None,
) -> None:
    """
    Step 0 times out (no response within 2s) → TimeoutChecker triggers compensation.

    Since step 0 is the first step, there are no prior successful steps to
    compensate. The saga transitions directly to status='failed'.
    The step_log entry must have outcome='timeout'.
    """
    saga_id = await timeout_orchestrator.start(
        ShortTimeoutSaga,
        payload={"order_id": str(uuid.uuid4())},
    )

    # Start TimeoutChecker with 1-second poll interval.
    checker = TimeoutChecker(
        session_factory=session_factory,
        orchestrator=timeout_orchestrator,
        poll_interval_seconds=1.0,
    )
    await checker.start()

    # Step timeout is 2s; the checker polls every 1s.
    await wait_for_saga(session_factory, saga_id, status="failed", timeout=10)
    await checker.stop()

    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "failed", (
            f"Expected failed after timeout, got {state.status!r}. "
            "TimeoutChecker may not have fired, or on_step_failure did not transition correctly."
        )
        assert state.step_deadline is None, "step_deadline should be cleared after timeout"

        # The step_log entry for step 0 forward must show outcome='timeout'.
        logs = (
            await session.execute(
                select(SagaStepLog)
                .where(SagaStepLog.saga_id == saga_id)
                .order_by(SagaStepLog.id)
            )
        ).scalars().all()

        step0_log = next(
            (entry for entry in logs if entry.step_index == 0 and entry.direction == "forward"),
            None,
        )
        assert step0_log is not None, "Step 0 forward log entry not found"
        assert step0_log.outcome == "timeout", (
            f"Expected outcome=timeout, got {step0_log.outcome!r}"
        )
        assert step0_log.finished_at is not None
        assert "timeout" in (step0_log.error or "").lower(), (
            f"Error message should contain 'timeout', got: {step0_log.error!r}"
        )

class TwoStepTimeoutSaga(Saga):
    saga_type = "two_step_timeout_test"

    @classmethod
    def steps(cls) -> list[Step]:
        return [
            Step(
                name="reserve_payment",
                action_subject="payment.reserve.timeout_test",
                compensation_subject="payment.release.timeout_test",
                timeout_seconds=2,
            ),
            Step(
                name="reserve_inventory",
                action_subject="inventory.reserve.timeout_test",
                compensation_subject="inventory.release.timeout_test",
                timeout_seconds=2,
            ),
        ]

@pytest.mark.integration
async def test_compensation_timeout_triggers_failure(
    timeout_orchestrator: SagaOrchestrator,
    nats_client: Any,
    session_factory: async_sessionmaker[AsyncSession],
    running_relay: None,
    listener_factory: Any,
) -> None:
    """
    Test that if a compensation step times out (no response received),
    the timeout checker transitions the saga to 'compensation_failed'.
    """
    import json
    from datetime import UTC, datetime, timedelta

    from natsaga.timeout_checker import TimeoutChecker

    timeout_orchestrator.register(TwoStepTimeoutSaga)
    listener = listener_factory(timeout_orchestrator)
    await listener.subscribe_all()

    saga_id = await timeout_orchestrator.start(
        TwoStepTimeoutSaga,
        payload={"test": "timeout_compensation"},
    )

    # 1. Step 0 succeeds.
    body = {"outcome": "success"}
    await nats_client.publish(
        f"payment.reserve.timeout_test.response.{saga_id}.0", json.dumps(body).encode()
    )

    await wait_for_saga(session_factory, saga_id, status="running", current_step=1)

    # 2. Step 1 fails. This triggers compensation for Step 0.
    body = {"outcome": "failure"}
    await nats_client.publish(
        f"inventory.reserve.timeout_test.response.{saga_id}.1", json.dumps(body).encode()
    )

    # 3. Wait for the compensation command to be dispatched.
    await wait_for_saga(session_factory, saga_id, status="compensating", current_step=0)

    # 4. Now, the saga is in 'compensating' state waiting for payment.release.
    # But we will NOT publish a response. Instead, we let the timeout pass.
    # We forcefully backdate the step_deadline so the checker finds it immediately.
    async with session_factory() as session, session.begin():
        from sqlalchemy import select

        from natsaga.core.models import SagaState
        state = (
            await session.execute(select(SagaState).where(SagaState.id == saga_id))
        ).scalar_one()
        assert state.status == "compensating"
        assert state.step_deadline is not None
        # Backdate it
        state.step_deadline = datetime.now(tz=UTC) - timedelta(seconds=10)
        session.add(state)

    # 5. Run a single tick of the TimeoutChecker.
    checker = TimeoutChecker(
        session_factory=session_factory,
        orchestrator=timeout_orchestrator,
        poll_interval_seconds=1.0,
    )
    # The checker should fetch the 'compensating' saga and call on_compensation_failure.
    await checker.start()
    await wait_for_saga(session_factory, saga_id, status="compensation_failed")
    await checker.stop()

    # 6. Verify the saga reached compensation_failed.
    async with session_factory() as session:
        final_state = (
            await session.execute(select(SagaState).where(SagaState.id == saga_id))
        ).scalar_one()

        assert final_state.status == "compensation_failed"
        assert final_state.step_deadline is None

        from natsaga.core.models import SagaStepLog

        comp_log = (
            await session.execute(
                select(SagaStepLog).where(
                    SagaStepLog.saga_id == saga_id,
                    SagaStepLog.step_index == 0,
                    SagaStepLog.direction == "compensate",
                )
            )
        ).scalar_one()
        assert comp_log.outcome == "timeout"
        assert comp_log.finished_at is not None
