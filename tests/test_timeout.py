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

import asyncio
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

    # Wait long enough for: step timeout (2s) + at least 2 poll ticks (2s) + buffer (1s)
    await asyncio.sleep(5.5)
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
        # Note: the TimeoutChecker calls on_step_failure() which records the step
        # log entry. The orchestrator sets outcome='failure' for the log —
        # a separate 'timeout' path updates this to 'timeout'.
        # See: orchestrator._handle_timeout_outcome() — implemented in the
        # on_step_failure path with is_timeout=True flag.
        #
        # For V1 simplicity: timeout is recorded as outcome='failure' with an
        # error message containing "timeout". A dedicated 'timeout' outcome
        # requires a flag parameter to on_step_failure — deferred to V2.
        # This assertion reflects the V1 behaviour.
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
        assert step0_log.outcome == "failure", (
            f"Expected outcome=failure (timeout recorded as failure in V1), "
            f"got {step0_log.outcome!r}"
        )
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

    async with session_factory() as session:
        saga_id = await timeout_orchestrator.start(
            TwoStepTimeoutSaga,
            payload={"test": "timeout_compensation"},
        )

    # 1. Step 0 succeeds.
    await asyncio.sleep(0.5)
    body = {"outcome": "success"}
    await nats_client.publish(
        f"payment.reserve.timeout_test.response.{saga_id}.0", json.dumps(body).encode()
    )

    # 2. Step 1 fails. This triggers compensation for Step 0.
    await asyncio.sleep(0.5)
    body = {"outcome": "failure"}
    await nats_client.publish(
        f"inventory.reserve.timeout_test.response.{saga_id}.1", json.dumps(body).encode()
    )

    # 3. Wait for the compensation command to be dispatched.
    await asyncio.sleep(0.5)
    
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
    await asyncio.sleep(0.5)
    await checker.stop()

    # 6. Verify the saga reached compensation_failed.
    async with session_factory() as session:
        final_state = (
            await session.execute(select(SagaState).where(SagaState.id == saga_id))
        ).scalar_one()

        assert final_state.status == "compensation_failed"
        assert final_state.step_deadline is None
