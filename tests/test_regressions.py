"""
Integration tests for previously-broken behaviours.

- A late/redelivered forward response must not complete a compensation.
- start(session=...) commits the caller's domain write and the saga atomically.
- Step log rows are 'pending' until their response is processed.
- Metrics are recorded for committed transitions.
"""

import asyncio
import uuid
from typing import Any

import pytest
from prometheus_client import CollectorRegistry
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from natsaga.core.models import SagaState, SagaStepLog
from natsaga.observability import SagaMetrics
from natsaga.orchestrator import SagaOrchestrator

from .conftest import ThreeStepSaga, publish_response, wait_for_saga


async def _log(
    session_factory: async_sessionmaker[AsyncSession],
    saga_id: uuid.UUID,
    step_index: int,
    direction: str,
) -> SagaStepLog | None:
    async with session_factory() as session:
        return await session.scalar(
            select(SagaStepLog).where(
                SagaStepLog.saga_id == saga_id,
                SagaStepLog.step_index == step_index,
                SagaStepLog.direction == direction,
            )
        )


@pytest.mark.integration
async def test_late_forward_response_does_not_complete_compensation(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    nats_client: Any,
    listener_factory: Any,
) -> None:
    """
    step 0 ok → step 1 fails → compensating step 0. A redelivered *forward*
    success for step 0 arrives: the saga must keep waiting for payment.release.
    """
    listener = listener_factory(orchestrator)
    await listener.subscribe_all()

    saga_id = await orchestrator.start(ThreeStepSaga, payload={"order_id": "late"})
    await publish_response(nats_client, "payment.reserve", saga_id, 0, "success")
    await wait_for_saga(session_factory, saga_id, status="running", current_step=1)
    await publish_response(
        nats_client, "inventory.reserve", saga_id, 1, "failure", {"error": "no stock"}
    )
    await wait_for_saga(session_factory, saga_id, status="compensating", current_step=0)

    # The late duplicate of step 0's forward success. Nothing must happen, so
    # there is no state to wait for: give the listener time to process it.
    await publish_response(nats_client, "payment.reserve", saga_id, 0, "success")
    await asyncio.sleep(1.0)

    async with session_factory() as session:
        state = await session.get(SagaState, saga_id)
        assert state is not None
        assert state.status == "compensating", (
            f"Late forward response completed the compensation: status={state.status!r}"
        )
        assert state.current_step == 0

    comp_log = await _log(session_factory, saga_id, 0, "compensate")
    assert comp_log is not None
    assert comp_log.outcome == "pending"
    assert comp_log.finished_at is None

    # The real compensation response finishes the rollback.
    await publish_response(nats_client, "payment.release", saga_id, 0, "success")
    await wait_for_saga(session_factory, saga_id, status="failed")


@pytest.mark.integration
async def test_start_with_caller_session_is_atomic(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    engine: Any,
) -> None:
    """The caller's domain row and the saga commit together — or not at all."""
    async with engine.begin() as conn:
        await conn.execute(
            text("CREATE TABLE IF NOT EXISTS natsaga_test_orders (id UUID PRIMARY KEY)")
        )

    order_id = uuid.uuid4()
    insert = text("INSERT INTO natsaga_test_orders (id) VALUES (:id)")

    # 1. Success: both the order and the saga are committed.
    async with session_factory() as session:
        await session.execute(insert, {"id": order_id})
        saga_id = await orchestrator.start(
            ThreeStepSaga, payload={"order_id": str(order_id)}, session=session
        )

    async with session_factory() as session:
        assert await session.get(SagaState, saga_id) is not None
        assert await session.scalar(
            text("SELECT count(*) FROM natsaga_test_orders WHERE id = :id"), {"id": order_id}
        ) == 1

    # 2. A caller write that fails at commit time rolls the saga back with it.
    #    (An ORM add is used so the conflict surfaces at the shared COMMIT,
    #    not earlier when the statement would be executed.)
    failed_saga_id = uuid.uuid4()
    async with session_factory() as session:
        with pytest.raises(IntegrityError):
            conflicting = SagaState(
                id=saga_id,  # duplicate primary key
                saga_type="x",
                current_step=0,
                status="running",
                payload={},
                context={},
            )
            session.add(conflicting)
            await orchestrator.start(
                ThreeStepSaga, payload={}, saga_id=failed_saga_id, session=session
            )

    async with session_factory() as session:
        assert await session.get(SagaState, failed_saga_id) is None


@pytest.mark.integration
async def test_step_log_is_pending_until_response(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    saga_id = await orchestrator.start(ThreeStepSaga, payload={})

    log0 = await _log(session_factory, saga_id, 0, "forward")
    assert log0 is not None
    assert log0.outcome == "pending"
    assert log0.finished_at is None

    await orchestrator.on_step_success(saga_id, 0, {"payment_ref": "p"})

    log0 = await _log(session_factory, saga_id, 0, "forward")
    log1 = await _log(session_factory, saga_id, 1, "forward")
    assert log0 is not None and log0.outcome == "success" and log0.finished_at is not None
    assert log1 is not None and log1.outcome == "pending"


@pytest.mark.integration
async def test_metrics_recorded_for_committed_transitions(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    registry = CollectorRegistry()
    orch = SagaOrchestrator(session_factory, metrics=SagaMetrics(registry=registry))
    orch.register(ThreeStepSaga)

    saga_id = await orch.start(ThreeStepSaga, payload={})
    for i in range(3):
        await orch.on_step_success(saga_id, i, {})
    # Duplicate response: guard rejects it, nothing must be counted.
    await orch.on_step_success(saga_id, 2, {})

    labels = {"saga_type": ThreeStepSaga.saga_type}
    assert registry.get_sample_value("saga_started_total", labels) == 1
    assert registry.get_sample_value("saga_completed_total", labels) == 1
    assert registry.get_sample_value(
        "saga_step_duration_seconds_count",
        {**labels, "step_name": "schedule_shipping", "direction": "forward"},
    ) == 1


@pytest.mark.integration
async def test_two_listeners_share_one_consumer(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    nats_client: Any,
    listener_factory: Any,
) -> None:
    """
    Horizontal scaling: a second listener process binds to the same durable
    consumer (a push consumer used to refuse it), and every saga completes.
    """
    first = listener_factory(orchestrator)
    second = listener_factory(orchestrator)
    await first.start()
    await second.start()

    saga_ids = [await orchestrator.start(ThreeStepSaga, payload={"n": i}) for i in range(10)]
    subjects = ["payment.reserve", "inventory.reserve", "shipping.schedule"]
    for step_index, subject in enumerate(subjects):
        for saga_id in saga_ids:
            await publish_response(nats_client, subject, saga_id, step_index, "success")
        for saga_id in saga_ids:
            if step_index < 2:
                await wait_for_saga(
                    session_factory, saga_id, status="running", current_step=step_index + 1
                )
            else:
                await wait_for_saga(session_factory, saga_id, status="completed")
