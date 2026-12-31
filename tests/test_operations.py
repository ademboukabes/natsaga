"""
Integration tests for operator tooling: retrying a failed compensation,
SagaAdmin queries, and the `natsaga saga` CLI commands.
"""

import asyncio
import json
import sys
import textwrap
import uuid
from pathlib import Path
from typing import Any

import pytest
from nats_outbox.core.models import OutboxEvent
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

from natsaga.admin import SagaAdmin
from natsaga.cli import app as cli_app
from natsaga.core.models import SagaStepLog
from natsaga.orchestrator import SagaOrchestrator, _deterministic_event_id

from .conftest import ThreeStepSaga, wait_for_saga


async def _compensation_failed_saga(orchestrator: SagaOrchestrator) -> uuid.UUID:
    """Drive a ThreeStepSaga to compensation_failed at step 0 (direct calls)."""
    saga_id = await orchestrator.start(ThreeStepSaga, payload={"order": "x"})
    await orchestrator.on_step_success(saga_id, 0, {"payment_ref": "p1"})
    await orchestrator.on_step_failure(saga_id, 1, "out of stock")
    await orchestrator.on_compensation_failure(saga_id, 0, "gateway down")
    return saga_id


async def _compensation_logs(
    session_factory: async_sessionmaker[AsyncSession], saga_id: uuid.UUID
) -> list[SagaStepLog]:
    async with session_factory() as session:
        return list(
            await session.scalars(
                select(SagaStepLog)
                .where(SagaStepLog.saga_id == saga_id, SagaStepLog.direction == "compensate")
                .order_by(SagaStepLog.attempt)
            )
        )


@pytest.mark.integration
async def test_retry_compensation_then_success(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    saga_id = await _compensation_failed_saga(orchestrator)

    attempt = await orchestrator.retry_compensation(saga_id)
    assert attempt == 1
    await wait_for_saga(session_factory, saga_id, status="compensating", current_step=0)

    logs = await _compensation_logs(session_factory, saga_id)
    assert [(log.attempt, log.outcome) for log in logs] == [(0, "failure"), (1, "pending")]
    assert logs[0].error == "gateway down", "the original failure must stay in the log"

    # The retried command has its own event id, so JetStream won't drop it.
    async with session_factory() as session:
        count = await session.scalar(
            select(func.count()).where(
                OutboxEvent.event_id == _deterministic_event_id(saga_id, 0, "compensate", 1)
            )
        )
    assert count == 1

    await orchestrator.on_compensation_success(saga_id, 0)
    await wait_for_saga(session_factory, saga_id, status="failed")
    logs = await _compensation_logs(session_factory, saga_id)
    assert [(log.attempt, log.outcome) for log in logs] == [(0, "failure"), (1, "success")]


@pytest.mark.integration
async def test_retry_compensation_can_fail_and_be_retried_again(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    saga_id = await _compensation_failed_saga(orchestrator)

    assert await orchestrator.retry_compensation(saga_id) == 1
    await orchestrator.on_compensation_failure(saga_id, 0, "still down")
    await wait_for_saga(session_factory, saga_id, status="compensation_failed")

    assert await orchestrator.retry_compensation(saga_id) == 2
    logs = await _compensation_logs(session_factory, saga_id)
    assert [log.outcome for log in logs] == ["failure", "failure", "pending"]


@pytest.mark.integration
async def test_retry_compensation_rejects_other_states(
    orchestrator: SagaOrchestrator,
) -> None:
    saga_id = await orchestrator.start(ThreeStepSaga, payload={})
    with pytest.raises(ValueError, match="only 'compensation_failed'"):
        await orchestrator.retry_compensation(saga_id)
    with pytest.raises(LookupError):
        await orchestrator.retry_compensation(uuid.uuid4())


@pytest.mark.integration
async def test_admin_lists_and_shows_sagas(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    failed_id = await _compensation_failed_saga(orchestrator)
    running_id = await orchestrator.start(ThreeStepSaga, payload={})
    admin = SagaAdmin(session_factory)

    stuck = await admin.list_sagas(status="compensation_failed")
    assert [s.id for s in stuck] == [failed_id]
    assert {s.id for s in await admin.list_sagas()} == {failed_id, running_id}
    assert await admin.list_sagas(saga_type="nope") == []

    history = await admin.get_saga(failed_id)
    assert history is not None
    assert [(s.step_index, s.direction, s.outcome) for s in history.steps] == [
        (0, "forward", "success"),
        (1, "forward", "failure"),
        (0, "compensate", "failure"),
    ]
    assert await admin.get_saga(uuid.uuid4()) is None

    with pytest.raises(ValueError, match="Unknown status"):
        await admin.list_sagas(status="bogus")


# ── CLI ──────────────────────────────────────────────────────────────────────


@pytest.fixture
def cli_app_module(tmp_path: Path, db_url: str, tables: None) -> Any:
    """An importable module exposing an orchestrator, as a real app would."""
    module = tmp_path / "natsaga_cli_test_app.py"
    module.write_text(
        textwrap.dedent(
            f"""
            from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
            from natsaga.orchestrator import SagaOrchestrator
            from tests.conftest import ThreeStepSaga

            engine = create_async_engine({db_url!r})
            orchestrator = SagaOrchestrator(async_sessionmaker(engine, expire_on_commit=False))
            orchestrator.register(ThreeStepSaga)
            """
        )
    )
    sys.path.insert(0, str(tmp_path))
    yield "natsaga_cli_test_app:orchestrator"
    sys.path.remove(str(tmp_path))
    sys.modules.pop("natsaga_cli_test_app", None)


async def _cli(*args: str) -> Any:
    """Run the CLI in a worker thread: it calls asyncio.run() itself."""
    return await asyncio.to_thread(CliRunner().invoke, cli_app, list(args))


@pytest.mark.integration
async def test_cli_list_show_and_retry(
    orchestrator: SagaOrchestrator,
    session_factory: async_sessionmaker[AsyncSession],
    cli_app_module: str,
) -> None:
    saga_id = await _compensation_failed_saga(orchestrator)
    app_opt = ["--app", cli_app_module]

    result = await _cli("saga", "list", *app_opt, "--status", "compensation_failed", "--json")
    assert result.exit_code == 0, result.output
    assert [s["id"] for s in json.loads(result.output)] == [str(saga_id)]

    result = await _cli("saga", "show", str(saga_id), *app_opt)
    assert result.exit_code == 0, result.output
    assert "compensation_failed" in result.output
    assert "gateway down" in result.output

    result = await _cli("saga", "retry-compensation", str(saga_id), *app_opt)
    assert result.exit_code == 0, result.output
    assert "attempt 1" in result.output
    await wait_for_saga(session_factory, saga_id, status="compensating")

    # Retrying a saga that is no longer compensation_failed fails cleanly.
    result = await _cli("saga", "retry-compensation", str(saga_id), *app_opt)
    assert result.exit_code == 1

    result = await _cli("saga", "show", str(uuid.uuid4()), *app_opt)
    assert result.exit_code == 1
