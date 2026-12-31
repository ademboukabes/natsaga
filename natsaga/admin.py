"""
Read-only operator queries over the saga tables.

Used by the ``natsaga saga`` CLI commands; usable directly from scripts or an
admin endpoint. Writes (e.g. retrying a failed compensation) go through the
SagaOrchestrator so they keep its atomic state + outbox guarantees.

    admin = SagaAdmin(session_factory)
    for saga in await admin.list_sagas(status="compensation_failed"):
        print(saga.id, saga.saga_type, saga.last_error)
"""

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .core.models import SagaState, SagaStepLog

STATUSES = ("running", "completed", "compensating", "failed", "compensation_failed")


@dataclass(frozen=True)
class SagaHistory:
    """A saga and its full step log, oldest entry first."""

    state: SagaState
    steps: Sequence[SagaStepLog]


class SagaAdmin:
    """Read-only access to saga state for operators."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def list_sagas(
        self,
        *,
        status: str | None = None,
        saga_type: str | None = None,
        updated_before: datetime | None = None,
        limit: int = 50,
    ) -> Sequence[SagaState]:
        """
        Sagas matching the filters, most recently updated first.

        status must be one of STATUSES; updated_before helps find stuck sagas
        (e.g. 'running' and not updated for an hour).
        """
        if status is not None and status not in STATUSES:
            raise ValueError(f"Unknown status {status!r}; expected one of {STATUSES}.")
        if limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}.")

        query = select(SagaState).order_by(SagaState.updated_at.desc()).limit(limit)
        if status is not None:
            query = query.where(SagaState.status == status)
        if saga_type is not None:
            query = query.where(SagaState.saga_type == saga_type)
        if updated_before is not None:
            query = query.where(SagaState.updated_at < updated_before)

        async with self._session_factory() as session:
            return (await session.scalars(query)).all()

    async def get_saga(self, saga_id: uuid.UUID) -> SagaHistory | None:
        """The saga and its step log, or None if it does not exist."""
        async with self._session_factory() as session:
            state = await session.get(SagaState, saga_id)
            if state is None:
                return None
            steps = (
                await session.scalars(
                    select(SagaStepLog)
                    .where(SagaStepLog.saga_id == saga_id)
                    .order_by(SagaStepLog.id)
                )
            ).all()
        return SagaHistory(state=state, steps=steps)
