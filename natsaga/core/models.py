"""
SQLAlchemy ORM models for natsaga.

Two tables are defined here:

  saga_state     — one row per saga instance; the authoritative state machine.
  saga_step_log  — audit trail; one row per step execution attempt.

Schema design decisions
-----------------------

saga_state.id — UUID PRIMARY KEY (not BIGSERIAL)
    Sagas are initiated by multiple distributed services concurrently. A
    BIGSERIAL primary key would require a central sequence generator, creating
    a single point of contention. UUIDs are self-generated per-process, avoiding
    any round-trip. Write rates for sagas are orders of magnitude lower than
    outbox events, so B-tree fragmentation from random UUIDs is not a concern.

saga_state.payload vs saga_state.context — intentional split
    payload (JSONB, immutable after INSERT): the original input to the saga,
        e.g. {"order_id": "...", "amount": 99.90}. Never modified post-creation.
    context (JSONB, mutable accumulator): step-output accumulator. Each
        successful step appends its result here for later steps to consume,
        e.g. {"payment_ref": "ch_123", "reservation_id": "inv_456"}.
    Keeping them separate preserves the distinction between "what was requested"
    (payload) and "what happened" (context), which is critical for incident
    investigation. Mixing them in a single column makes that diff impossible.

status TEXT + CHECK (not ENUM)
    Adding a new status value with a PostgreSQL ENUM requires ALTER TYPE, which
    takes an AccessExclusiveLock. TEXT + CHECK supports ALTER TABLE ... ADD
    CONSTRAINT NOT VALID followed by VALIDATE CONSTRAINT in two lock-free steps.

step_deadline TIMESTAMPTZ — timeout detection
    Set to now() + step.timeout_seconds when a command is dispatched.
    Cleared (set NULL) on step completion. The timeout_checker worker polls:
        SELECT id FROM saga_state
        WHERE status IN ('running', 'compensating')
          AND step_deadline IS NOT NULL AND step_deadline < now()
        ORDER BY step_deadline LIMIT 50 FOR UPDATE SKIP LOCKED
    The partial index idx_saga_timeout covers only active sagas with a deadline,
    keeping index size bounded to currently active sagas — not the full history.

saga_step_log — mandatory for production auditability
    A saga row alone cannot answer: "which steps succeeded before the
    compensation failed, and in what order?" Without this table, an on-call
    engineer debugging a compensation_failed saga has no ordered event history
    to reconstruct the failure sequence. Each row is INSERTed with
    outcome='pending' when the command is dispatched, then UPDATEd exactly once
    when the response (or timeout) is processed. Rows are never deleted by
    natsaga.

    Size estimate: a 10-step saga produces at most 20 rows (10 forward + 10
    compensations). At 10,000 saga completions/day that is 200,000 rows/day —
    manageable with a background retention cleanup for completed sagas.

saga_step_log.event_id — idempotency anchor
    Each step's outbox event is published with a deterministic UUID v5 derived
    from (saga_id, step_index, direction). This event_id is stored here for
    traceability: you can correlate a step_log row with the outbox_events row
    and the NATS message that was delivered.
"""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    SmallInteger,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    """
    Declarative base for natsaga tables.

    This is intentionally a separate Base from nats-outbox's Base (Option A
    from the design review). Users manage natsaga migrations independently,
    which avoids hidden coupling between the two libraries.

    To co-locate tables in one Alembic env, configure Alembic's target_metadata
    to include both bases:
        from nats_outbox.core.models import Base as OutboxBase
        from natsaga.core.models import Base as SagaBase
        target_metadata = [OutboxBase.metadata, SagaBase.metadata]
    """


# ---------------------------------------------------------------------------
# saga_state
# ---------------------------------------------------------------------------


class SagaState(Base):
    """
    Authoritative state machine for a single saga instance.

    State transitions:
        running ──(all steps ok)──────────────► completed
        running ──(step failure/timeout)──────► compensating
        compensating ──(all compensations ok)► failed
        compensating ──(compensation fails)──► compensation_failed

    compensation_failed is a terminal state requiring human intervention.
    It is exposed as a Prometheus metric (saga_compensation_failed_total).
    Automatic retry of compensations is deferred to V2 (documented roadmap).
    """

    __tablename__ = "saga_state"
    __table_args__ = (
        CheckConstraint(
            "status IN ('running', 'completed', 'compensating', 'failed', 'compensation_failed')",
            name="chk_saga_status",
        ),
        # ── Partial index: timeout detection ─────────────────────────────────
        # Hot path for timeout_checker worker:
        #   WHERE status = 'running' AND step_deadline IS NOT NULL
        #   AND step_deadline < now()
        #   ORDER BY step_deadline LIMIT 50 FOR UPDATE SKIP LOCKED
        #
        # Partial predicate keeps index size bounded to currently active sagas —
        # not the full historical table. Most rows are 'completed' or 'failed'
        # and are excluded entirely from this index.
        Index(
            "idx_saga_timeout",
            "step_deadline",
            postgresql_where=text(
                "status IN ('running', 'compensating') AND step_deadline IS NOT NULL"
            ),
        ),
        # ── Partial index: crash-recovery scan ───────────────────────────────
        # On orchestrator restart, pick up sagas that were in-flight:
        #   WHERE status IN ('running', 'compensating')
        #   ORDER BY updated_at
        # Ordering by updated_at lets the orchestrator prioritize the most
        # recently active sagas (likely to have a pending NATS response already
        # in-flight) over stale ones.
        Index(
            "idx_saga_active",
            "updated_at",
            postgresql_where=text("status IN ('running', 'compensating')"),
        ),
    )

    # ── Identity ─────────────────────────────────────────────────────────────
    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        comment=(
            "Saga instance identifier. UUID (not BIGSERIAL) because sagas are "
            "initiated by multiple distributed services — no central sequence "
            "generator needed. Self-generated per-process."
        ),
    )

    # ── Saga definition reference ─────────────────────────────────────────────
    saga_type: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment=(
            "Identifies the Saga subclass that defines the steps for this instance, "
            "e.g. 'order_creation'. The orchestrator uses this to look up the "
            "correct Saga definition at runtime when resuming after a restart."
        ),
    )

    # ── State machine ────────────────────────────────────────────────────────
    current_step: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        default=0,
        comment=(
            "Zero-indexed pointer to the step currently awaiting a response. "
            "Advanced atomically with the outbox event that dispatches the next "
            "step command, via outbox_transaction(). "
            "During compensation, this pointer moves backward through completed steps."
        ),
    )
    status: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="running",
        comment=(
            "State machine label. TEXT + CHECK (not ENUM) to allow lock-free "
            "schema evolution when adding new statuses via NOT VALID + VALIDATE. "
            "Values: running | completed | compensating | failed | compensation_failed."
        ),
    )

    # ── Data ─────────────────────────────────────────────────────────────────
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        comment=(
            "Immutable initial input to the saga. Set at creation, never modified. "
            "E.g. {\"order_id\": \"...\", \"amount\": 99.90}. "
            "Kept separate from context to preserve the distinction between "
            "\"what was requested\" and \"what happened\"."
        ),
    )
    context: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        default=dict,
        comment=(
            "Mutable step-output accumulator. Each successful step appends its "
            "result here for consumption by later steps. "
            "E.g. {\"payment_ref\": \"ch_123\", \"reservation_id\": \"inv_456\"}. "
            "Updated atomically within the same outbox_transaction as the "
            "next-step command dispatch."
        ),
    )

    # ── Error tracking ───────────────────────────────────────────────────────
    last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment=(
            "Truncated representation of the last failure. Truncated to 2000 "
            "characters in application code. Provides a quick overview without "
            "requiring a join to saga_step_log."
        ),
    )

    # ── Timeout ──────────────────────────────────────────────────────────────
    step_deadline: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment=(
            "Absolute deadline for the current step. Set to now() + "
            "step.timeout_seconds when a command is dispatched. Cleared (set "
            "NULL) when the step completes (success or failure). "
            "Queried by the timeout_checker worker via idx_saga_timeout."
        ),
    )

    # ── Timestamps ───────────────────────────────────────────────────────────
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        comment="When this saga instance was created. Immutable.",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment=(
            "Last state transition timestamp. Updated on every ORM UPDATE via "
            "SQLAlchemy onupdate. Used by idx_saga_active (crash recovery) and "
            "for detecting stale sagas (updated_at not advancing despite "
            "status=running may indicate a stuck orchestrator)."
        ),
    )

    # ── Relationship ─────────────────────────────────────────────────────────
    # Ordered audit trail of step executions. Never loaded implicitly:
    # lazy="raise" makes an accidental (async-unsafe) lazy load fail loudly;
    # query SagaStepLog explicitly or use selectinload(). Deleting a saga
    # relies on the database's ON DELETE CASCADE (passive_deletes).
    step_logs: Mapped[list["SagaStepLog"]] = relationship(
        "SagaStepLog",
        back_populates="saga",
        order_by="SagaStepLog.id",
        cascade="all, delete-orphan",
        passive_deletes=True,
        lazy="raise",
    )

    def __repr__(self) -> str:
        return (
            f"<SagaState id={self.id} type={self.saga_type!r} "
            f"step={self.current_step} status={self.status}>"
        )


# ---------------------------------------------------------------------------
# saga_step_log
# ---------------------------------------------------------------------------


class SagaStepLog(Base):
    """
    Audit trail for individual step executions.

    One row is written per step attempt: INSERTed with outcome='pending' when
    the command is dispatched, then UPDATEd once with the final outcome
    ('success' | 'failure' | 'timeout') and finished_at.
    This table exists to answer: "what happened, in what order, for this saga?"
    — a question that the saga_state row alone cannot answer.

    Incident investigation query:
        SELECT step_name, direction, outcome, error, finished_at
        FROM saga_step_log
        WHERE saga_id = '<uuid>'
        ORDER BY id;

    This table is safe to purge for completed sagas older than a configurable
    retention window. A background cleanup task (V2 roadmap) can DELETE rows
    where saga_state.status IN ('completed', 'failed') AND
    saga_state.updated_at < now() - interval '30 days'.
    """

    __tablename__ = "saga_step_log"
    __table_args__ = (
        CheckConstraint(
            "direction IN ('forward', 'compensate')",
            name="chk_step_direction",
        ),
        CheckConstraint(
            "outcome IN ('pending', 'success', 'failure', 'timeout')",
            name="chk_step_outcome",
        ),
        # ── Uniqueness: one row per attempt ──────────────────────────────────
        # (saga_id, step_index, direction, attempt) appears at most once.
        # attempt is 0 for the normal execution and increments only when an
        # operator retries a failed compensation. Enforced here to catch bugs
        # in the orchestrator logic early. Its backing index also serves the
        # orchestrator's per-step lookups and the investigation query above
        # (leading saga_id column) — no separate index is needed.
        UniqueConstraint(
            "saga_id",
            "step_index",
            "direction",
            "attempt",
            name="uq_step_log_attempt",
        ),
    )

    # ── Identity ─────────────────────────────────────────────────────────────
    id: Mapped[int] = mapped_column(
        BigInteger,
        primary_key=True,
        autoincrement=True,
        comment=(
            "Sequential PK. BIGSERIAL provides strict insertion order — "
            "ORDER BY id is equivalent to chronological order for this table."
        ),
    )

    # ── Foreign key ──────────────────────────────────────────────────────────
    saga_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("saga_state.id", ondelete="CASCADE"),
        nullable=False,
        comment="References the parent saga. Cascades delete for cleanup.",
    )

    # ── Step identity ─────────────────────────────────────────────────────────
    step_index: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        comment="Zero-indexed position of the step in the saga's step list.",
    )
    step_name: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment=(
            "Human-readable step name from the Saga definition "
            "(e.g. 'reserve_payment', 'reserve_inventory'). "
            "Denormalized here so the log is self-contained without joining "
            "the Saga definition."
        ),
    )
    direction: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="'forward' for the normal action, 'compensate' for the rollback.",
    )
    attempt: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        default=0,
        server_default=text("0"),
        comment=(
            "0 for the normal execution; incremented each time an operator "
            "retries a failed compensation (SagaOrchestrator.retry_compensation). "
            "Earlier attempts are kept, so the log shows every failure."
        ),
    )

    # ── Outcome ──────────────────────────────────────────────────────────────
    outcome: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="pending",
        comment=(
            "'pending' while awaiting a response, then "
            "'success' | 'failure' | 'timeout'."
        ),
    )
    error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Error detail for failure/timeout outcomes. NULL on success.",
    )

    # ── Idempotency anchor ───────────────────────────────────────────────────
    event_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=False,
        comment=(
            "The outbox event_id used to dispatch this step's command. "
            "Deterministic UUID v5 derived from (saga_id, step_index, direction). "
            "Stored here for traceability: correlates this log entry with the "
            "outbox_events row and the NATS message that was delivered."
        ),
    )

    # ── Timestamps ───────────────────────────────────────────────────────────
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        comment="When the step command was dispatched (outbox event committed).",
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment=(
            "When the response was received and processed (success, failure, or "
            "timeout detection). NULL if the step is still awaiting a response. "
            "step_duration = finished_at - started_at."
        ),
    )

    # ── Relationship ─────────────────────────────────────────────────────────
    saga: Mapped["SagaState"] = relationship(
        "SagaState",
        back_populates="step_logs",
    )  # Parent saga state row.

    def __repr__(self) -> str:
        return (
            f"<SagaStepLog saga_id={self.saga_id} step={self.step_index} "
            f"name={self.step_name!r} dir={self.direction} outcome={self.outcome}>"
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def create_tables(engine: Any) -> None:
    """
    Create all natsaga tables defined in this module.

    Convenience helper for tests and quick-start scripts.
    For production, generate Alembic migrations from this model:

        alembic revision --autogenerate -m "add saga tables"
        alembic upgrade head
    """
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def drop_tables(engine: Any) -> None:
    """Drop all natsaga tables. For tests only — never call in production."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
