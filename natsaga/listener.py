"""
SagaListener — NATS JetStream subscriber for saga step responses.

Responsibilities
----------------
Subscribes to all response subjects for registered sagas and routes incoming
messages to the correct SagaOrchestrator method:

  {action_subject}.response.{saga_id}.{step_index}.success  → on_step_success()
  {action_subject}.response.{saga_id}.{step_index}.failure  → on_step_failure()
  {action_subject}.response.{saga_id}.{step_index}.success  (for compensation)
                                                             → on_compensation_success()
  {action_subject}.response.{saga_id}.{step_index}.failure  (for compensation)
                                                             → on_compensation_failure()

Response subject convention
----------------------------
Microservices must publish their result to:

    {action_subject}.response.{saga_id}.{step_index}

with a JSON payload body:

    # Success
    {"outcome": "success", "result": {"payment_ref": "ch_123"}}

    # Failure
    {"outcome": "failure", "error": "Insufficient funds"}

The direction of the step (forward vs compensate) is determined by querying
saga_state.status when the response arrives, not by the subject itself.

Worked example (microservice side)
-----------------------------------
A Payment microservice handling "payment.reserve" and responding:

    import nats, json

    async def handle_payment_reserve(msg):
        data = json.loads(msg.data)
        saga_id = data["saga_id"]
        step_index = data["step_index"]

        try:
            ref = await charge_card(data["saga_payload"]["amount"])
            response = {"outcome": "success", "result": {"payment_ref": ref}}
        except InsufficientFundsError as exc:
            response = {"outcome": "failure", "error": str(exc)}

        # Publish to the response subject
        response_subject = f"payment.reserve.response.{saga_id}.{step_index}"
        await nc.publish(response_subject, json.dumps(response).encode())
        await msg.ack()

JetStream consumer configuration
----------------------------------
The listener creates a push-based durable consumer per action_subject.
Subject filter: "{action_subject}.response.>"

This lets a single JetStream stream (e.g. "SAGA_RESPONSES") carry responses
for all saga types and all steps. The durable consumer name is derived from
the action_subject to ensure exactly-one active subscriber per subject prefix.

At-least-once delivery note
-----------------------------
JetStream delivers messages at least once. Duplicate deliveries are handled
by the SELECT FOR UPDATE guard in SagaOrchestrator.on_step_success() /
on_step_failure() — the second delivery is a no-op.
"""

import asyncio
import json
import logging
import uuid
from collections.abc import Callable, Coroutine
from typing import Any

from nats.aio.client import Client as NatsClient
from nats.aio.msg import Msg
from nats.js import JetStreamContext
from nats.js.api import ConsumerConfig, DeliverPolicy

from .orchestrator import SagaOrchestrator

logger = logging.getLogger(__name__)


class SagaListener:
    """
    NATS JetStream subscriber that routes saga step responses to the orchestrator.

    Usage::

        nc = await nats.connect("nats://localhost:4222")
        js = nc.jetstream()

        listener = SagaListener(
            js=js,
            orchestrator=orchestrator,
            stream_name="SAGA_RESPONSES",
        )

        # Subscribe to all response subjects for all registered sagas.
        await listener.subscribe_all()

        # Keep running until stopped.
        await listener.run_forever()

        # Graceful shutdown:
        await listener.stop()
    """

    def __init__(
        self,
        js: JetStreamContext,
        orchestrator: SagaOrchestrator,
        stream_name: str,
        *,
        ack_wait_seconds: float = 30.0,
    ) -> None:
        """
        Parameters
        ----------
        js:
            A connected JetStream context (nc.jetstream()).
        orchestrator:
            The SagaOrchestrator instance that owns the registered saga types.
        stream_name:
            Name of the JetStream stream that carries saga response messages.
            The stream must be pre-configured by the operator to capture all
            response subjects: "{action_subject}.response.>"
        ack_wait_seconds:
            How long JetStream waits before re-delivering an un-ACK'd message.
            Must be longer than the expected database transaction time for
            on_step_success / on_step_failure. Default: 30s.
        """
        self._js = js
        self._orchestrator = orchestrator
        self._stream_name = stream_name
        self._ack_wait_seconds = ack_wait_seconds
        self._subscriptions: list[Any] = []
        self._stop_event = asyncio.Event()

    # ── Subscription management ───────────────────────────────────────────────

    async def subscribe_all(self) -> None:
        """
        Create JetStream push subscriptions for all registered saga types.

        One subscription is created per unique action_subject and
        compensation_subject across all registered sagas, filtering on
        "{subject}.response.>" within the configured stream.

        Call this once after creating the listener and before run_forever().
        """
        subjects: set[str] = set()
        for saga_cls in self._orchestrator._registry.values():
            for step in saga_cls.steps():
                subjects.add(step.action_subject)
                subjects.add(step.compensation_subject)

        for subject in subjects:
            filter_subject = f"{subject}.response.>"
            durable_name = _durable_name(subject)
            sub = await self._js.subscribe(
                filter_subject,
                stream=self._stream_name,
                durable=durable_name,
                config=ConsumerConfig(
                    deliver_policy=DeliverPolicy.ALL,
                    ack_wait=int(self._ack_wait_seconds * 1_000_000_000),  # nanoseconds
                ),
                cb=self._make_handler(subject),
                manual_ack=True,
            )
            self._subscriptions.append(sub)
            logger.info(
                "Subscribed: subject=%r durable=%r stream=%r",
                filter_subject,
                durable_name,
                self._stream_name,
            )

    def _make_handler(self, base_subject: str) -> Callable[[Msg], Coroutine[Any, Any, None]]:
        """Build a message handler coroutine bound to a specific base subject."""

        async def handler(msg: Msg) -> None:
            await self._handle_message(msg, base_subject)

        return handler

    async def _handle_message(self, msg: Msg, base_subject: str) -> None:
        """
        Parse a response message and route it to the orchestrator.

        Subject format:  {base_subject}.response.{saga_id}.{step_index}
        Payload format:  {"outcome": "success"|"failure", "result": {...}|"error": "..."}

        ACK policy:
        - ACK immediately after successful routing (even if outcome=failure).
          The orchestrator handles business failures — they are not delivery errors.
        - NAK on parse errors or unexpected exceptions: JetStream will redeliver.
          The orchestrator's idempotency guard handles redeliveries safely.
        """
        try:
            parsed = _parse_subject(msg.subject, base_subject)
            if parsed is None:
                logger.warning(
                    "Unroutable subject %r (base=%r) — ACK to discard.",
                    msg.subject,
                    base_subject,
                )
                await msg.ack()
                return

            saga_id, step_index = parsed

            try:
                body = json.loads(msg.data)
            except json.JSONDecodeError as exc:
                logger.error(
                    "JSON parse error on subject %r: %s — NAK for redelivery.",
                    msg.subject,
                    exc,
                )
                await msg.nak()
                return

            outcome = body.get("outcome")
            if outcome not in ("success", "failure"):
                logger.error(
                    "Invalid outcome %r on subject %r — ACK to discard malformed message.",
                    outcome,
                    msg.subject,
                )
                await msg.ack()
                return

            # Determine direction by checking current saga status.
            # We route based on status rather than embedding direction in the subject
            # to keep the microservice response contract simple.
            saga_status = await self._get_saga_status(saga_id)

            if saga_status == "running":
                if outcome == "success":
                    result = body.get("result", {})
                    await self._orchestrator.on_step_success(saga_id, step_index, result)
                else:
                    error = str(body.get("error", "unknown error"))
                    await self._orchestrator.on_step_failure(saga_id, step_index, error)

            elif saga_status == "compensating":
                if outcome == "success":
                    await self._orchestrator.on_compensation_success(saga_id, step_index)
                else:
                    error = str(body.get("error", "unknown error"))
                    await self._orchestrator.on_compensation_failure(
                        saga_id, step_index, error
                    )
            else:
                logger.warning(
                    "Response received for saga_id=%s in terminal status %r — discarding.",
                    saga_id,
                    saga_status,
                )

            await msg.ack()

        except Exception as exc:
            logger.exception(
                "Unexpected error handling message on subject %r: %s — NAK.",
                msg.subject,
                exc,
            )
            await msg.nak()

    async def _get_saga_status(self, saga_id: uuid.UUID) -> str | None:
        """
        Read-only query for the current saga status.

        Used only to determine routing direction (running vs compensating).
        Does NOT lock the row — the SELECT FOR UPDATE in the orchestrator
        methods provides the actual concurrency safety.
        """
        from sqlalchemy import select as sa_select

        from .core.models import SagaState

        async with self._orchestrator._session_factory() as session:
            row = await session.execute(
                sa_select(SagaState.status).where(SagaState.id == saga_id)
            )
            result = row.scalar_one_or_none()
        return result

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def run_forever(self) -> None:
        """
        Block until stop() is called.

        JetStream push subscriptions deliver messages via callbacks — no
        explicit poll loop is needed. This method exists to keep the listener
        alive (e.g. as the main coroutine of a worker process).
        """
        logger.info("SagaListener running. Waiting for messages...")
        await self._stop_event.wait()
        logger.info("SagaListener stopped.")

    async def stop(self) -> None:
        """Signal run_forever() to return and unsubscribe all consumers."""
        for sub in self._subscriptions:
            try:
                await sub.unsubscribe()
            except Exception as exc:
                logger.warning("Error unsubscribing: %s", exc)
        self._subscriptions.clear()
        self._stop_event.set()

    @classmethod
    async def from_nats_client(
        cls,
        nc: NatsClient,
        orchestrator: SagaOrchestrator,
        stream_name: str,
        *,
        ack_wait_seconds: float = 30.0,
    ) -> "SagaListener":
        """Convenience constructor from a connected NatsClient."""
        js = nc.jetstream()
        return cls(
            js=js,
            orchestrator=orchestrator,
            stream_name=stream_name,
            ack_wait_seconds=ack_wait_seconds,
        )


# ── Helpers ──────────────────────────────────────────────────────────────────


def _durable_name(subject: str) -> str:
    """
    Derive a JetStream durable consumer name from an action subject.

    Replaces dots with underscores (JetStream durable names cannot contain dots).
    Prefixed with "natsaga_" to avoid collision with other consumers on the stream.
    E.g. "payment.reserve" → "natsaga_payment_reserve"
    """
    return "natsaga_" + subject.replace(".", "_")


def _parse_subject(
    full_subject: str,
    base_subject: str,
) -> tuple[uuid.UUID, int] | None:
    """
    Parse saga_id and step_index from a response subject.

    Expected format: {base_subject}.response.{saga_id}.{step_index}
    Returns None if the subject does not match the expected pattern.
    """
    prefix = f"{base_subject}.response."
    if not full_subject.startswith(prefix):
        return None

    remainder = full_subject[len(prefix):]
    parts = remainder.split(".")
    # Expected: [saga_id_part1, ..., step_index]
    # UUID has 5 parts when split by "-", but the subject uses "." as separator.
    # The saga_id is at parts[0..4], step_index is at parts[5].
    # UUID format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx (no dots, single token)
    if len(parts) < 2:
        return None

    try:
        # The saga_id is parts[0], step_index is parts[1].
        # We join all parts except the last as saga_id to handle edge cases,
        # but UUID strings never contain dots so this is always parts[0].
        saga_id = uuid.UUID(parts[0])
        step_index = int(parts[1])
    except (ValueError, IndexError):
        logger.warning(
            "Could not parse saga_id/step_index from subject %r (remainder=%r)",
            full_subject,
            remainder,
        )
        return None

    return saga_id, step_index
