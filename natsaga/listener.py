"""
SagaListener — NATS JetStream subscriber for saga step responses.

Responsibilities
----------------
Subscribes to the response subjects of every registered saga and routes each
incoming message to the matching SagaOrchestrator method:

  {action_subject}.response.{saga_id}.{step_index}
      outcome=success → on_step_success()
      outcome=failure → on_step_failure()
  {compensation_subject}.response.{saga_id}.{step_index}
      outcome=success → on_compensation_success()
      outcome=failure → on_compensation_failure()

Response subject convention
----------------------------
A microservice replies on the subject it was commanded on, suffixed with
``.response.{saga_id}.{step_index}``:

    # Reply to a forward action received on "payment.reserve"
    payment.reserve.response.{saga_id}.{step_index}

    # Reply to a compensation received on "payment.release"
    payment.release.response.{saga_id}.{step_index}

with a JSON object body:

    {"outcome": "success", "result": {"payment_ref": "ch_123"}}   # result optional
    {"outcome": "failure", "error": "Insufficient funds"}

The direction (forward vs compensate) is derived from the subject, not from
the saga's current status. This matters: a late or redelivered *forward*
response for step N must never be mistaken for the *compensation* response of
step N once the saga has started rolling back.

If the same subject is used both as an action and as a compensation subject
(across registered sagas), the subject alone is ambiguous; in that case only,
the listener falls back to the saga's current status to pick the direction,
and logs a warning at subscription time.

Worked example (microservice side)
-----------------------------------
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

        await nc.publish(
            f"payment.reserve.response.{saga_id}.{step_index}",
            json.dumps(response).encode(),
        )
        await msg.ack()

JetStream consumer configuration
----------------------------------
The listener creates one push-based durable consumer per subject, filtering on
"{subject}.response.>". A single stream (e.g. "SAGA_RESPONSES") can carry the
responses of every saga type and step.

Delivery and poison messages
-----------------------------
- ACK after successful routing — including business failures, which are
  outcomes, not delivery errors.
- TERM (no redelivery) for messages that can never succeed: unparseable
  subject, invalid JSON, missing/invalid outcome, non-object result.
- NAK with a delay on unexpected errors (e.g. database unavailable), bounded by
  the consumer's max_deliver. Duplicate redeliveries are harmless: the
  orchestrator's SELECT FOR UPDATE guard turns them into no-ops.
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
from sqlalchemy import select

from .core.models import SagaState
from .orchestrator import COMPENSATE, FORWARD, SagaOrchestrator

logger = logging.getLogger(__name__)


class _MalformedMessage(Exception):
    """A message that redelivery can never fix — terminated, not retried."""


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

        await listener.subscribe_all()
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
        max_deliver: int = 10,
        nak_delay_seconds: float = 2.0,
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
            response subjects: "{subject}.response.>"
        ack_wait_seconds:
            How long JetStream waits before re-delivering an un-ACK'd message.
            Must be longer than the expected database transaction time. Default: 30s.
        max_deliver:
            Maximum delivery attempts per message before JetStream gives up
            (a MAX_DELIVERIES advisory is emitted). Bounds retries of a message
            that keeps failing. Default: 10. Use -1 for unlimited.
        nak_delay_seconds:
            Delay before JetStream redelivers a message NAK'd after an
            unexpected error. Default: 2s.
        """
        self._js = js
        self._orchestrator = orchestrator
        self._stream_name = stream_name
        self._ack_wait_seconds = ack_wait_seconds
        self._max_deliver = max_deliver
        self._nak_delay_seconds = nak_delay_seconds
        self._subscriptions: list[Any] = []
        self._stop_event = asyncio.Event()

    # ── Subscription management ───────────────────────────────────────────────

    def _subject_directions(self) -> dict[str, set[str]]:
        """Map every action/compensation subject to the direction(s) it serves."""
        directions: dict[str, set[str]] = {}
        for saga_cls in self._orchestrator.registered_sagas():
            for step in saga_cls.steps():
                directions.setdefault(step.action_subject, set()).add(FORWARD)
                directions.setdefault(step.compensation_subject, set()).add(COMPENSATE)
        return directions

    async def subscribe_all(self) -> None:
        """
        Create JetStream push subscriptions for all registered saga types.

        One subscription is created per unique action_subject and
        compensation_subject across all registered sagas, filtering on
        "{subject}.response.>" within the configured stream.

        Call this once after creating the listener and before run_forever().
        """
        for subject, directions in sorted(self._subject_directions().items()):
            direction: str | None
            if len(directions) == 1:
                direction = next(iter(directions))
            else:
                direction = None
                logger.warning(
                    "Subject %r is used both as an action and as a compensation "
                    "subject. Responses on it are routed by the saga's current "
                    "status, which cannot tell a late forward response from a "
                    "compensation response. Use distinct subjects.",
                    subject,
                )

            filter_subject = f"{subject}.response.>"
            durable_name = _durable_name(subject)
            sub = await self._js.subscribe(
                filter_subject,
                stream=self._stream_name,
                durable=durable_name,
                config=ConsumerConfig(
                    deliver_policy=DeliverPolicy.ALL,
                    ack_wait=self._ack_wait_seconds,
                    max_deliver=self._max_deliver,
                ),
                cb=self._make_handler(subject, direction),
                manual_ack=True,
            )
            self._subscriptions.append(sub)
            logger.info(
                "Subscribed: subject=%r durable=%r stream=%r direction=%s",
                filter_subject,
                durable_name,
                self._stream_name,
                direction or "ambiguous",
            )

    def _make_handler(
        self, base_subject: str, direction: str | None
    ) -> Callable[[Msg], Coroutine[Any, Any, None]]:
        """Build a message handler coroutine bound to a base subject and direction."""

        async def handler(msg: Msg) -> None:
            await self._handle_message(msg, base_subject, direction)

        return handler

    async def _handle_message(
        self,
        msg: Msg,
        base_subject: str,
        direction: str | None,
    ) -> None:
        """
        Parse a response message and route it to the orchestrator.

        Subject format:  {base_subject}.response.{saga_id}.{step_index}
        Payload format:  {"outcome": "success"|"failure", "result": {...}|"error": "..."}

        direction is FORWARD or COMPENSATE when the subject determines it, or
        None when the subject is ambiguous (status-based fallback).
        """
        try:
            saga_id, step_index, outcome, body = _parse_message(msg, base_subject)

            if direction is None:
                direction = await self._direction_from_status(saga_id)
                if direction is None:
                    logger.warning(
                        "Response for saga_id=%s on ambiguous subject %r while the "
                        "saga is not active — discarding.",
                        saga_id,
                        msg.subject,
                    )
                    await msg.ack()
                    return

            await self._route(saga_id, step_index, direction, outcome, body)
            await msg.ack()

        except _MalformedMessage as exc:
            logger.error("Malformed response on %r: %s — terminating.", msg.subject, exc)
            await msg.term()

        except Exception as exc:
            attempt = _delivery_attempt(msg)
            logger.exception(
                "Unexpected error handling message on subject %r (delivery %s/%s): %s — NAK.",
                msg.subject,
                attempt if attempt is not None else "?",
                self._max_deliver,
                exc,
            )
            await msg.nak(delay=self._nak_delay_seconds)

    async def _route(
        self,
        saga_id: uuid.UUID,
        step_index: int,
        direction: str,
        outcome: str,
        body: dict[str, Any],
    ) -> None:
        """Dispatch a parsed response to the orchestrator handler for its direction."""
        orch = self._orchestrator
        if outcome == "success":
            if direction == FORWARD:
                await orch.on_step_success(saga_id, step_index, body.get("result") or {})
            else:
                await orch.on_compensation_success(saga_id, step_index)
        else:
            error = str(body.get("error", "unknown error"))
            if direction == FORWARD:
                await orch.on_step_failure(saga_id, step_index, error)
            else:
                await orch.on_compensation_failure(saga_id, step_index, error)

    async def _direction_from_status(self, saga_id: uuid.UUID) -> str | None:
        """
        Fallback for ambiguous subjects: infer the direction from saga status.

        Read-only, unlocked: the orchestrator's SELECT FOR UPDATE guard is what
        provides concurrency safety.
        """
        async with self._orchestrator.session_factory() as session:
            status = await session.scalar(
                select(SagaState.status).where(SagaState.id == saga_id)
            )
        if status == "running":
            return FORWARD
        if status == "compensating":
            return COMPENSATE
        return None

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
        **kwargs: Any,
    ) -> "SagaListener":
        """Convenience constructor from a connected NatsClient."""
        return cls(js=nc.jetstream(), orchestrator=orchestrator, stream_name=stream_name, **kwargs)


# ── Helpers ──────────────────────────────────────────────────────────────────


def _durable_name(subject: str) -> str:
    """
    Derive a JetStream durable consumer name from a subject.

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

    Expected format, exactly: {base_subject}.response.{saga_id}.{step_index}
    Returns None if the subject does not match the expected pattern.
    """
    prefix = f"{base_subject}.response."
    if not full_subject.startswith(prefix):
        return None

    parts = full_subject[len(prefix):].split(".")
    if len(parts) != 2:
        return None

    try:
        saga_id = uuid.UUID(parts[0])
        step_index = int(parts[1])
    except ValueError:
        return None
    if step_index < 0:
        return None
    return saga_id, step_index


def _parse_message(
    msg: Msg, base_subject: str
) -> tuple[uuid.UUID, int, str, dict[str, Any]]:
    """
    Validate a response message. Raises _MalformedMessage if it can never be processed.

    Returns (saga_id, step_index, outcome, body).
    """
    parsed = _parse_subject(msg.subject, base_subject)
    if parsed is None:
        raise _MalformedMessage(
            f"subject does not match '{base_subject}.response.<saga_id>.<step_index>'"
        )
    saga_id, step_index = parsed

    try:
        body = json.loads(msg.data)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise _MalformedMessage(f"invalid JSON body: {exc}") from None
    if not isinstance(body, dict):
        raise _MalformedMessage(f"body must be a JSON object, got {type(body).__name__}")

    outcome = body.get("outcome")
    if outcome not in ("success", "failure"):
        raise _MalformedMessage(f"outcome must be 'success' or 'failure', got {outcome!r}")

    result = body.get("result")
    if result is not None and not isinstance(result, dict):
        raise _MalformedMessage(f"result must be a JSON object, got {type(result).__name__}")

    return saga_id, step_index, outcome, body


def _delivery_attempt(msg: Msg) -> int | None:
    """JetStream delivery count of this message, if available."""
    try:
        return int(msg.metadata.num_delivered)
    except Exception:
        return None
