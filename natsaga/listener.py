"""
SagaListener — NATS JetStream consumer for saga step responses.

Responsibilities
----------------
Consumes the response subjects of every registered saga and routes each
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

The direction (forward vs compensate) is derived from the subject, never from
the saga's current status: a late or redelivered *forward* response for step N
must not be mistaken for the *compensation* response of step N once the saga
is rolling back. Registration guarantees each subject serves one direction.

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

JetStream consumer
------------------
The listener uses a single durable **pull** consumer (default name "natsaga")
on the configured stream, filtering on "{subject}.response.>" for every
registered subject (``filter_subjects``, NATS server >= 2.10). Consequences:

- Horizontal scaling: any number of listener processes can share the same
  consumer; JetStream spreads messages across them.
- Throughput: up to ``batch_size`` messages are processed concurrently, as a
  pipeline (a finished message's slot is refilled immediately). Responses for
  the same saga are serialized by the orchestrator's row lock, so concurrency
  is safe.
- The consumer is created or updated on start, so registering a new saga type
  only requires restarting the listener.

Applications that register *different* sagas but share a stream must use
distinct ``consumer_name`` values, otherwise they overwrite each other's
filter subjects.

Delivery and poison messages
-----------------------------
- ACK after successful routing — including business failures, which are
  outcomes, not delivery errors.
- TERM (no redelivery) for messages that can never succeed: unparseable
  subject, unknown subject, invalid JSON, missing/invalid outcome, non-object
  result.
- NAK with a delay on unexpected errors (e.g. database unavailable), bounded by
  the consumer's max_deliver. Duplicate redeliveries are harmless: the
  orchestrator's SELECT FOR UPDATE guard turns them into no-ops.
"""

import asyncio
import contextlib
import json
import logging
import uuid
from typing import Any

import nats.errors
from nats.aio.client import Client as NatsClient
from nats.aio.msg import Msg
from nats.js import JetStreamContext
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

from .orchestrator import FORWARD, SagaOrchestrator

logger = logging.getLogger(__name__)

_RESPONSE_TOKEN = "response"


class _MalformedMessage(Exception):
    """A message that redelivery can never fix — terminated, not retried."""


class SagaListener:
    """
    JetStream pull consumer that routes saga step responses to the orchestrator.

    Usage::

        nc = await nats.connect("nats://localhost:4222")
        listener = SagaListener(nc.jetstream(), orchestrator, stream_name="SAGA_RESPONSES")

        await listener.start()      # create/update the consumer, begin consuming
        ...
        await listener.stop()       # finish in-flight messages, then stop

    Or, as the main coroutine of a worker process::

        await listener.run_forever()   # returns after stop() is called
    """

    def __init__(
        self,
        js: JetStreamContext,
        orchestrator: SagaOrchestrator,
        stream_name: str,
        *,
        consumer_name: str = "natsaga",
        ack_wait_seconds: float = 30.0,
        max_deliver: int = 10,
        nak_delay_seconds: float = 2.0,
        batch_size: int = 32,
        fetch_timeout_seconds: float = 5.0,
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
        consumer_name:
            Durable consumer name. Every listener process of one application
            uses the same name; different applications sharing a stream need
            different names. Default: "natsaga".
        ack_wait_seconds:
            How long JetStream waits before re-delivering an un-ACK'd message.
            Must be longer than processing one message, including waiting for
            a database connection. Default: 30s.
        max_deliver:
            Maximum delivery attempts per message before JetStream gives up
            (a MAX_DELIVERIES advisory is emitted). Default: 10. -1 = unlimited.
        nak_delay_seconds:
            Delay before redelivery of a message NAK'd after an unexpected error.
        batch_size:
            Maximum messages processed concurrently by this listener. Keep it at
            or below the database pool size. Default: 32.
        fetch_timeout_seconds:
            How long one fetch request waits for messages. Default: 5s.
        """
        if batch_size < 1:
            raise ValueError(f"batch_size must be >= 1, got {batch_size}.")
        self._js = js
        self._orchestrator = orchestrator
        self._stream_name = stream_name
        self._consumer_name = consumer_name
        self._ack_wait_seconds = ack_wait_seconds
        self._max_deliver = max_deliver
        self._nak_delay_seconds = nak_delay_seconds
        self._batch_size = batch_size
        self._fetch_timeout = fetch_timeout_seconds

        self._directions: dict[str, str] = {}
        self._psub: Any = None
        self._task: asyncio.Task[None] | None = None
        self._inflight: set[asyncio.Task[None]] = set()
        self._stop_event = asyncio.Event()

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """
        Create or update the durable pull consumer and start consuming in the
        background. Returns immediately. Call stop() to shut down.
        """
        if self._task is not None and not self._task.done():
            raise RuntimeError("SagaListener is already running.")

        self._directions = self._orchestrator.subject_directions()
        if not self._directions:
            raise RuntimeError(
                "No saga registered on the orchestrator — nothing to listen to. "
                "Call orchestrator.register(YourSaga) first."
            )
        filter_subjects = sorted(f"{s}.{_RESPONSE_TOKEN}.>" for s in self._directions)

        await self._js.add_consumer(
            self._stream_name,
            ConsumerConfig(
                name=self._consumer_name,
                durable_name=self._consumer_name,
                deliver_policy=DeliverPolicy.ALL,
                ack_policy=AckPolicy.EXPLICIT,
                ack_wait=self._ack_wait_seconds,
                max_deliver=self._max_deliver,
                filter_subjects=filter_subjects,
            ),
        )
        self._psub = await self._js.pull_subscribe_bind(
            consumer=self._consumer_name, stream=self._stream_name
        )
        self._stop_event.clear()
        self._task = asyncio.create_task(self._loop(), name="natsaga-listener")
        logger.info(
            "SagaListener started: stream=%r consumer=%r subjects=%d batch_size=%d",
            self._stream_name,
            self._consumer_name,
            len(filter_subjects),
            self._batch_size,
        )

    async def subscribe_all(self) -> None:
        """Backward-compatible alias of start()."""
        await self.start()

    async def run_forever(self) -> None:
        """Start (if needed) and block until stop() is called."""
        if self._task is None:
            await self.start()
        await self._stop_event.wait()

    async def stop(self) -> None:
        """
        Stop consuming. Messages already being processed are allowed to finish,
        so they are acknowledged instead of waiting for redelivery.
        Safe to call multiple times.
        """
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        if self._inflight:
            await asyncio.gather(*self._inflight, return_exceptions=True)
        if self._psub is not None:
            with contextlib.suppress(Exception):
                await self._psub.unsubscribe()
            self._psub = None
        logger.info("SagaListener stopped.")

    @classmethod
    async def from_nats_client(
        cls,
        nc: NatsClient,
        orchestrator: SagaOrchestrator,
        stream_name: str,
        **kwargs: Any,
    ) -> "SagaListener":
        """Convenience constructor from a connected NatsClient."""
        return cls(nc.jetstream(), orchestrator, stream_name, **kwargs)

    # ── Consume loop ──────────────────────────────────────────────────────────

    async def _loop(self) -> None:
        """
        Keep up to batch_size messages in flight until stopped.

        A pipeline, not a batch barrier: as soon as one message is settled its
        slot is refilled by the next fetch, so one slow message never holds up
        the others.
        """
        while not self._stop_event.is_set():
            free = self._batch_size - len(self._inflight)
            if free <= 0:
                await asyncio.wait(self._inflight, return_when=asyncio.FIRST_COMPLETED)
                continue
            try:
                msgs = await self._psub.fetch(free, timeout=self._fetch_timeout)
            except nats.errors.TimeoutError:
                continue  # no messages within fetch_timeout — poll again
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("SagaListener fetch failed: %s — retrying in 1s.", exc)
                await asyncio.sleep(1.0)
                continue

            for msg in msgs:
                # Separate tasks: stop() cancelling this loop never interrupts a
                # message mid-transaction; stop() waits for them instead.
                task = asyncio.create_task(self._handle_message(msg))
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)

    async def _handle_message(self, msg: Msg) -> None:
        """
        Parse a response message, route it to the orchestrator, and settle it
        (ACK on success, TERM if malformed, NAK with delay on unexpected errors).
        Never raises.
        """
        try:
            saga_id, step_index, direction, outcome, body = _parse_message(
                msg, self._directions
            )
            await self._route(saga_id, step_index, direction, outcome, body)
            await msg.ack()

        except _MalformedMessage as exc:
            logger.error("Malformed response on %r: %s — terminating.", msg.subject, exc)
            await _settle(msg.term())

        except Exception as exc:
            attempt = _delivery_attempt(msg)
            logger.exception(
                "Unexpected error handling message on subject %r (delivery %s/%s): %s — NAK.",
                msg.subject,
                attempt if attempt is not None else "?",
                self._max_deliver,
                exc,
            )
            await _settle(msg.nak(delay=self._nak_delay_seconds))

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


# ── Helpers ──────────────────────────────────────────────────────────────────


def _parse_subject(full_subject: str) -> tuple[str, uuid.UUID, int] | None:
    """
    Split a response subject into (base_subject, saga_id, step_index).

    Expected format, exactly: {base_subject}.response.{saga_id}.{step_index}
    Returns None if the subject does not match.
    """
    tokens = full_subject.split(".")
    if len(tokens) < 4 or tokens[-3] != _RESPONSE_TOKEN:
        return None
    try:
        saga_id = uuid.UUID(tokens[-2])
        step_index = int(tokens[-1])
    except ValueError:
        return None
    if step_index < 0:
        return None
    return ".".join(tokens[:-3]), saga_id, step_index


def _parse_message(
    msg: Msg, directions: dict[str, str]
) -> tuple[uuid.UUID, int, str, str, dict[str, Any]]:
    """
    Validate a response message. Raises _MalformedMessage if it can never be processed.

    Returns (saga_id, step_index, direction, outcome, body).
    """
    parsed = _parse_subject(msg.subject)
    if parsed is None:
        raise _MalformedMessage(
            "subject does not match '<subject>.response.<saga_id>.<step_index>'"
        )
    base_subject, saga_id, step_index = parsed

    direction = directions.get(base_subject)
    if direction is None:
        raise _MalformedMessage(f"no registered step uses subject {base_subject!r}")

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

    return saga_id, step_index, direction, outcome, body


async def _settle(action: Any) -> None:
    """Await a term()/nak() call, logging instead of raising if it fails."""
    try:
        await action
    except Exception as exc:
        logger.warning("Failed to settle message: %s", exc)


def _delivery_attempt(msg: Msg) -> int | None:
    """JetStream delivery count of this message, if available."""
    try:
        return int(msg.metadata.num_delivered)
    except Exception:
        return None
