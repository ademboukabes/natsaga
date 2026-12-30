"""
Unit tests — no Docker required.

Covers the pure routing/parsing logic of SagaListener and the orchestrator's
pre-flight checks and metrics emission. Saga state-machine behaviour against a
real database stays in the integration tests.
"""

import json
import uuid
from typing import Any

import pytest
from prometheus_client import CollectorRegistry

from natsaga.core.saga import Saga
from natsaga.core.step import Step
from natsaga.listener import SagaListener, _parse_subject
from natsaga.observability import SagaMetrics
from natsaga.orchestrator import SagaOrchestrator, _Transition

# ── Fakes ─────────────────────────────────────────────────────────────────────


class FakeMsg:
    """Minimal stand-in for nats.aio.msg.Msg recording how it was settled."""

    def __init__(self, subject: str, data: bytes) -> None:
        self.subject = subject
        self.data = data
        self.settled: str | None = None

    async def ack(self) -> None:
        self.settled = "ack"

    async def nak(self, delay: float | None = None) -> None:
        self.settled = "nak"

    async def term(self) -> None:
        self.settled = "term"


class RecordingOrchestrator(SagaOrchestrator):
    """Orchestrator whose handlers only record calls (no database)."""

    def __init__(self) -> None:
        super().__init__(session_factory=None)  # type: ignore[arg-type]
        self.calls: list[tuple[Any, ...]] = []
        self.fail_with: Exception | None = None

    async def on_step_success(self, saga_id: uuid.UUID, step_index: int, result: Any) -> None:
        self._record("step_success", saga_id, step_index, result)

    async def on_step_failure(
        self, saga_id: uuid.UUID, step_index: int, error: str, *, timed_out: bool = False
    ) -> None:
        self._record("step_failure", saga_id, step_index, error)

    async def on_compensation_success(self, saga_id: uuid.UUID, step_index: int) -> None:
        self._record("comp_success", saga_id, step_index)

    async def on_compensation_failure(
        self, saga_id: uuid.UUID, step_index: int, error: str, *, timed_out: bool = False
    ) -> None:
        self._record("comp_failure", saga_id, step_index, error)

    def _record(self, *call: Any) -> None:
        if self.fail_with is not None:
            raise self.fail_with
        self.calls.append(call)


class UnitSaga(Saga):
    saga_type = "unit_test_saga"

    @classmethod
    def steps(cls) -> list[Step]:
        return [
            Step("reserve_payment", "pay.reserve", "pay.release", timeout_seconds=5),
            Step("reserve_stock", "stock.reserve", "stock.release", timeout_seconds=5),
        ]


def _body(**kwargs: Any) -> bytes:
    return json.dumps(kwargs).encode()


@pytest.fixture
def orch() -> RecordingOrchestrator:
    o = RecordingOrchestrator()
    o.register(UnitSaga)
    return o


@pytest.fixture
def listener(orch: RecordingOrchestrator) -> SagaListener:
    return SagaListener(js=None, orchestrator=orch, stream_name="S")  # type: ignore[arg-type]


# ── Subject parsing ──────────────────────────────────────────────────────────


def test_parse_subject_valid() -> None:
    sid = uuid.uuid4()
    assert _parse_subject(f"pay.reserve.response.{sid}.3", "pay.reserve") == (sid, 3)


@pytest.mark.parametrize(
    "suffix",
    ["", "not-a-uuid.0", "{sid}", "{sid}.x", "{sid}.-1", "{sid}.0.extra"],
)
def test_parse_subject_rejects_malformed(suffix: str) -> None:
    sid = uuid.uuid4()
    subject = "pay.reserve.response." + suffix.format(sid=sid)
    assert _parse_subject(subject, "pay.reserve") is None


def test_parse_subject_rejects_other_base() -> None:
    sid = uuid.uuid4()
    assert _parse_subject(f"pay.release.response.{sid}.0", "pay.reserve") is None


# ── Direction routing ────────────────────────────────────────────────────────


def test_subject_directions(listener: SagaListener) -> None:
    directions = listener._subject_directions()
    assert directions["pay.reserve"] == {"forward"}
    assert directions["pay.release"] == {"compensate"}


@pytest.mark.parametrize(
    ("base", "direction", "outcome", "expected"),
    [
        ("pay.reserve", "forward", "success", "step_success"),
        ("pay.reserve", "forward", "failure", "step_failure"),
        ("pay.release", "compensate", "success", "comp_success"),
        ("pay.release", "compensate", "failure", "comp_failure"),
    ],
)
async def test_routing_follows_subject_direction(
    listener: SagaListener,
    orch: RecordingOrchestrator,
    base: str,
    direction: str,
    outcome: str,
    expected: str,
) -> None:
    sid = uuid.uuid4()
    msg = FakeMsg(f"{base}.response.{sid}.0", _body(outcome=outcome, error="boom"))
    await listener._handle_message(msg, base, direction)  # type: ignore[arg-type]
    assert msg.settled == "ack"
    assert orch.calls[0][:3] == (expected, sid, 0)


async def test_forward_response_never_routed_as_compensation(
    listener: SagaListener, orch: RecordingOrchestrator
) -> None:
    """
    Regression: a late/redelivered forward success for step 0 must reach
    on_step_success (whose guard rejects it once the saga is compensating),
    never on_compensation_success — which would mark step 0 as rolled back
    without its compensation ever running.
    """
    sid = uuid.uuid4()
    msg = FakeMsg(f"pay.reserve.response.{sid}.0", _body(outcome="success"))
    await listener._handle_message(msg, "pay.reserve", "forward")  # type: ignore[arg-type]
    assert [c[0] for c in orch.calls] == ["step_success"]


async def test_missing_result_defaults_to_empty_dict(
    listener: SagaListener, orch: RecordingOrchestrator
) -> None:
    sid = uuid.uuid4()
    msg = FakeMsg(f"pay.reserve.response.{sid}.0", _body(outcome="success", result=None))
    await listener._handle_message(msg, "pay.reserve", "forward")  # type: ignore[arg-type]
    assert orch.calls[0] == ("step_success", sid, 0, {})


# ── Poison messages ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "data",
    [
        b"{not json",
        b"\xff\xfe",
        b"[1, 2]",
        _body(outcome="maybe"),
        _body(error="no outcome"),
        _body(outcome="success", result=[1, 2]),
    ],
)
async def test_malformed_body_is_terminated(
    listener: SagaListener, orch: RecordingOrchestrator, data: bytes
) -> None:
    msg = FakeMsg(f"pay.reserve.response.{uuid.uuid4()}.0", data)
    await listener._handle_message(msg, "pay.reserve", "forward")  # type: ignore[arg-type]
    assert msg.settled == "term"
    assert orch.calls == []


async def test_unroutable_subject_is_terminated(listener: SagaListener) -> None:
    msg = FakeMsg("pay.reserve.response.garbage", _body(outcome="success"))
    await listener._handle_message(msg, "pay.reserve", "forward")  # type: ignore[arg-type]
    assert msg.settled == "term"


async def test_unexpected_error_is_nakked(
    listener: SagaListener, orch: RecordingOrchestrator
) -> None:
    orch.fail_with = RuntimeError("database unavailable")
    msg = FakeMsg(f"pay.reserve.response.{uuid.uuid4()}.0", _body(outcome="success"))
    await listener._handle_message(msg, "pay.reserve", "forward")  # type: ignore[arg-type]
    assert msg.settled == "nak"


# ── Orchestrator pre-flight & metrics ────────────────────────────────────────


async def test_start_rejects_unregistered_saga() -> None:
    orch = SagaOrchestrator(session_factory=None)  # type: ignore[arg-type]
    with pytest.raises(KeyError, match="not registered"):
        await orch.start(UnitSaga, payload={})


def test_emit_records_terminal_counters_and_duration() -> None:
    registry = CollectorRegistry()
    metrics = SagaMetrics(registry=registry)
    orch = SagaOrchestrator(session_factory=None, metrics=metrics)  # type: ignore[arg-type]

    orch._emit(_Transition("t", "s1", "forward", 1.5))
    orch._emit(_Transition("t", "s2", "forward", 0.5, "completed"))
    orch._emit(_Transition("t", "s1", "compensate", None, "compensation_failed"))

    def value(name: str, **labels: str) -> float | None:
        return registry.get_sample_value(name, labels)

    assert value("saga_completed_total", saga_type="t") == 1
    assert value("saga_compensation_failed_total", saga_type="t") == 1
    assert value("saga_failed_total", saga_type="t") is None
    assert (
        value(
            "saga_step_duration_seconds_count",
            saga_type="t",
            step_name="s1",
            direction="forward",
        )
        == 1
    )
    # duration=None is not observed
    assert (
        value(
            "saga_step_duration_seconds_count",
            saga_type="t",
            step_name="s1",
            direction="compensate",
        )
        is None
    )


def test_emit_without_metrics_is_noop() -> None:
    orch = SagaOrchestrator(session_factory=None)  # type: ignore[arg-type]
    orch._emit(_Transition("t", "s", "forward", 1.0, "completed"))
