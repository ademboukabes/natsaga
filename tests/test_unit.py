"""
Unit tests — no Docker required.

Covers saga/step validation, the listener's parsing and routing, the
orchestrator's registration rules and metrics emission, and the timeout
checker's loop mechanics. Saga state-machine behaviour against a real database
stays in the integration tests.
"""

import asyncio
import json
import uuid
from typing import Any

import pytest
from prometheus_client import CollectorRegistry

from natsaga.core.saga import Saga
from natsaga.core.step import Step
from natsaga.listener import SagaListener, _parse_subject
from natsaga.observability import SagaMetrics
from natsaga.orchestrator import SagaOrchestrator, _deterministic_event_id, _Transition
from natsaga.timeout_checker import TimeoutChecker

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
        self._record("comp_failure", saga_id, step_index, error, timed_out)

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
    lst = SagaListener(js=None, orchestrator=orch, stream_name="S")  # type: ignore[arg-type]
    lst._directions = orch.subject_directions()
    return lst


# ── Step & Saga validation ───────────────────────────────────────────────────


@pytest.mark.parametrize(
    "subject", ["", "a..b", ".a", "a.", "a.*", "a.>", "a b", "a.\tb"]
)
def test_step_rejects_invalid_subjects(subject: str) -> None:
    with pytest.raises(ValueError):
        Step("s", subject, "ok.release", timeout_seconds=5)
    with pytest.raises(ValueError):
        Step("s", "ok.reserve", subject, timeout_seconds=5)


def test_step_rejects_same_action_and_compensation_subject() -> None:
    with pytest.raises(ValueError, match="must differ"):
        Step("s", "a.b", "a.b", timeout_seconds=5)


def test_step_rejects_non_positive_timeout() -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        Step("s", "a.do", "a.undo", timeout_seconds=0)


def test_saga_rejects_subject_used_in_both_directions() -> None:
    class Crossed(Saga):
        saga_type = "crossed"

        @classmethod
        def steps(cls) -> list[Step]:
            return [
                Step("one", "x.do", "y.do", timeout_seconds=5),
                Step("two", "y.do", "z.undo", timeout_seconds=5),
            ]

    with pytest.raises(ValueError, match="both as action and compensation"):
        Crossed.validate()


def test_saga_rejects_duplicate_step_names() -> None:
    class Dup(Saga):
        saga_type = "dup"

        @classmethod
        def steps(cls) -> list[Step]:
            return [
                Step("same", "a.do", "a.undo", timeout_seconds=5),
                Step("same", "b.do", "b.undo", timeout_seconds=5),
            ]

    with pytest.raises(ValueError, match="duplicate step names"):
        Dup.validate()


def test_saga_steps_are_computed_once() -> None:
    calls = 0

    class Counting(Saga):
        saga_type = "counting"

        @classmethod
        def steps(cls) -> list[Step]:
            nonlocal calls
            calls += 1
            return [Step("only", "c.do", "c.undo", timeout_seconds=5)]

    for _ in range(5):
        Counting.step_at(0)
        Counting.num_steps()
    assert calls == 1


# ── Orchestrator registration ────────────────────────────────────────────────


def test_register_rejects_cross_saga_direction_conflict(orch: RecordingOrchestrator) -> None:
    class Opposite(Saga):
        saga_type = "opposite"

        @classmethod
        def steps(cls) -> list[Step]:
            # "pay.release" is a compensation subject in UnitSaga.
            return [Step("x", "pay.release", "pay.refund", timeout_seconds=5)]

    with pytest.raises(ValueError, match="opposite direction"):
        orch.register(Opposite)
    assert "opposite" not in {s.saga_type for s in orch.registered_sagas()}


def test_register_allows_shared_subject_in_same_direction(orch: RecordingOrchestrator) -> None:
    class Sharing(Saga):
        saga_type = "sharing"

        @classmethod
        def steps(cls) -> list[Step]:
            return [Step("x", "pay.reserve", "pay.release", timeout_seconds=5)]

    orch.register(Sharing)
    assert orch.subject_directions()["pay.reserve"] == "forward"


def test_register_rejects_duplicate_saga_type(orch: RecordingOrchestrator) -> None:
    with pytest.raises(ValueError, match="already registered"):
        orch.register(UnitSaga)


async def test_start_rejects_unregistered_saga() -> None:
    orch = SagaOrchestrator(session_factory=None)  # type: ignore[arg-type]
    with pytest.raises(KeyError, match="not registered"):
        await orch.start(UnitSaga, payload={})


# ── Subject parsing ──────────────────────────────────────────────────────────


def test_parse_subject_valid() -> None:
    sid = uuid.uuid4()
    assert _parse_subject(f"pay.reserve.response.{sid}.3") == ("pay.reserve", sid, 3)


def test_parse_subject_base_may_contain_response_token() -> None:
    sid = uuid.uuid4()
    parsed = _parse_subject(f"a.response.b.response.{sid}.0")
    assert parsed == ("a.response.b", sid, 0)


@pytest.mark.parametrize(
    "subject",
    [
        "pay.reserve.response",
        "pay.reserve.response.not-a-uuid.0",
        "pay.reserve.response.{sid}",
        "pay.reserve.response.{sid}.x",
        "pay.reserve.response.{sid}.-1",
        "pay.reserve.response.{sid}.0.extra",
        "response.{sid}.0",
    ],
)
def test_parse_subject_rejects_malformed(subject: str) -> None:
    assert _parse_subject(subject.format(sid=uuid.uuid4())) is None


# ── Routing ──────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("base", "outcome", "expected"),
    [
        ("pay.reserve", "success", "step_success"),
        ("pay.reserve", "failure", "step_failure"),
        ("pay.release", "success", "comp_success"),
        ("pay.release", "failure", "comp_failure"),
    ],
)
async def test_routing_follows_subject_direction(
    listener: SagaListener,
    orch: RecordingOrchestrator,
    base: str,
    outcome: str,
    expected: str,
) -> None:
    sid = uuid.uuid4()
    msg = FakeMsg(f"{base}.response.{sid}.0", _body(outcome=outcome, error="boom"))
    await listener._handle_message(msg)  # type: ignore[arg-type]
    assert msg.settled == "ack"
    assert orch.calls[0][:3] == (expected, sid, 0)


async def test_forward_response_never_routed_as_compensation(
    listener: SagaListener, orch: RecordingOrchestrator
) -> None:
    """
    Regression: a late/redelivered forward success for step 0 must reach
    on_step_success (whose guard rejects it once the saga is compensating),
    never on_compensation_success.
    """
    sid = uuid.uuid4()
    msg = FakeMsg(f"pay.reserve.response.{sid}.0", _body(outcome="success"))
    await listener._handle_message(msg)  # type: ignore[arg-type]
    assert [c[0] for c in orch.calls] == ["step_success"]


async def test_missing_result_defaults_to_empty_dict(
    listener: SagaListener, orch: RecordingOrchestrator
) -> None:
    sid = uuid.uuid4()
    msg = FakeMsg(f"pay.reserve.response.{sid}.0", _body(outcome="success", result=None))
    await listener._handle_message(msg)  # type: ignore[arg-type]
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
    await listener._handle_message(msg)  # type: ignore[arg-type]
    assert msg.settled == "term"
    assert orch.calls == []


@pytest.mark.parametrize(
    "subject",
    ["pay.reserve.response.garbage", f"unknown.subject.response.{uuid.uuid4()}.0"],
)
async def test_unroutable_subject_is_terminated(listener: SagaListener, subject: str) -> None:
    msg = FakeMsg(subject, _body(outcome="success"))
    await listener._handle_message(msg)  # type: ignore[arg-type]
    assert msg.settled == "term"


async def test_unexpected_error_is_nakked(
    listener: SagaListener, orch: RecordingOrchestrator
) -> None:
    orch.fail_with = RuntimeError("database unavailable")
    msg = FakeMsg(f"pay.reserve.response.{uuid.uuid4()}.0", _body(outcome="success"))
    await listener._handle_message(msg)  # type: ignore[arg-type]
    assert msg.settled == "nak"


async def test_listener_start_requires_registered_saga() -> None:
    lst = SagaListener(
        js=None,  # type: ignore[arg-type]
        orchestrator=SagaOrchestrator(session_factory=None),  # type: ignore[arg-type]
        stream_name="S",
    )
    with pytest.raises(RuntimeError, match="No saga registered"):
        await lst.start()


# ── Metrics ──────────────────────────────────────────────────────────────────


def test_emit_records_terminal_counters_and_duration() -> None:
    registry = CollectorRegistry()
    orch = SagaOrchestrator(
        session_factory=None,  # type: ignore[arg-type]
        metrics=SagaMetrics(registry=registry),
    )

    orch._emit(_Transition("t", "s1", "forward", 1.5))
    orch._emit(_Transition("t", "s2", "forward", 0.5, "completed"))
    orch._emit(_Transition("t", "s1", "compensate", None, "compensation_failed"))

    def value(name: str, **labels: str) -> float | None:
        return registry.get_sample_value(name, labels)

    assert value("saga_completed_total", saga_type="t") == 1
    assert value("saga_compensation_failed_total", saga_type="t") == 1
    assert value("saga_failed_total", saga_type="t") is None
    hist = "saga_step_duration_seconds_count"
    assert value(hist, saga_type="t", step_name="s1", direction="forward") == 1
    assert value(hist, saga_type="t", step_name="s1", direction="compensate") is None


def test_emit_without_metrics_is_noop() -> None:
    orch = SagaOrchestrator(session_factory=None)  # type: ignore[arg-type]
    orch._emit(_Transition("t", "s", "forward", 1.0, "completed"))


# ── TimeoutChecker loop ──────────────────────────────────────────────────────


class _StubChecker(TimeoutChecker):
    """TimeoutChecker with the database replaced by canned batches."""

    def __init__(self, batches: list[list[Any]], *, fail: bool = False) -> None:
        super().__init__(None, RecordingOrchestrator(), poll_interval_seconds=1.0)  # type: ignore[arg-type]
        self._batches = batches
        self._fail = fail
        self.fetches = 0

    async def _fetch_expired(self) -> list[Any]:
        self.fetches += 1
        return self._batches.pop(0) if self._batches else []

    async def _handle_timeout(self, *row: Any) -> bool:
        return not self._fail


def _rows(n: int) -> list[Any]:
    return [(uuid.uuid4(), 0, "running", "t", 1.0) for _ in range(n)]


async def test_checker_drains_full_batches_without_waiting() -> None:
    from natsaga.timeout_checker import _POLL_BATCH_SIZE

    checker = _StubChecker([_rows(_POLL_BATCH_SIZE), _rows(_POLL_BATCH_SIZE), _rows(1)])
    await checker.start()
    await asyncio.sleep(0.2)  # far below poll_interval (1s)
    await checker.stop()
    assert checker.fetches == 3


async def test_checker_waits_after_failed_batch() -> None:
    from natsaga.timeout_checker import _POLL_BATCH_SIZE

    checker = _StubChecker([_rows(_POLL_BATCH_SIZE)] * 5, fail=True)
    await checker.start()
    await asyncio.sleep(0.2)
    await checker.stop()
    assert checker.fetches == 1, "a failing full batch must not spin the loop"


async def test_checker_does_not_leak_waiter_tasks() -> None:
    checker = _StubChecker([])
    checker._poll_interval = 0.01  # bypass the >= 1s constructor check for speed
    await checker.start()
    await asyncio.sleep(0.3)
    waiters = [t for t in asyncio.all_tasks() if "Event.wait" in repr(t.get_coro())]
    await checker.stop()
    assert len(waiters) <= 1, f"{len(waiters)} leaked Event.wait tasks after ~30 ticks"


# ── Event ids ────────────────────────────────────────────────────────────────


def test_event_id_attempt_zero_is_stable_across_versions() -> None:
    sid = uuid.UUID("00000000-0000-0000-0000-000000000001")
    # Same name as before attempts existed: in-flight commands keep their id.
    expected = uuid.uuid5(uuid.NAMESPACE_URL, f"{sid}:0:compensate")
    assert _deterministic_event_id(sid, 0, "compensate") == expected
    assert _deterministic_event_id(sid, 0, "compensate", 0) == expected


def test_event_id_differs_per_retry_attempt() -> None:
    sid = uuid.uuid4()
    ids = {_deterministic_event_id(sid, 0, "compensate", n) for n in range(4)}
    assert len(ids) == 4


# ── CLI argument handling (no database) ──────────────────────────────────────


@pytest.mark.parametrize("path", ["nocolon", ":attr", "module:", "a:b:c"])
def test_cli_rejects_malformed_app_path(path: str) -> None:
    import typer

    from natsaga.cli import load_orchestrator

    with pytest.raises(typer.Exit):
        load_orchestrator(path)


def test_cli_rejects_non_orchestrator_attribute() -> None:
    import typer

    from natsaga.cli import load_orchestrator

    with pytest.raises(typer.Exit):
        load_orchestrator("json:dumps")
