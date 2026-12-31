"""
Integration test fixtures — real Postgres and NATS JetStream via testcontainers.

No mocks are used for the saga state-machine logic. Every test exercises the
full stack: SQLAlchemy → Postgres, nats-outbox outbox_transaction, NATS JetStream.

Session-scoped containers: containers start once per pytest session and are
shared across all tests. This keeps total test time acceptable while still
testing against real infrastructure.

NATS JetStream stream "SAGA_RESPONSES" is created once and covers all response
subjects used in tests: "*.response.>"
"""

import asyncio
import uuid
from collections.abc import AsyncGenerator, Callable
from typing import Any

import nats
import pytest
import pytest_asyncio
from nats_outbox.core.models import create_tables as create_outbox_tables
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

try:  # recent testcontainers moved community modules here
    from testcontainers.community.postgres import PostgresContainer
except ImportError:  # pragma: no cover - older testcontainers
    from testcontainers.postgres import PostgresContainer

from natsaga.core.models import create_tables as create_saga_tables
from natsaga.core.saga import Saga
from natsaga.core.step import Step
from natsaga.listener import SagaListener
from natsaga.orchestrator import SagaOrchestrator

# ── Constants ─────────────────────────────────────────────────────────────────

NATS_URL = "nats://localhost:4222"
SAGA_RESPONSE_STREAM = "SAGA_RESPONSES"
SAGA_RESPONSE_SUBJECTS = [
    "payment.reserve.response.>",
    "payment.release.response.>",
    "inventory.reserve.response.>",
    "inventory.release.response.>",
    "shipping.schedule.response.>",
    "shipping.cancel.response.>",
    "payment.reserve.timeout_test.response.>",
    "payment.release.timeout_test.response.>",
    "inventory.reserve.timeout_test.response.>",
    "inventory.release.timeout_test.response.>",
    "payment.reserve.compfail.response.>",
    "payment.release.compfail.response.>",
    "inventory.reserve.compfail.response.>",
    "inventory.release.compfail.response.>",
]

SAGA_ACTIONS_STREAM = "SAGA_ACTIONS"
SAGA_ACTIONS_SUBJECTS = [
    "payment.reserve",
    "payment.release",
    "inventory.reserve",
    "inventory.release",
    "shipping.schedule",
    "shipping.cancel",
    "payment.reserve.timeout_test",
    "payment.release.timeout_test",
    "inventory.reserve.timeout_test",
    "inventory.release.timeout_test",
    "payment.reserve.compfail",
    "payment.release.compfail",
    "inventory.reserve.compfail",
    "inventory.release.compfail",
]

# ── Postgres container ────────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def postgres_container() -> Any:
    """Start a real PostgreSQL container for the entire test session."""
    with PostgresContainer("postgres:16-alpine") as pg:
        yield pg


@pytest.fixture(scope="session")
def db_url(postgres_container: Any) -> str:
    """SQLAlchemy asyncpg URL derived from the container."""
    host = postgres_container.get_container_host_ip()
    port = postgres_container.get_exposed_port(5432)
    user = postgres_container.username
    password = postgres_container.password
    db = postgres_container.dbname
    return f"postgresql+asyncpg://{user}:{password}@{host}:{port}/{db}"


@pytest.fixture(scope="session")
def engine(db_url: str) -> Any:
    """Session-scoped SQLAlchemy async engine."""
    return create_async_engine(db_url, echo=False)


@pytest_asyncio.fixture(scope="session")
async def tables(engine: Any) -> None:
    """Create all tables once per session."""
    await create_outbox_tables(engine)
    await create_saga_tables(engine)


@pytest.fixture(scope="session")
def session_factory(engine: Any, tables: None) -> async_sessionmaker[AsyncSession]:
    """Session factory shared across all tests."""
    return async_sessionmaker(engine, expire_on_commit=False)


@pytest_asyncio.fixture(autouse=True)
async def clean_db(request: pytest.FixtureRequest) -> AsyncGenerator[None, None]:
    """
    Truncate tables after each integration test to ensure strict isolation.

    Unit tests (not marked `integration`) skip this entirely, so they run
    without Docker.
    """
    if request.node.get_closest_marker("integration") is None:
        yield
        return
    engine = request.getfixturevalue("engine")
    yield
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE saga_state RESTART IDENTITY CASCADE"))
        await conn.execute(text("TRUNCATE saga_step_log RESTART IDENTITY CASCADE"))
        await conn.execute(text("TRUNCATE outbox_events RESTART IDENTITY CASCADE"))
        await conn.execute(text("TRUNCATE inbox_events RESTART IDENTITY CASCADE"))


# ── NATS container ────────────────────────────────────────────────────────────
# testcontainers does not have a built-in NATS container, so we use the
# generic DockerContainer with the nats:2-alpine image and JetStream enabled.


@pytest.fixture(scope="session")
def nats_container() -> Any:
    """Start a real NATS JetStream container for the entire test session."""
    from testcontainers.core.container import DockerContainer

    container = (
        DockerContainer("nats:2-alpine")
        .with_command("-js")  # enable JetStream
        .with_exposed_ports(4222)
    )
    with container:
        yield container


@pytest.fixture(scope="session")
def nats_url(nats_container: Any) -> str:
    """NATS URL derived from the container."""
    host = nats_container.get_container_host_ip()
    port = nats_container.get_exposed_port(4222)
    return f"nats://{host}:{port}"


@pytest_asyncio.fixture(scope="session")
async def nats_client(nats_url: str) -> AsyncGenerator[Any, None]:
    """Connected NATS client, session-scoped."""
    nc = await nats.connect(nats_url)
    yield nc
    await nc.close()


@pytest_asyncio.fixture(scope="session")
async def jetstream(nats_client: Any) -> Any:
    """JetStream context with SAGA_RESPONSES stream created once."""
    js = nats_client.jetstream()
    try:
        await js.stream_info(SAGA_RESPONSE_STREAM)
    except Exception:
        from nats.js.api import StreamConfig

        await js.add_stream(
            StreamConfig(
                name=SAGA_RESPONSE_STREAM,
                subjects=SAGA_RESPONSE_SUBJECTS,
                max_msgs=100_000,
                duplicate_window=120.0,  # 2 minutes in seconds (nats-py converts to ns)
            )
        )

    try:
        await js.stream_info(SAGA_ACTIONS_STREAM)
    except Exception:
        from nats.js.api import StreamConfig

        await js.add_stream(
            StreamConfig(
                name=SAGA_ACTIONS_STREAM,
                subjects=SAGA_ACTIONS_SUBJECTS,
                max_msgs=100_000,
                duplicate_window=120.0,
            )
        )
    return js


# ── Saga fixtures ─────────────────────────────────────────────────────────────


class ThreeStepSaga(Saga):
    """
    Test saga with 3 sequential steps.

    Steps: reserve_payment → reserve_inventory → schedule_shipping
    Each step has a short timeout suitable for test environments.
    """

    saga_type = "three_step_test"

    @classmethod
    def steps(cls) -> list[Step]:
        return [
            Step(
                name="reserve_payment",
                action_subject="payment.reserve",
                compensation_subject="payment.release",
                timeout_seconds=5,
            ),
            Step(
                name="reserve_inventory",
                action_subject="inventory.reserve",
                compensation_subject="inventory.release",
                timeout_seconds=5,
            ),
            Step(
                name="schedule_shipping",
                action_subject="shipping.schedule",
                compensation_subject="shipping.cancel",
                timeout_seconds=5,
            ),
        ]


@pytest.fixture
def orchestrator(session_factory: async_sessionmaker[AsyncSession]) -> SagaOrchestrator:
    """Fresh orchestrator per test, with ThreeStepSaga registered."""
    orch = SagaOrchestrator(session_factory)
    orch.register(ThreeStepSaga)
    return orch


# ── NATS relay fixture ────────────────────────────────────────────────────────
# The outbox relay publishes events from outbox_events to NATS.
# In integration tests, we run a minimal relay in the background.


@pytest_asyncio.fixture
async def running_relay(
    session_factory: async_sessionmaker[AsyncSession],
    nats_client: Any,
    jetstream: Any,
) -> AsyncGenerator[None, None]:
    """
    Run a minimal outbox relay in the background for the duration of a test.

    The relay picks up outbox_events rows written by outbox_transaction() and
    publishes them to NATS. Without the relay, saga commands would be committed
    to outbox_events but never delivered to NATS — the saga would appear stuck.
    """
    from nats_outbox.publishers.nats_publisher import NatsPublisher
    from nats_outbox.relay.polling import PollingRelay
    from nats_outbox.settings import OutboxSettings

    publisher = NatsPublisher(jetstream, publish_timeout=5.0)
    # Build a minimal OutboxSettings without full env var parsing.
    settings = OutboxSettings.model_construct(
        database_url="postgresql+asyncpg://x",  # not used by relay directly
        nats_url="nats://localhost",
        polling_interval=0.1,
        batch_size=50,
        max_retries=3,
        retention_days=7,
        jetstream_dedup_window=120,
        metrics_port=0,
    )
    relay = PollingRelay(session_factory, publisher, settings)
    task = asyncio.create_task(relay.start())
    yield
    await relay.stop()
    task.cancel()
    import contextlib
    with contextlib.suppress(asyncio.CancelledError):
        await task


@pytest_asyncio.fixture
async def listener_factory(
    jetstream: Any,
) -> AsyncGenerator[Callable[[SagaOrchestrator], SagaListener], None]:
    """
    Fixture that provides a factory to create SagaListeners.
    Guarantees cleanup of all created listeners after the test to avoid
    'consumer already bound' errors in subsequent tests.
    """
    listeners: list[SagaListener] = []

    def factory(orchestrator: SagaOrchestrator) -> SagaListener:
        listener = SagaListener(
            js=jetstream,
            orchestrator=orchestrator,
            stream_name="SAGA_RESPONSES",
        )
        listeners.append(listener)
        return listener

    yield factory

    for listener in listeners:
        await listener.stop()


# ── Helper: publish a saga response directly to NATS ─────────────────────────


async def publish_response(
    nats_client: Any,
    action_subject: str,
    saga_id: uuid.UUID,
    step_index: int,
    outcome: str,
    payload: dict[str, Any] | None = None,
) -> None:
    """
    Publish a saga step response directly to NATS, simulating a microservice reply.

    Subject: {action_subject}.response.{saga_id}.{step_index}
    Payload: {"outcome": "success"|"failure", "result": {...}|"error": "..."}
    """
    import json

    subject = f"{action_subject}.response.{saga_id}.{step_index}"
    body = {"outcome": outcome, **(payload or {})}
    await nats_client.publish(subject, json.dumps(body).encode())


# ── Helper: wait for a saga to reach a state ─────────────────────────────────


async def wait_for_saga(
    session_factory: async_sessionmaker[AsyncSession],
    saga_id: uuid.UUID,
    *,
    status: str,
    current_step: int | None = None,
    timeout: float = 10.0,
) -> Any:
    """
    Poll saga_state until the saga has `status` (and `current_step`, if given).

    Replaces fixed sleeps: returns as soon as the state is reached, and fails
    with the last observed state after `timeout` seconds.
    """
    from natsaga.core.models import SagaState

    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        async with session_factory() as session:
            state = await session.get(SagaState, saga_id)
        if (
            state is not None
            and state.status == status
            and (current_step is None or state.current_step == current_step)
        ):
            return state
        if loop.time() > deadline:
            raise AssertionError(
                f"saga {saga_id} did not reach status={status!r} "
                f"current_step={current_step} within {timeout}s; last state: {state!r}"
            )
        await asyncio.sleep(0.05)
