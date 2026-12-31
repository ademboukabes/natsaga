"""
The application side of the example: one saga definition and the orchestrator.

The workers are pointed at this module, e.g.:

    natsaga listener start --app examples.order_saga.app:orchestrator --nats-url nats://localhost:54222
"""

import os

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from natsaga.core.saga import Saga
from natsaga.core.step import Step
from natsaga.observability import SagaMetrics
from natsaga.orchestrator import SagaOrchestrator

DATABASE_URL = os.environ.get(
    "EXAMPLE_DATABASE_URL", "postgresql+asyncpg://natsaga:natsaga@localhost:55432/natsaga"
)
NATS_URL = os.environ.get("EXAMPLE_NATS_URL", "nats://localhost:54222")

COMMAND_STREAM = "SAGA_COMMANDS"
RESPONSE_STREAM = "SAGA_RESPONSES"


class OrderSaga(Saga):
    """Charge the customer, reserve stock, schedule delivery."""

    saga_type = "order"

    @classmethod
    def steps(cls) -> list[Step]:
        return [
            Step("reserve_payment", "payment.reserve", "payment.release", timeout_seconds=30),
            Step("reserve_inventory", "inventory.reserve", "inventory.release", timeout_seconds=30),
            Step("schedule_shipping", "shipping.schedule", "shipping.cancel", timeout_seconds=30),
        ]


# Every process (API, each listener, each checker) has its own pool: the sum over
# all processes must stay below Postgres max_connections. A listener processes
# up to batch_size messages at once, so give it pool_size >= batch_size.
POOL_SIZE = int(os.environ.get("EXAMPLE_POOL_SIZE", "32"))
engine = create_async_engine(DATABASE_URL, pool_size=POOL_SIZE, max_overflow=0)
session_factory = async_sessionmaker(engine, expire_on_commit=False)

orchestrator = SagaOrchestrator(session_factory, metrics=SagaMetrics())
orchestrator.register(OrderSaga)
