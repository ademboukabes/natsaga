"""
Create the example's tables and JetStream streams (idempotent).

    python -m examples.order_saga.infra
"""

import asyncio

import nats
from nats.js import JetStreamContext
from nats.js.api import StreamConfig
from nats.js.errors import NotFoundError
from nats_outbox.core.models import create_tables as create_outbox_tables

from natsaga.core.models import create_tables as create_saga_tables

from .app import COMMAND_STREAM, NATS_URL, RESPONSE_STREAM, engine, orchestrator


async def ensure_stream(js: JetStreamContext, config: StreamConfig) -> None:
    """Create the stream, or update its subjects if it already exists."""
    try:
        await js.stream_info(config.name or "")
    except NotFoundError:
        await js.add_stream(config)
    else:
        await js.update_stream(config)


async def setup(js: JetStreamContext) -> None:
    await create_outbox_tables(engine)
    await create_saga_tables(engine)

    subjects = sorted(orchestrator.subject_directions())
    # Commands: the exact subjects the relay publishes to. Exact subjects (not
    # "payment.>") so they don't overlap with the response stream below.
    await ensure_stream(
        js,
        StreamConfig(name=COMMAND_STREAM, subjects=subjects, duplicate_window=120.0),
    )
    await ensure_stream(
        js,
        StreamConfig(
            name=RESPONSE_STREAM,
            subjects=[f"{s}.response.>" for s in subjects],
            duplicate_window=120.0,
        ),
    )


async def main() -> None:
    nc = await nats.connect(NATS_URL)
    try:
        await setup(nc.jetstream())
    finally:
        await nc.close()
        await engine.dispose()
    print("Tables and streams are ready.")


if __name__ == "__main__":
    asyncio.run(main())
