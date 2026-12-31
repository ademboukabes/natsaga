"""
Three fake microservices (payment, inventory, shipping) in one process.

Each consumes its commands from JetStream and replies on
"{command_subject}.response.{saga_id}.{step_index}" — the integration contract
every real saga participant implements. Inventory rejects orders above 100,
so some sagas exercise the compensation path. With
EXAMPLE_FAIL_COMPENSATIONS=1 every compensation fails, which leaves those
sagas in compensation_failed (to try `natsaga saga retry-compensation`).

    python -m examples.order_saga.services
"""

import asyncio
import contextlib
import json
import logging
import os
import signal
from typing import Any

import nats
import nats.errors
from nats.aio.msg import Msg
from nats.js import JetStreamContext
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

from .app import COMMAND_STREAM, NATS_URL

logger = logging.getLogger("example.services")

CONSUMER = "example-services"
MAX_STOCK_AMOUNT = 100
COMPENSATION_SUBJECTS = {"payment.release", "inventory.release", "shipping.cancel"}


def handle(subject: str, command: dict[str, Any]) -> dict[str, Any]:
    """The business logic of the fake services: return the response body."""
    amount = float(command["saga_payload"].get("amount", 0))
    if subject == "inventory.reserve" and amount > MAX_STOCK_AMOUNT:
        return {"outcome": "failure", "error": f"out of stock for amount {amount}"}
    if subject == "payment.reserve":
        return {"outcome": "success", "result": {"payment_ref": f"pay-{command['saga_id'][:8]}"}}
    if subject == "inventory.reserve":
        return {"outcome": "success", "result": {"reservation_id": f"inv-{command['saga_id'][:8]}"}}
    if subject == "shipping.schedule":
        return {"outcome": "success", "result": {"tracking_id": f"trk-{command['saga_id'][:8]}"}}
    if subject in COMPENSATION_SUBJECTS and os.environ.get("EXAMPLE_FAIL_COMPENSATIONS"):
        return {"outcome": "failure", "error": "payment gateway unreachable"}
    return {"outcome": "success"}


async def _reply(js: JetStreamContext, msg: Msg) -> None:
    command = json.loads(msg.data)
    response = handle(msg.subject, command)
    await js.publish(
        f"{msg.subject}.response.{command['saga_id']}.{command['step_index']}",
        json.dumps(response).encode(),
    )
    await msg.ack()


async def run_services(js: JetStreamContext, stop: asyncio.Event, batch_size: int = 64) -> None:
    """Consume commands until `stop` is set."""
    await js.add_consumer(
        COMMAND_STREAM,
        ConsumerConfig(
            name=CONSUMER,
            durable_name=CONSUMER,
            deliver_policy=DeliverPolicy.ALL,
            ack_policy=AckPolicy.EXPLICIT,
            ack_wait=30,
        ),
    )
    psub = await js.pull_subscribe_bind(consumer=CONSUMER, stream=COMMAND_STREAM)
    try:
        while not stop.is_set():
            try:
                msgs = await psub.fetch(batch_size, timeout=1.0)
            except nats.errors.TimeoutError:
                continue
            await asyncio.gather(*(_reply(js, m) for m in msgs))
    finally:
        with contextlib.suppress(Exception):
            await psub.unsubscribe()


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    nc = await nats.connect(NATS_URL)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    logger.info("Fake payment/inventory/shipping services running. Ctrl+C to stop.")
    try:
        await run_services(nc.jetstream(), stop)
    finally:
        await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
