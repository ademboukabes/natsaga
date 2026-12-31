# Example: order saga

A complete, runnable natsaga setup: an order saga across three fake services
(payment, inventory, shipping), with real PostgreSQL and NATS JetStream.

```
app.py          saga definition + orchestrator (what your application owns)
infra.py        creates the tables and the two JetStream streams
services.py     fake payment / inventory / shipping services
bench.py        starts relays, listeners and services as processes, then benchmarks
```

Inventory rejects orders with `amount > 100`, so those sagas run the
compensation path (the payment is released).

## 1. Start the infrastructure

From the repository root:

```bash
make install                      # once
docker compose -f examples/order_saga/docker-compose.yml up -d
```

## 2a. One command: demo + benchmark

```bash
make bench COUNT=2000
# or: .venv/bin/python -m examples.order_saga.bench --count 2000 --relays 4 --listeners 2
```

It starts the real CLIs as separate processes (`nats-outbox relay start`,
`natsaga listener start`, the fake services), starts N sagas, and prints how
many completed or were compensated, the throughput and the step latency
percentiles. It truncates the example database first.

Reference run (Apple Silicon laptop, Docker Desktop, 3-step saga, 20% of the
sagas compensated, 3000 sagas):

| relays | listeners | services | sagas/s | steps/s | step p50 |
|-------:|----------:|---------:|--------:|--------:|---------:|
| 4 | 1 | 2 | 359 | 1076 | 1.9 s |
| 4 | 2 | 2 | 458 | 1375 | 1.0 s |

Latency here is queueing: all sagas are started at once, so it measures how
long the backlog takes to drain, not the latency of an idle system (≈60 ms per
step with 10 sagas started one by one). Treat the figures as a way to compare
configurations — on Linux without Docker Desktop's I/O layer they are higher.
Each process has its own connection pool (`EXAMPLE_POOL_SIZE`, default 32); the
compose file raises Postgres `max_connections` to 400 so several listeners fit.

## 2b. Or run each process like in production

Each in its own terminal (the database URL comes from `app.py`):

```bash
export OUTBOX_DATABASE_URL=postgresql+asyncpg://natsaga:natsaga@localhost:55432/natsaga
export OUTBOX_NATS_URL=nats://localhost:54222
export NATSAGA_APP=examples.order_saga.app:orchestrator
export NATSAGA_NATS_URL=nats://localhost:54222

.venv/bin/python -m examples.order_saga.infra   # once: tables + streams
.venv/bin/nats-outbox relay start               # publishes saga commands
.venv/bin/natsaga listener start                # routes responses (run 2 to see scaling)
.venv/bin/natsaga timeout-checker start
.venv/bin/python -m examples.order_saga.services
```

Start some sagas from a Python shell:

```python
import asyncio
from examples.order_saga.app import OrderSaga, orchestrator

asyncio.run(orchestrator.start(OrderSaga, payload={"order": 1, "amount": 500}))
```

Then inspect them:

```bash
.venv/bin/natsaga saga list
.venv/bin/natsaga saga show <saga_id>
```

To see an operator retry, restart `services.py` with failing compensations,
start an order that inventory rejects, then fix the "outage" and retry:

```bash
EXAMPLE_FAIL_COMPENSATIONS=1 .venv/bin/python -m examples.order_saga.services
# start a saga with amount=500 → payment.release fails → compensation_failed
.venv/bin/natsaga saga list --status compensation_failed
# restart services.py normally, then:
.venv/bin/natsaga saga retry-compensation <saga_id>
.venv/bin/natsaga saga show <saga_id>     # attempt 0 failed, attempt 1 succeeded
```

## Clean up

```bash
docker compose -f examples/order_saga/docker-compose.yml down -v
```
