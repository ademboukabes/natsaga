# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/) (0.x: minor versions may break).

## [0.3.0] — Unreleased

Upgrading from 0.2.0 requires a database migration and replacing the
listener's JetStream consumers: see **Upgrading from 0.2.0** in the README.

### Fixed
- **Compensation could be marked done without running.** The listener chose
  forward vs compensation from the saga's status, so a late or redelivered
  forward response for step N, arriving while step N was being compensated,
  completed the compensation. The direction now comes from the subject.
- **The listener could not scale.** One push consumer per subject refused a
  second listener (`consumer is already bound to a subscription`) and
  processed messages one at a time.
- **The timeout checker leaked one task per poll tick** (`asyncio.shield`
  around `Event.wait()`), about 17k tasks a day at the default interval.
- The timeout checker failed every tick on saga types registered by another
  application sharing the tables; it now only handles its own saga types.
- A timeout backlog drained at one batch (50) per poll interval; full batches
  now chain immediately.
- Poison messages were redelivered forever; malformed ones are now terminated
  and unexpected errors are bounded by `max_deliver`.
- Timeouts were recorded as `failure`; they are now recorded as `timeout`.
- Pending steps appeared as `success` in the step log; they are now `pending`.
- Prometheus metrics were documented but never recorded.
- The README Quick Start called `start(session=...)`, which did not exist.
- `pyrightconfig.json` could not resolve any dependency, so pyright checked
  nothing.
- `schema.sql` diverged from the models (timeout index predicate).
- `__version__` said 0.1.0 while the package was 0.2.0.

### Added
- `SagaOrchestrator(..., metrics=SagaMetrics())`. Metrics are emitted only
  after the transaction commits.
- `start(..., session=session)` commits the caller's domain write and the
  saga start atomically.
- `SagaOrchestrator.retry_compensation(saga_id)` and
  `natsaga saga retry-compensation <id>` re-send the failed compensation of a
  `compensation_failed` saga as a new attempt (own event id, own log row).
- `SagaAdmin` and `natsaga saga list` / `natsaga saga show` for operators.
- Listener options `consumer_name`, `batch_size`, `max_deliver`,
  `nak_delay_seconds` (CLI: `--consumer-name`, `--batch-size`), plus
  `--metrics-port` and `--log-level` on all workers.
- `saga_step_log.attempt` column.
- Step and saga validation: concrete NATS subjects only, distinct action and
  compensation subjects, no subject used in both directions across sagas.
- Runnable example with docker-compose and a multi-process throughput
  benchmark (`examples/order_saga`, `make bench`).

### Changed
- **Breaking:** the listener uses one durable pull consumer (`natsaga`) with
  `filter_subjects` (NATS server >= 2.10) instead of one push consumer per
  subject. `start()` replaces `subscribe_all()` (kept as an alias).
- **Breaking:** `start()` raises `KeyError` for a saga class that was not
  registered.
- **Breaking (schema):** step log outcome adds `pending`; unique key adds
  `attempt`; `idx_step_log_saga` removed (redundant).
- Step deadlines and step timestamps use the database clock, so clock skew
  between machines cannot fire timeouts early or late.
- The listener processes messages as a pipeline (up to `batch_size` in
  flight, slots refilled as soon as a message settles) instead of waiting for
  a whole batch: +25% throughput in the example benchmark.
- Saga steps are computed once per class; step log rows are finalized with a
  single `UPDATE ... RETURNING`.
- Commands include an `attempt` field (0 except for operator retries).
- PyPI publishing requires lint, type checks and the full test suite to pass.

## [0.2.0]

- First public release: orchestration-based sagas on NATS JetStream +
  PostgreSQL via `nats-outbox`, mandatory step timeouts, step audit log,
  worker CLI.
