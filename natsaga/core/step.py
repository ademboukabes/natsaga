"""
Step — a single unit of work within a saga.

A Step declares:
  - what NATS subject to publish to trigger the forward action
  - what NATS subject to publish to trigger the compensation (rollback)
  - the maximum time to wait for a response before considering the step failed

Design notes
------------
timeout_seconds has no default value by design. A step with no timeout can
block a saga indefinitely if the target microservice never responds — this is a
correctness bug, not a missing feature. Forcing the caller to declare a timeout
makes the constraint visible at definition time, not at incident time.

action_subject and compensation_subject are plain NATS subject strings.
The orchestrator publishes to action_subject when advancing the saga forward,
and to compensation_subject when rolling back. JetStream stream configuration
(retention, replication) is the operator's responsibility and out of scope here.

Response subject convention
----------------------------
Microservices reply on the subject they were commanded on, suffixed with
the saga id and step index:
    {action_subject}.response.{saga_id}.{step_index}         # forward action
    {compensation_subject}.response.{saga_id}.{step_index}   # compensation

with a JSON payload:
    {"outcome": "success", "result": {...}}   # on success
    {"outcome": "failure", "error": "..."}    # on failure

The SagaListener subscribes to {subject}.response.> for every action and
compensation subject, and derives the direction from the subject. Keep action
and compensation subjects distinct. See listener.py for the full integration
contract and a worked example.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Step:
    """
    Immutable descriptor for a single saga step.

    Instances are typically returned from a Saga subclass's steps() classmethod:

        class OrderCreationSaga(Saga):
            saga_type = "order_creation"

            @classmethod
            def steps(cls) -> list[Step]:
                return [
                    Step(
                        name="reserve_payment",
                        action_subject="payment.reserve",
                        compensation_subject="payment.release",
                        timeout_seconds=30,
                    ),
                    Step(
                        name="reserve_inventory",
                        action_subject="inventory.reserve",
                        compensation_subject="inventory.release",
                        timeout_seconds=15,
                    ),
                ]

    Attributes
    ----------
    name:
        Human-readable identifier. Used in saga_step_log.step_name for
        observability and incident investigation. Must be unique within a saga.
    action_subject:
        NATS subject for the forward action command.
        E.g. "payment.reserve", "inventory.reserve".
    compensation_subject:
        NATS subject for the compensation (rollback) command.
        E.g. "payment.release", "inventory.release".
    timeout_seconds:
        Maximum seconds to wait for a response on this step.
        No default — every step must declare an explicit timeout.
        Minimum recommended value: 10. Values below 5 risk false timeouts
        under normal network latency.
    """

    name: str
    action_subject: str
    compensation_subject: str
    timeout_seconds: int

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("Step.name must not be empty.")
        _validate_subject(self.name, "action_subject", self.action_subject)
        _validate_subject(self.name, "compensation_subject", self.compensation_subject)
        if self.action_subject == self.compensation_subject:
            raise ValueError(
                f"Step {self.name!r}: action_subject and compensation_subject must "
                f"differ (both are {self.action_subject!r}) — the listener derives "
                "the direction of a response from its subject."
            )
        if self.timeout_seconds < 1:
            raise ValueError(
                f"Step {self.name!r}: timeout_seconds must be >= 1, "
                f"got {self.timeout_seconds}."
            )


def _validate_subject(step_name: str, field: str, subject: str) -> None:
    """
    Reject subjects that cannot be published to literally.

    A command subject is used verbatim as a publish subject and as the prefix
    of "{subject}.response.>", so it must be a concrete NATS subject: non-empty
    dot-separated tokens, no wildcards, no whitespace.
    """
    if not subject:
        raise ValueError(f"Step {step_name!r}: {field} must not be empty.")
    tokens = subject.split(".")
    if any(
        not token or token in ("*", ">") or any(c.isspace() for c in token)
        for token in tokens
    ):
        raise ValueError(
            f"Step {step_name!r}: {field}={subject!r} is not a valid concrete NATS "
            "subject (empty tokens, wildcards and whitespace are not allowed)."
        )
