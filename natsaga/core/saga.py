"""
Saga — base class for orchestration-based saga definitions.

A Saga subclass declares the ordered list of Steps that compose a business
transaction. The Saga class itself holds no mutable state — it is a pure
definition object. Runtime state lives exclusively in the saga_state table.

Usage
-----
Subclass Saga and implement the steps() classmethod:

    from natsaga.core.saga import Saga
    from natsaga.core.step import Step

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
                Step(
                    name="schedule_shipping",
                    action_subject="shipping.schedule",
                    compensation_subject="shipping.cancel",
                    timeout_seconds=20,
                ),
            ]

Then register the saga with the orchestrator:

    orchestrator = SagaOrchestrator(session_factory)
    orchestrator.register(OrderCreationSaga)

Design constraints (V1)
-----------------------
- Sequential only: steps are executed strictly one at a time, in order.
  Parallel steps (fan-out/fan-in) are out of scope for V1.
- Compensation is always in strict reverse order of successful steps.
  If steps [0, 1, 2] succeed and step 3 fails, compensations are triggered
  for [2, 1, 0] in that order.
- saga_type must be unique across all registered Saga subclasses.
  Duplicate saga_type values raise a ValueError at registration time.
"""

from abc import ABC, abstractmethod
from typing import ClassVar

from .step import Step


class Saga(ABC):
    """
    Abstract base class for orchestration-based saga definitions.

    Subclasses must:
      1. Set saga_type (unique string identifier stored in saga_state.saga_type)
      2. Implement steps() returning a non-empty ordered list of Step objects

    The class is stateless — no instance attributes are used. All saga instances
    subclass Saga; the orchestrator looks up the correct Saga subclass by
    saga_type when resuming after a crash.
    """

    _natsaga_steps: ClassVar[tuple[Step, ...]]
    """Per-class cache of steps(), set by validate(). Internal."""

    saga_type: ClassVar[str]
    """
    Unique identifier for this saga definition.
    Stored in saga_state.saga_type. Used by the orchestrator to look up the
    correct step list when resuming a saga after a process restart.
    Must be set in every concrete subclass.
    """

    @classmethod
    @abstractmethod
    def steps(cls) -> list[Step]:
        """
        Return the ordered list of Steps for this saga.

        Rules:
          - Must return at least one Step.
          - Step names must be unique within the list.
          - Order determines execution sequence and compensation order (reverse).
        """

    @classmethod
    def validate(cls) -> None:
        """
        Validate the saga definition at registration time.

        Raises ValueError if:
          - saga_type is not set or empty.
          - steps() returns an empty list.
          - Any two steps share the same name.
          - A subject is used both as an action and as a compensation subject
            (the listener could not tell which direction a response belongs to).

        Called automatically by SagaOrchestrator.register(). Also (re)builds the
        cached step list used by step_at() / num_steps().
        """
        if not getattr(cls, "saga_type", None):
            raise ValueError(
                f"Saga subclass {cls.__name__!r} must define a non-empty saga_type."
            )

        step_list = tuple(cls.steps())
        if not step_list:
            raise ValueError(
                f"Saga {cls.saga_type!r} ({cls.__name__}) must define at least one step."
            )

        names = [s.name for s in step_list]
        duplicates = sorted({n for n in names if names.count(n) > 1})
        if duplicates:
            raise ValueError(
                f"Saga {cls.saga_type!r}: duplicate step names: {duplicates}. "
                "Each step name must be unique within a saga."
            )

        both = {s.action_subject for s in step_list} & {
            s.compensation_subject for s in step_list
        }
        if both:
            raise ValueError(
                f"Saga {cls.saga_type!r}: subjects used both as action and "
                f"compensation: {sorted(both)}. Use distinct subjects."
            )

        cls._natsaga_steps = step_list

    @classmethod
    def step_list(cls) -> tuple[Step, ...]:
        """
        The saga's steps, computed once and cached per class.

        steps() is user code and may build new Step objects on every call; the
        orchestrator looks steps up on every transition, so it uses this cache.
        """
        cached = cls.__dict__.get("_natsaga_steps")
        if cached is None:
            cls.validate()
            cached = cls.__dict__["_natsaga_steps"]
        return cached  # type: ignore[no-any-return]

    @classmethod
    def step_at(cls, index: int) -> Step:
        """
        Return the Step at the given zero-based index.

        Raises IndexError if index is out of range (caller bug — the orchestrator
        always validates step indices against the saga definition).
        """
        step_list = cls.step_list()
        if index < 0 or index >= len(step_list):
            raise IndexError(
                f"Saga {cls.saga_type!r}: step index {index} out of range "
                f"(saga has {len(step_list)} step(s))."
            )
        return step_list[index]

    @classmethod
    def num_steps(cls) -> int:
        """Return the total number of steps in this saga."""
        return len(cls.step_list())
