"""
natsaga — Orchestration-based Saga Pattern for NATS JetStream + PostgreSQL.

Public API surface:
    from natsaga.core.models import SagaState, SagaStepLog, Base
    from natsaga.core.step import Step
    from natsaga.core.saga import Saga
    from natsaga.orchestrator import SagaOrchestrator
    from natsaga.listener import SagaListener
    from natsaga.timeout_checker import TimeoutChecker
"""

__version__ = "0.2.0"
__all__ = ["__version__"]
