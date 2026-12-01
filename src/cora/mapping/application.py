"""Application-level parallelism descriptions."""

from __future__ import annotations

from cora.core.enums import ApplicationParallelismKind


COORDINATED_RANK_LAUNCHER = "COORDINATED_RANK_LAUNCHER"
INTERNAL_WORKER_POOL = "INTERNAL_WORKER_POOL"


def coordinated_application_label() -> str:
    return ApplicationParallelismKind.COORDINATED_RANKS.value


def internal_worker_application_label() -> str:
    return ApplicationParallelismKind.INTERNAL_WORKERS.value
