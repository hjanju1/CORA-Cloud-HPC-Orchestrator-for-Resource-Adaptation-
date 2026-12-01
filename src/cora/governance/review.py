"""Construction of candidate review packets without making decisions."""

from __future__ import annotations

from datetime import datetime

from cora.core.models import TargetCapabilityPassport
from cora.feasibility.models import CandidateEvaluation, ExecutionReadinessStatus

from .blueprint import review_id_for
from .models import CandidateReviewPacket


def create_candidate_review_packet(
    *,
    workload_id: str,
    evaluations: tuple[CandidateEvaluation, ...],
    target: TargetCapabilityPassport,
    artifact_resolution_status: str,
    created_at: datetime,
) -> CandidateReviewPacket:
    semantic_status = _semantic_status(evaluations)
    readiness_status = (
        "READY"
        if evaluations and all(item.execution_readiness is ExecutionReadinessStatus.READY for item in evaluations)
        else "BLOCKED"
    )
    blockers = tuple(sorted({
        blocker
        for evaluation in evaluations
        for blocker in evaluation.readiness_blockers
    }))
    return CandidateReviewPacket(
        review_id=review_id_for(workload_id, evaluations),
        workload_id=workload_id,
        candidate_options=evaluations,
        semantic_feasibility_status=semantic_status,
        execution_readiness_status=readiness_status,
        readiness_blockers=blockers,
        target_capability_provenance=target.provenance,
        target_live_verified=target.verification_status in {
            "VERIFIED",
            "LIVE_READ_ONLY_VERIFIED",
        },
        artifact_resolution_status=artifact_resolution_status,
        created_at=created_at,
        selection_available=bool(evaluations),
    )


def _semantic_status(evaluations: tuple[CandidateEvaluation, ...]) -> str:
    if not evaluations:
        return "BLOCKED"
    values = {item.semantic_feasibility.status.value for item in evaluations}
    return next(iter(values)) if len(values) == 1 else "MIXED"
