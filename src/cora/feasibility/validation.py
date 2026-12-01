"""Validation helpers for candidate evaluations."""

from cora.core.enums import FeasibilityStatus
from cora.core.errors import CORAValidationError

from .models import CandidateEvaluation, ExecutionReadinessStatus


def validate_candidate_evaluation(evaluation: CandidateEvaluation) -> None:
    if evaluation.semantic_feasibility.candidate_id != evaluation.candidate.candidate_id:
        raise CORAValidationError("candidate evaluation references a different feasibility result")
    if evaluation.execution_readiness is ExecutionReadinessStatus.READY:
        if evaluation.semantic_feasibility.status is not FeasibilityStatus.FEASIBLE:
            raise CORAValidationError("infeasible candidate cannot be execution-ready")
        if evaluation.readiness_blockers:
            raise CORAValidationError("execution-ready candidate cannot have readiness blockers")
