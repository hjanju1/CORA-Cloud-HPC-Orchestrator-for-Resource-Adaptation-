"""Typed distinction between feasibility and execution readiness."""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field

from cora.core.models import FeasibilityResult, HPCArchitectureCandidate


class EvaluationStatus(str, Enum):
    RESOLVED = "RESOLVED"
    BLOCKED = "BLOCKED"


class ExecutionReadinessStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


class CandidateEvaluation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    candidate: HPCArchitectureCandidate
    semantic_feasibility: FeasibilityResult
    evaluation_status: EvaluationStatus
    execution_readiness: ExecutionReadinessStatus
    readiness_blockers: tuple[str, ...] = ()
    unresolved_capabilities: tuple[str, ...] = ()
    artifact_blockers: tuple[str, ...] = ()

    @property
    def candidate_id(self) -> str:
        return self.candidate.candidate_id
