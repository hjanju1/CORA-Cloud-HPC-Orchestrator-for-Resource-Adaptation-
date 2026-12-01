"""Immutable review and preview artifacts."""

from __future__ import annotations

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.enums import ApprovalDecision, ArtifactAction
from cora.core.models import CandidateSelection, ExecutionBlueprint, require_sha256, require_utc
from cora.feasibility.models import CandidateEvaluation


class ReviewSelectionStatus(str, Enum):
    PENDING_HUMAN_SELECTION = "PENDING_HUMAN_SELECTION"
    SELECTED = "SELECTED"


class ReviewApprovalStatus(str, Enum):
    UNAPPROVED = "UNAPPROVED"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


class CandidateReviewPacket(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    review_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    candidate_options: tuple[CandidateEvaluation, ...] = ()
    semantic_feasibility_status: str = Field(min_length=1)
    execution_readiness_status: str = Field(min_length=1)
    readiness_blockers: tuple[str, ...] = ()
    target_capability_provenance: tuple[str, ...] = ()
    target_live_verified: bool | None = None
    artifact_resolution_status: str = Field(min_length=1)
    created_at: datetime
    generator_version: str = "cora.governance-review/v1"
    selection_available: bool = False
    selection_status: ReviewSelectionStatus = ReviewSelectionStatus.PENDING_HUMAN_SELECTION
    selected_candidate_id: str | None = None
    approval_status: ReviewApprovalStatus = ReviewApprovalStatus.UNAPPROVED

    _utc_created_at = field_validator("created_at")(require_utc)


class ExecutionBlueprintPreview(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    blueprint: ExecutionBlueprint
    selection_status: ReviewSelectionStatus = ReviewSelectionStatus.PENDING_HUMAN_SELECTION
    approval_status: ReviewApprovalStatus = ReviewApprovalStatus.UNAPPROVED
    human_selection_required: bool = True
    execution_authorized: bool = False

    @property
    def candidate_id(self) -> str:
        return self.blueprint.selected_candidate.candidate_id


class HumanDecisionRequest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    candidate_id: str = Field(min_length=1)
    candidate_family: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    semantic_feasibility: str = Field(min_length=1)
    execution_readiness: str = Field(min_length=1)
    readiness_blockers: tuple[str, ...] = ()
    target_capability_provenance: tuple[str, ...] = ()
    target_live_verified: bool | None = None
    artifact_resolution_status: str = Field(min_length=1)
    execution_mode: str = Field(min_length=1)
    human_action_required: str = Field(min_length=1)
    note: str = Field(min_length=1)


class PreparationAuthorizationRecord(BaseModel):
    """Explicit authorization scoped only to artifact preparation actions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_type: str = "ARTIFACT_PREPARATION"
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)
    action_scope: tuple[ArtifactAction, ...] = ()

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)


class PreparationAuthorizationStatus(str, Enum):
    AUTHORIZED = "AUTHORIZED"
    BLOCKED = "BLOCKED"
    DENIED = "DENIED"


class PreparationAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    blueprint_id: str = Field(min_length=1)
    status: PreparationAuthorizationStatus
    authorized_actions: tuple[ArtifactAction, ...] = ()
    reasons: tuple[str, ...] = ()
