"""Pure execution-authorization gate; approval never overrides readiness."""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field

from cora.core.canonical import blueprint_hash
from cora.core.enums import ApprovalDecision, ExecutionMode, FeasibilityStatus
from cora.core.models import ApprovalRecord, ExecutionBlueprint

from .approval import validate_approval_binding


class ExecutionAuthorizationStatus(str, Enum):
    AUTHORIZED = "AUTHORIZED"
    BLOCKED = "BLOCKED"
    DENIED = "DENIED"


class ExecutionAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    blueprint_id: str = Field(min_length=1)
    status: ExecutionAuthorizationStatus
    reasons: tuple[str, ...] = ()


def authorize_execution(
    blueprint: ExecutionBlueprint,
    approval: ApprovalRecord | None,
) -> ExecutionAuthorizationResult:
    reasons: set[str] = set()
    if blueprint.canonical_hash is None or blueprint_hash(blueprint) != blueprint.canonical_hash:
        return ExecutionAuthorizationResult(
            blueprint_id=blueprint.blueprint_id,
            status=ExecutionAuthorizationStatus.BLOCKED,
            reasons=("BLUEPRINT_HASH_INVALID",),
        )
    if approval is None:
        reasons.add("APPROVAL_REQUIRED")
    else:
        try:
            validate_approval_binding(blueprint, approval)
        except Exception:
            reasons.add("STALE_OR_INVALID_APPROVAL")
        if approval.decision is ApprovalDecision.REJECTED:
            return ExecutionAuthorizationResult(
                blueprint_id=blueprint.blueprint_id,
                status=ExecutionAuthorizationStatus.DENIED,
                reasons=("APPROVAL_REJECTED",),
            )
    if blueprint.execution_mode is not ExecutionMode.EXECUTION:
        reasons.add("ADVISORY_EXECUTION_BLOCKED")
    if blueprint.feasibility_result.status is FeasibilityStatus.INFEASIBLE:
        return ExecutionAuthorizationResult(
            blueprint_id=blueprint.blueprint_id,
            status=ExecutionAuthorizationStatus.DENIED,
            reasons=("SEMANTIC_OR_CAPABILITY_INFEASIBILITY",),
        )
    if blueprint.execution_readiness != "READY":
        reasons.add("EXECUTION_READINESS_BLOCKED")
        reasons.update(blueprint.readiness_blockers)
    if blueprint.target_live_verified is not True:
        reasons.add("TARGET_CAPABILITIES_NOT_LIVE_VERIFIED")
    if blueprint.artifact_resolution_status != "RESOLVED":
        reasons.add("ARTIFACT_RESOLUTION_INCOMPLETE")
    if reasons:
        return ExecutionAuthorizationResult(
            blueprint_id=blueprint.blueprint_id,
            status=ExecutionAuthorizationStatus.BLOCKED,
            reasons=tuple(sorted(reasons)),
        )
    return ExecutionAuthorizationResult(
        blueprint_id=blueprint.blueprint_id,
        status=ExecutionAuthorizationStatus.AUTHORIZED,
    )
