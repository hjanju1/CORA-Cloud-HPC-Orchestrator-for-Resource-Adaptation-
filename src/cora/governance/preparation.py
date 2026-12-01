"""Separate authorization for artifact preparation, never execution."""

from __future__ import annotations

from datetime import datetime

from cora.artifacts.resolution import ArtifactResolutionPlan, ArtifactResolutionStatus
from cora.core.canonical import assert_blueprint_hash, blueprint_hash
from cora.core.enums import ApprovalDecision, ArtifactAction, ExecutionMode, FeasibilityStatus
from cora.core.models import ExecutionBlueprint

from .models import (
    PreparationAuthorizationRecord,
    PreparationAuthorizationResult,
    PreparationAuthorizationStatus,
)


_PREPARATION_ACTIONS = frozenset({ArtifactAction.CONVERT_CONTAINER, ArtifactAction.STAGE_PRIVATE})
_EXPECTED_PREPARATION_BLOCKERS = frozenset({"CONTAINER_CONVERSION_PENDING"})


def _preparation_actions(plan: ArtifactResolutionPlan) -> tuple[ArtifactAction, ...]:
    return tuple(sorted({
        item.planned_action
        for item in plan.items
        if item.planned_action in _PREPARATION_ACTIONS
    }, key=lambda action: action.value))


def _preparation_preconditions(
    blueprint: ExecutionBlueprint,
    plan: ArtifactResolutionPlan,
) -> tuple[str, ...]:
    reasons: set[str] = set()
    try:
        assert_blueprint_hash(blueprint)
    except Exception:
        reasons.add("BLUEPRINT_HASH_INVALID")
    if blueprint.artifact_resolution_plan_id != plan.plan_id:
        reasons.add("ARTIFACT_RESOLUTION_PLAN_MISMATCH")
    if blueprint.artifact_manifest_id != plan.manifest_id:
        reasons.add("ARTIFACT_MANIFEST_MISMATCH")
    if blueprint.execution_mode is not ExecutionMode.EXECUTION:
        reasons.add("EXECUTION_MODE_NOT_EXECUTION")
    if blueprint.selection_status != "SELECTED":
        reasons.add("HUMAN_SELECTION_REQUIRED")
    if blueprint.feasibility_result.status is not FeasibilityStatus.FEASIBLE:
        reasons.add("SEMANTIC_OR_CAPABILITY_INFEASIBILITY")
    if blueprint.target_live_verified is not True:
        reasons.add("TARGET_CAPABILITIES_NOT_LIVE_VERIFIED")
    if blueprint.artifact_resolution_status != ArtifactResolutionStatus.RESOLVED.value:
        reasons.add("ARTIFACT_RESOLUTION_INCOMPLETE")
    if plan.status is not ArtifactResolutionStatus.RESOLVED:
        reasons.add("ARTIFACT_RESOLUTION_PLAN_NOT_RESOLVED")
    if not _preparation_actions(plan):
        reasons.add("NO_ARTIFACT_PREPARATION_ACTIONS")
    unexpected_blockers = set(blueprint.readiness_blockers) - _EXPECTED_PREPARATION_BLOCKERS
    reasons.update(unexpected_blockers)
    return tuple(sorted(reasons))


def create_preparation_authorization(
    blueprint: ExecutionBlueprint,
    plan: ArtifactResolutionPlan,
    *,
    decision: ApprovalDecision,
    authorized_by: str,
    authorized_at: datetime,
    reason: str,
) -> PreparationAuthorizationRecord:
    """Create an explicit, action-scoped preparation decision.

    This record can authorize only planned artifact preparation actions. It is
    intentionally not accepted by ``authorize_execution`` and cannot authorize
    a Slurm submission.
    """

    reasons = _preparation_preconditions(blueprint, plan)
    if reasons:
        raise ValueError("preparation authorization preconditions failed: " + ",".join(reasons))
    return PreparationAuthorizationRecord(
        blueprint_id=blueprint.blueprint_id,
        blueprint_hash=blueprint_hash(blueprint),
        decision=decision,
        authorized_by=authorized_by,
        authorized_at=authorized_at,
        reason=reason,
        action_scope=_preparation_actions(plan),
    )


def authorize_artifact_preparation(
    blueprint: ExecutionBlueprint,
    plan: ArtifactResolutionPlan,
    authorization: PreparationAuthorizationRecord | None,
) -> PreparationAuthorizationResult:
    """Evaluate preparation authorization without executing any provider action."""

    preconditions = set(_preparation_preconditions(blueprint, plan))
    if authorization is None:
        preconditions.add("PREPARATION_AUTHORIZATION_REQUIRED")
        return PreparationAuthorizationResult(
            blueprint_id=blueprint.blueprint_id,
            status=PreparationAuthorizationStatus.BLOCKED,
            reasons=tuple(sorted(preconditions)),
        )
    if authorization.blueprint_id != blueprint.blueprint_id or authorization.blueprint_hash != blueprint_hash(blueprint):
        preconditions.add("PREPARATION_AUTHORIZATION_HASH_MISMATCH")
    if authorization.action_scope != _preparation_actions(plan):
        preconditions.add("PREPARATION_ACTION_SCOPE_MISMATCH")
    if authorization.decision is ApprovalDecision.REJECTED:
        return PreparationAuthorizationResult(
            blueprint_id=blueprint.blueprint_id,
            status=PreparationAuthorizationStatus.DENIED,
            reasons=("PREPARATION_AUTHORIZATION_REJECTED",),
        )
    if preconditions:
        return PreparationAuthorizationResult(
            blueprint_id=blueprint.blueprint_id,
            status=PreparationAuthorizationStatus.BLOCKED,
            reasons=tuple(sorted(preconditions)),
        )
    actions = _preparation_actions(plan)
    return PreparationAuthorizationResult(
        blueprint_id=blueprint.blueprint_id,
        status=PreparationAuthorizationStatus.AUTHORIZED,
        authorized_actions=actions,
    )
