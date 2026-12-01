"""Explicit approval record creation and exact-hash binding."""

from __future__ import annotations

from datetime import datetime

from cora.core.canonical import assert_blueprint_hash, blueprint_hash
from cora.core.enums import ApprovalDecision
from cora.core.errors import ApprovalError
from cora.core.models import ApprovalRecord, ExecutionBlueprint


def validate_approval_binding(blueprint: ExecutionBlueprint, approval: ApprovalRecord) -> None:
    try:
        assert_blueprint_hash(blueprint)
    except Exception as error:
        raise ApprovalError("blueprint canonical hash is invalid") from error
    if approval.blueprint_id != blueprint.blueprint_id:
        raise ApprovalError("approval references a different blueprint")
    if approval.blueprint_hash != blueprint_hash(blueprint):
        raise ApprovalError("approval hash does not match the current blueprint")


def create_approval_record(
    blueprint: ExecutionBlueprint,
    *,
    decision: ApprovalDecision,
    approved_or_rejected_by: str,
    decided_at: datetime,
    reason: str,
) -> ApprovalRecord:
    assert_blueprint_hash(blueprint)
    return ApprovalRecord(
        blueprint_id=blueprint.blueprint_id,
        blueprint_hash=blueprint_hash(blueprint),
        decision=decision,
        approved_or_rejected_by=approved_or_rejected_by,
        decided_at=decided_at,
        reason=reason,
    )
