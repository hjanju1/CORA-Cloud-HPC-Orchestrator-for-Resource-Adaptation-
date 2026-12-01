from __future__ import annotations

import pytest

from cora.core import ApprovalDecision, CandidateSelection, ExecutionMode, ExecutionState
from cora.core.enums import FeasibilityStatus
from cora.core.errors import ApprovalError, CORAValidationError
from cora.core.models import ApprovalRecord, FeasibilityResult
from cora.core.validation import (
    validate_approval,
    validate_blueprint,
    validate_execution_authorization,
    validate_feasibility,
    validate_selected_candidate,
)


def test_selection_must_reference_a_candidate(candidate, timestamp):
    selection = CandidateSelection(
        selected_candidate_id="missing",
        selected_by="test",
        selected_at=timestamp,
        reason="test",
    )
    with pytest.raises(CORAValidationError):
        validate_selected_candidate(selection, [candidate])


def test_infeasible_candidate_cannot_be_authorized(candidate, timestamp):
    result = FeasibilityResult(
        status=FeasibilityStatus.INFEASIBLE,
        candidate_id=candidate.candidate_id,
        validated_at=timestamp,
        validator_version="test-validator/v1",
    )
    with pytest.raises(CORAValidationError):
        validate_feasibility(candidate, result)


def test_blueprint_validation_and_approval_hash_binding(blueprint, timestamp):
    assert validate_blueprint(blueprint) == blueprint.canonical_hash
    approval = ApprovalRecord(
        blueprint_id=blueprint.blueprint_id,
        blueprint_hash=blueprint.canonical_hash,
        decision=ApprovalDecision.APPROVED,
        approved_or_rejected_by="reviewer",
        decided_at=timestamp,
        reason="approved for execution",
    )
    validate_approval(blueprint, approval)

    changed = blueprint.model_copy(update={"artifact_manifest_id": "new-manifest"})
    with pytest.raises(ApprovalError):
        validate_approval(changed, approval)


def test_rejected_and_missing_approval_cannot_authorize_execution(blueprint, timestamp):
    with pytest.raises(ApprovalError):
        validate_execution_authorization(blueprint, None, ExecutionState.APPROVED)

    rejected = ApprovalRecord(
        blueprint_id=blueprint.blueprint_id,
        blueprint_hash=blueprint.canonical_hash,
        decision=ApprovalDecision.REJECTED,
        approved_or_rejected_by="reviewer",
        decided_at=timestamp,
        reason="not approved",
    )
    with pytest.raises(ApprovalError):
        validate_execution_authorization(blueprint, rejected, ExecutionState.APPROVED)


def test_advisory_blueprint_cannot_authorize_execution(blueprint, timestamp):
    advisory = blueprint.model_copy(update={"execution_mode": ExecutionMode.ADVISORY})
    approval = ApprovalRecord(
        blueprint_id=advisory.blueprint_id,
        blueprint_hash=__import__("cora.core.canonical", fromlist=["blueprint_hash"]).blueprint_hash(advisory),
        decision=ApprovalDecision.APPROVED,
        approved_or_rejected_by="reviewer",
        decided_at=timestamp,
        reason="approved advisory plan",
    )
    with pytest.raises(ApprovalError):
        validate_execution_authorization(advisory, approval, ExecutionState.APPROVED)
