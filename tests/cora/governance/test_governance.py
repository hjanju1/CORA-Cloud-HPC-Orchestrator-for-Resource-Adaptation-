from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from cora.artifacts.resolution import (
    ArtifactResolutionItem,
    ArtifactResolutionPlan,
    ArtifactResolutionStatus,
)
from cora.artifacts.classification import ArtifactClassificationStatus
from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.core import (
    ApprovalDecision,
    ArtifactAction,
    ArtifactClass,
    ArtifactDescriptor,
    CandidateSelection,
    ExecutionMode,
    ExecutionState,
)
from cora.core.canonical import blueprint_hash
from cora.core.errors import ApprovalError, CORAValidationError
from cora.core.state_machine import CORAStateMachine
from cora.feasibility import evaluate_candidate
from cora.governance import (
    ExecutionAuthorizationStatus,
    authorize_execution,
    build_blueprint_preview,
    build_execution_blueprint,
    create_approval_record,
    create_candidate_review_packet,
    create_candidate_selection,
    authorize_artifact_preparation,
    create_preparation_authorization,
    load_blueprint_json,
    load_blueprint_yaml,
    pdf_sha256,
    render_blueprint_pdf,
    render_blueprint_preview_json,
    render_blueprint_preview_yaml,
    render_approval_request,
    render_human_decision_request,
    validate_approval_binding,
    validate_blueprint_preview,
    validate_review_packet,
)
from cora.governance.models import ReviewApprovalStatus, ReviewSelectionStatus
from cora.governance.validation import transition_after_approval, transition_after_selection
from cora.mapping import generate_candidates
from cora.planning import PartitionPlanMode

from tests.cora.mapping.test_mapping import NOW, _collective, _target


ROOT = Path(__file__).parents[3]


def _declared_target():
    profile = load_declared_target_profile(ROOT / "config" / "targets" / "mn5_declared.yaml")
    return normalize_target_capability(profile, captured_at=NOW).passport


def _blocked_artifacts():
    return ArtifactResolutionPlan(
        plan_id="resolution-blocked",
        workload_snapshot_id="p0c-snapshot",
        manifest_id="p0c-manifest",
        status=ArtifactResolutionStatus.BLOCKED,
        blocking_reasons=("ARTIFACT_RESOLUTION_INCOMPLETE",),
        created_at=NOW,
    )


def _resolved_artifacts():
    return ArtifactResolutionPlan(
        plan_id="resolution-complete",
        workload_snapshot_id="synthetic-snapshot",
        manifest_id="synthetic-manifest",
        status=ArtifactResolutionStatus.RESOLVED,
        created_at=NOW,
    )


def _conversion_artifacts():
    artifact = ArtifactDescriptor(
        artifact_id="container",
        logical_name="cora-p0c",
        artifact_type="container_image",
        artifact_class=ArtifactClass.PRIVATE_SOURCE_ONLY,
        uri_or_reference="operator-artifacts/p0c/cora-p0c-distributed-llm-0.1.0.tar",
        digest="814381279d5c502f6959fbd2d25d5c0fa79ba7b67f21fb487d596f92e674e8af",
        metadata={"source_format": "OCI"},
    )
    return ArtifactResolutionPlan(
        plan_id="resolution-conversion",
        workload_snapshot_id="snapshot",
        manifest_id="manifest",
        items=(ArtifactResolutionItem(
            artifact=artifact,
            classification_status=ArtifactClassificationStatus.RESOLVED,
            planned_action=ArtifactAction.CONVERT_CONTAINER,
            status=ArtifactResolutionStatus.RESOLVED,
            reason="conversion planned",
        ),),
        status=ArtifactResolutionStatus.RESOLVED,
        created_at=NOW,
    )


def _conversion_packet():
    target = _target("preparation")
    artifact_plan = _conversion_artifacts()
    partition = _collective(2, workload_id="preparation")
    candidate = generate_candidates(
        partition,
        target,
        artifact_plan=artifact_plan,
        created_at=NOW,
    ).candidates[0]
    evaluation = evaluate_candidate(
        candidate,
        partition,
        target,
        artifact_plan=artifact_plan,
        validated_at=NOW,
    )
    packet = create_candidate_review_packet(
        workload_id="preparation",
        evaluations=(evaluation,),
        target=target,
        artifact_resolution_status=artifact_plan.status.value,
        created_at=NOW,
    )
    return packet, candidate, artifact_plan


def _p0c_packet():
    target = _declared_target()
    candidate = generate_candidates(_collective(2), target, created_at=NOW).candidates[0]
    evaluation = evaluate_candidate(
        candidate,
        _collective(2),
        target,
        artifact_plan=_blocked_artifacts(),
        validated_at=NOW,
    )
    packet = create_candidate_review_packet(
        workload_id="p0c-runtime",
        evaluations=(evaluation,),
        target=target,
        artifact_resolution_status="BLOCKED",
        created_at=NOW,
    )
    return packet, candidate


def _preview(execution_mode: ExecutionMode = ExecutionMode.ADVISORY):
    packet, candidate = _p0c_packet()
    return build_blueprint_preview(
        packet,
        candidate_id=candidate.candidate_id,
        workload_snapshot_id="p0c-snapshot",
        source_capability_passport_id="kubernetes-source-read-only/v1",
        target_capability_passport_id="target:mn5:declared-v1",
        artifact_manifest_id="artifact-manifest-p0c",
        artifact_resolution_plan_id="resolution-blocked",
        execution_mode=execution_mode,
        created_at=NOW,
    )


def test_p0c_review_packet_is_pending_and_requires_human_selection():
    packet, candidate = _p0c_packet()
    assert packet.selection_available is True
    assert packet.selection_status is ReviewSelectionStatus.PENDING_HUMAN_SELECTION
    assert packet.selected_candidate_id is None
    assert packet.approval_status is ReviewApprovalStatus.UNAPPROVED
    assert candidate.candidate_id in {item.candidate_id for item in packet.candidate_options}
    assert packet.semantic_feasibility_status == "FEASIBLE"
    assert packet.execution_readiness_status == "BLOCKED"
    assert set(packet.readiness_blockers) >= {
        "ARTIFACT_RESOLUTION_INCOMPLETE",
        "TARGET_CAPABILITIES_NOT_LIVE_VERIFIED",
    }
    validate_review_packet(packet)


def test_p0b_empty_review_packet_has_no_selection_or_blueprint():
    packet = create_candidate_review_packet(
        workload_id="runtime-p0b",
        evaluations=(),
        target=_declared_target(),
        artifact_resolution_status="BLOCKED",
        created_at=NOW,
    )
    assert packet.selection_available is False
    assert packet.semantic_feasibility_status == "BLOCKED"
    assert packet.selected_candidate_id is None
    validate_review_packet(packet)
    with pytest.raises(ValueError):
        build_blueprint_preview(
            packet,
            candidate_id="missing",
            workload_snapshot_id="snapshot",
            source_capability_passport_id="source",
            target_capability_passport_id="target",
            artifact_manifest_id="manifest",
            created_at=NOW,
        )


def test_preview_is_unapproved_and_not_authorized():
    preview = _preview()
    assert preview.selection_status is ReviewSelectionStatus.PENDING_HUMAN_SELECTION
    assert preview.approval_status is ReviewApprovalStatus.UNAPPROVED
    assert preview.human_selection_required is True
    assert preview.execution_authorized is False
    assert preview.blueprint.execution_mode is ExecutionMode.ADVISORY
    validate_blueprint_preview(preview)


def test_selection_requires_explicit_id_and_valid_actor_reason():
    packet, candidate = _p0c_packet()
    selection = create_candidate_selection(
        packet,
        selected_candidate_id=candidate.candidate_id,
        selected_by="human-reviewer",
        selected_at=NOW,
        reason="explicitly selected for review",
    )
    assert selection.selected_candidate_id == candidate.candidate_id
    with pytest.raises(CORAValidationError):
        create_candidate_selection(
            packet,
            selected_candidate_id="not-offered",
            selected_by="human-reviewer",
            selected_at=NOW,
            reason="invalid",
        )
    with pytest.raises(ValidationError):
        CandidateSelection(
            selected_candidate_id=candidate.candidate_id,
            selected_by="",
            selected_at=NOW,
            reason="reason",
        )
    with pytest.raises(ValidationError):
        CandidateSelection(
            selected_candidate_id=candidate.candidate_id,
            selected_by="human-reviewer",
            selected_at=NOW,
            reason="",
        )


def test_blueprint_builder_requires_selection_and_hash_is_stable():
    packet, candidate = _p0c_packet()
    with pytest.raises(TypeError):
        build_execution_blueprint(  # type: ignore[call-arg]
            packet,
            workload_snapshot_id="snapshot",
            source_capability_passport_id="source",
            target_capability_passport_id="target",
            artifact_manifest_id="manifest",
            execution_mode=ExecutionMode.EXECUTION,
        )
    selection = create_candidate_selection(
        packet,
        selected_candidate_id=candidate.candidate_id,
        selected_by="human-reviewer",
        selected_at=NOW,
        reason="explicit decision",
    )
    blueprint = build_execution_blueprint(
        packet,
        selection,
        workload_snapshot_id="snapshot",
        source_capability_passport_id="source",
        target_capability_passport_id="target",
        artifact_manifest_id="manifest",
        execution_mode=ExecutionMode.ADVISORY,
        created_at=NOW,
    )
    assert blueprint.canonical_hash == blueprint_hash(blueprint)
    assert blueprint_hash(blueprint) == blueprint_hash(blueprint)
    changed = blueprint.model_copy(update={"readiness_blockers": ("MATERIAL_CHANGE",), "canonical_hash": None})
    assert blueprint_hash(changed) != blueprint_hash(blueprint)


def test_preparation_authorization_is_separate_from_blocked_execution_authorization():
    packet, candidate, artifact_plan = _conversion_packet()
    selection = create_candidate_selection(
        packet,
        selected_candidate_id=candidate.candidate_id,
        selected_by="human-reviewer",
        selected_at=NOW,
        reason="explicit preparation review",
    )
    blueprint = build_execution_blueprint(
        packet,
        selection,
        workload_snapshot_id="snapshot",
        source_capability_passport_id="source",
        target_capability_passport_id="target:preparation",
        artifact_manifest_id="manifest",
        artifact_resolution_plan_id=artifact_plan.plan_id,
        execution_mode=ExecutionMode.EXECUTION,
        created_at=NOW,
    )

    assert blueprint.execution_readiness == "BLOCKED"
    assert "CONTAINER_CONVERSION_PENDING" in blueprint.readiness_blockers

    authorization = create_preparation_authorization(
        blueprint,
        artifact_plan,
        decision=ApprovalDecision.APPROVED,
        authorized_by="preparation-reviewer",
        authorized_at=NOW,
        reason="authorize only the planned conversion action",
    )
    preparation = authorize_artifact_preparation(
        blueprint,
        artifact_plan,
        authorization,
    )
    assert preparation.status.value == "AUTHORIZED"
    assert preparation.authorized_actions == (ArtifactAction.CONVERT_CONTAINER,)

    execution = authorize_execution(blueprint, None)
    assert execution.status is ExecutionAuthorizationStatus.BLOCKED
    assert "APPROVAL_REQUIRED" in execution.reasons
    assert "CONTAINER_CONVERSION_PENDING" in execution.reasons


def test_preparation_authorization_fails_closed_without_matching_authority():
    packet, candidate, artifact_plan = _conversion_packet()
    selection = create_candidate_selection(
        packet,
        selected_candidate_id=candidate.candidate_id,
        selected_by="human-reviewer",
        selected_at=NOW,
        reason="explicit preparation review",
    )
    blueprint = build_execution_blueprint(
        packet,
        selection,
        workload_snapshot_id="snapshot",
        source_capability_passport_id="source",
        target_capability_passport_id="target:preparation",
        artifact_manifest_id="manifest",
        artifact_resolution_plan_id=artifact_plan.plan_id,
        execution_mode=ExecutionMode.EXECUTION,
        created_at=NOW,
    )

    missing = authorize_artifact_preparation(blueprint, artifact_plan, None)
    assert missing.status.value == "BLOCKED"
    assert "PREPARATION_AUTHORIZATION_REQUIRED" in missing.reasons

    authorization = create_preparation_authorization(
        blueprint,
        artifact_plan,
        decision=ApprovalDecision.APPROVED,
        authorized_by="preparation-reviewer",
        authorized_at=NOW,
        reason="authorize only the planned conversion action",
    )
    tampered = authorization.model_copy(
        update={"blueprint_hash": "0" * 64}
    )
    blocked = authorize_artifact_preparation(blueprint, artifact_plan, tampered)
    assert blocked.status.value == "BLOCKED"
    assert "PREPARATION_AUTHORIZATION_HASH_MISMATCH" in blocked.reasons

    rejected = authorization.model_copy(update={"decision": ApprovalDecision.REJECTED})
    denied = authorize_artifact_preparation(blueprint, artifact_plan, rejected)
    assert denied.status.value == "DENIED"
    assert denied.reasons == ("PREPARATION_AUTHORIZATION_REJECTED",)


def test_yaml_json_parity_and_pdf_review_markings():
    preview = _preview()
    yaml_value = render_blueprint_preview_yaml(preview)
    json_value = render_blueprint_preview_json(preview)
    from_yaml = load_blueprint_yaml(yaml_value)
    from_json = load_blueprint_json(json_value)
    assert from_yaml.model_dump(mode="json") == from_json.model_dump(mode="json")
    assert from_yaml.canonical_hash == preview.blueprint.canonical_hash
    pdf = render_blueprint_pdf(preview)
    assert pdf.startswith(b"%PDF-1.4")
    assert b"NOT APPROVED" in pdf
    assert b"NOT EXECUTION READY" in pdf
    assert preview.blueprint.canonical_hash.encode("ascii") in pdf
    assert pdf_sha256(pdf) != preview.blueprint.canonical_hash
    request = render_human_decision_request(preview)
    assert "HUMAN_ACTION_REQUIRED=SELECT_OR_REJECT" in request
    assert "Approval of this advisory blueprint does not authorize execution" in request


def test_approval_exact_hash_binding_and_stale_change_detection():
    preview = _preview(ExecutionMode.EXECUTION)
    approval = create_approval_record(
        preview.blueprint,
        decision=ApprovalDecision.APPROVED,
        approved_or_rejected_by="human-reviewer",
        decided_at=NOW,
        reason="explicit synthetic governance test",
    )
    validate_approval_binding(preview.blueprint, approval)
    changed_unsigned = preview.blueprint.model_copy(update={"selected_candidate": preview.blueprint.selected_candidate.model_copy(update={"rank_count": 4}), "canonical_hash": None})
    changed = changed_unsigned.model_copy(update={"canonical_hash": blueprint_hash(changed_unsigned)})
    with pytest.raises(ApprovalError):
        validate_approval_binding(changed, approval)
    approval_request = render_approval_request(preview.blueprint)
    assert "HUMAN_ACTION_REQUIRED=APPROVE_OR_REJECT" in approval_request
    assert "APPROVAL_STATUS=UNAPPROVED" in approval_request


def test_current_p0c_approval_cannot_authorize_blocked_advisory_plan():
    preview = _preview()
    approval = create_approval_record(
        preview.blueprint,
        decision=ApprovalDecision.APPROVED,
        approved_or_rejected_by="human-reviewer",
        decided_at=NOW,
        reason="explicit but non-authorizing review decision",
    )
    result = authorize_execution(preview.blueprint, approval)
    assert result.status is ExecutionAuthorizationStatus.BLOCKED
    assert {"ADVISORY_EXECUTION_BLOCKED", "ARTIFACT_RESOLUTION_INCOMPLETE", "TARGET_CAPABILITIES_NOT_LIVE_VERIFIED"} <= set(result.reasons)


def test_synthetic_ready_fixture_requires_and_accepts_exact_approval():
    target = _target("synthetic-ready")
    candidate = generate_candidates(_collective(2), target, created_at=NOW).candidates[0]
    evaluation = evaluate_candidate(candidate, _collective(2), target, artifact_plan=_resolved_artifacts(), validated_at=NOW)
    packet = create_candidate_review_packet(
        workload_id="synthetic-ready-workload",
        evaluations=(evaluation,),
        target=target,
        artifact_resolution_status="RESOLVED",
        created_at=NOW,
    )
    selection = create_candidate_selection(
        packet,
        selected_candidate_id=candidate.candidate_id,
        selected_by="synthetic-human",
        selected_at=NOW,
        reason="synthetic explicit selection",
    )
    blueprint = build_execution_blueprint(
        packet,
        selection,
        workload_snapshot_id="synthetic-snapshot",
        source_capability_passport_id="source",
        target_capability_passport_id="target",
        artifact_manifest_id="manifest",
        execution_mode=ExecutionMode.EXECUTION,
        artifact_resolution_plan_id="resolution-complete",
        created_at=NOW,
    )
    assert blueprint.execution_readiness == "READY"
    assert authorize_execution(blueprint, None).status is ExecutionAuthorizationStatus.BLOCKED
    approval = create_approval_record(
        blueprint,
        decision=ApprovalDecision.APPROVED,
        approved_or_rejected_by="synthetic-human",
        decided_at=NOW,
        reason="synthetic exact approval",
    )
    assert authorize_execution(blueprint, approval).status is ExecutionAuthorizationStatus.AUTHORIZED
    rejected = create_approval_record(
        blueprint,
        decision=ApprovalDecision.REJECTED,
        approved_or_rejected_by="synthetic-human",
        decided_at=NOW,
        reason="synthetic rejection",
    )
    assert authorize_execution(blueprint, rejected).status is ExecutionAuthorizationStatus.DENIED


def test_explicit_state_machine_governance_transitions_only():
    machine = CORAStateMachine(execution_mode=ExecutionMode.EXECUTION, clock=lambda: NOW)
    path = [
        ExecutionState.DISCOVERING, ExecutionState.DISCOVERED, ExecutionState.ANALYZING,
        ExecutionState.ANALYZED, ExecutionState.RESOLVING_ARTIFACTS, ExecutionState.ARTIFACTS_RESOLVED,
        ExecutionState.PLANNING, ExecutionState.PLAN_OPTIONS_READY, ExecutionState.AWAITING_SELECTION,
    ]
    for state in path:
        machine.transition(state, actor="test", reason="explicit test step", correlation_id="governance", timestamp=NOW)
    packet, candidate = _p0c_packet()
    selection = create_candidate_selection(packet, selected_candidate_id=candidate.candidate_id, selected_by="human", selected_at=NOW, reason="select")
    transition_after_selection(machine, selection, actor="human", reason="explicit selection", correlation_id="governance", timestamp=NOW)
    machine.transition(ExecutionState.BLUEPRINT_READY, actor="system", reason="blueprint built", correlation_id="governance", timestamp=NOW)
    machine.transition(ExecutionState.AWAITING_APPROVAL, actor="system", reason="approval requested", correlation_id="governance", timestamp=NOW)
    approval = create_approval_record(_preview().blueprint, decision=ApprovalDecision.APPROVED, approved_or_rejected_by="human", decided_at=NOW, reason="approval test")
    transition_after_approval(machine, approval, actor="human", reason="explicit approval", correlation_id="governance", timestamp=NOW)
    assert machine.state is ExecutionState.APPROVED
