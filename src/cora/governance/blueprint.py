"""Explicit-selection blueprint construction and preview generation."""

from __future__ import annotations

from datetime import datetime

from cora.artifacts.resolution import ArtifactResolutionPlan
from cora.core.canonical import blueprint_hash, sha256_digest
from cora.core.enums import ExecutionMode
from cora.core.models import CandidateSelection, ExecutionBlueprint
from cora.feasibility.models import CandidateEvaluation

from .models import CandidateReviewPacket, ExecutionBlueprintPreview, ReviewApprovalStatus, ReviewSelectionStatus
from .selection import validate_selection


def build_blueprint_preview(
    packet: CandidateReviewPacket,
    *,
    candidate_id: str,
    workload_snapshot_id: str,
    source_capability_passport_id: str,
    target_capability_passport_id: str,
    artifact_manifest_id: str,
    execution_mode: ExecutionMode = ExecutionMode.ADVISORY,
    workload_ir_id: str | None = None,
    semantic_analysis_id: str | None = None,
    artifact_resolution_plan_id: str | None = None,
    provider_execution_plan_id: str | None = None,
    provider_rendered_script_sha256: str | None = None,
    control_endpoint: str | None = None,
    transfer_endpoint: str | None = None,
    transfer_user: str | None = None,
    target_staging_root: str | None = None,
    created_at: datetime | None = None,
    created_by: str = "cora-04a-preview",
) -> ExecutionBlueprintPreview:
    """Create a preview for an explicitly named option, without selecting it."""

    evaluation = _evaluation_for(packet, candidate_id)
    blueprint = _build_unsigned_blueprint(
        packet=packet,
        candidate_id=candidate_id,
        evaluation=evaluation,
        workload_snapshot_id=workload_snapshot_id,
        source_capability_passport_id=source_capability_passport_id,
        target_capability_passport_id=target_capability_passport_id,
        artifact_manifest_id=artifact_manifest_id,
        execution_mode=execution_mode,
        workload_ir_id=workload_ir_id,
        semantic_analysis_id=semantic_analysis_id,
        artifact_resolution_plan_id=artifact_resolution_plan_id,
        provider_execution_plan_id=provider_execution_plan_id,
        provider_rendered_script_sha256=provider_rendered_script_sha256,
        control_endpoint=control_endpoint,
        transfer_endpoint=transfer_endpoint,
        transfer_user=transfer_user,
        target_staging_root=target_staging_root,
        created_at=created_at,
        created_by=created_by,
        selection_status=ReviewSelectionStatus.PENDING_HUMAN_SELECTION.value,
        approval_status=ReviewApprovalStatus.UNAPPROVED.value,
    )
    return ExecutionBlueprintPreview(blueprint=blueprint)


def build_execution_blueprint(
    packet: CandidateReviewPacket,
    selection: CandidateSelection,
    *,
    workload_snapshot_id: str,
    source_capability_passport_id: str,
    target_capability_passport_id: str,
    artifact_manifest_id: str,
    execution_mode: ExecutionMode,
    workload_ir_id: str | None = None,
    semantic_analysis_id: str | None = None,
    artifact_resolution_plan_id: str | None = None,
    provider_execution_plan_id: str | None = None,
    provider_rendered_script_sha256: str | None = None,
    control_endpoint: str | None = None,
    transfer_endpoint: str | None = None,
    transfer_user: str | None = None,
    target_staging_root: str | None = None,
    created_at: datetime | None = None,
    created_by: str = "cora-04a-selection",
) -> ExecutionBlueprint:
    """Build a blueprint only from a separately supplied human selection."""

    evaluation = _evaluation_for(packet, selection.selected_candidate_id)
    candidate = validate_selection(
        selection.selected_candidate_id,
        (item.candidate for item in packet.candidate_options),
    )
    if candidate.candidate_id != evaluation.candidate.candidate_id:
        raise ValueError("candidate evaluation mismatch")
    return _build_unsigned_blueprint(
        packet=packet,
        candidate_id=selection.selected_candidate_id,
        evaluation=evaluation,
        workload_snapshot_id=workload_snapshot_id,
        source_capability_passport_id=source_capability_passport_id,
        target_capability_passport_id=target_capability_passport_id,
        artifact_manifest_id=artifact_manifest_id,
        execution_mode=execution_mode,
        workload_ir_id=workload_ir_id,
        semantic_analysis_id=semantic_analysis_id,
        artifact_resolution_plan_id=artifact_resolution_plan_id,
        provider_execution_plan_id=provider_execution_plan_id,
        provider_rendered_script_sha256=provider_rendered_script_sha256,
        control_endpoint=control_endpoint,
        transfer_endpoint=transfer_endpoint,
        transfer_user=transfer_user,
        target_staging_root=target_staging_root,
        created_at=created_at,
        created_by=created_by,
        selection_status=ReviewSelectionStatus.SELECTED.value,
        approval_status=ReviewApprovalStatus.UNAPPROVED.value,
    )


def _evaluation_for(packet: CandidateReviewPacket, candidate_id: str) -> CandidateEvaluation:
    for evaluation in packet.candidate_options:
        if evaluation.candidate.candidate_id == candidate_id:
            return evaluation
    raise ValueError(f"candidate {candidate_id!r} is not in review packet")


def _build_unsigned_blueprint(
    *,
    packet: CandidateReviewPacket,
    candidate_id: str,
    evaluation: CandidateEvaluation,
    workload_snapshot_id: str,
    source_capability_passport_id: str,
    target_capability_passport_id: str,
    artifact_manifest_id: str,
    execution_mode: ExecutionMode,
    workload_ir_id: str | None,
    semantic_analysis_id: str | None,
    artifact_resolution_plan_id: str | None,
    provider_execution_plan_id: str | None,
    provider_rendered_script_sha256: str | None,
    control_endpoint: str | None,
    transfer_endpoint: str | None,
    transfer_user: str | None,
    target_staging_root: str | None,
    created_at: datetime | None,
    created_by: str,
    selection_status: str,
    approval_status: str,
) -> ExecutionBlueprint:
    if candidate_id != evaluation.candidate.candidate_id:
        raise ValueError("candidate ID does not match evaluation")
    unsigned = ExecutionBlueprint(
        blueprint_id=f"blueprint-{packet.review_id}-{candidate_id}",
        workload_snapshot_id=workload_snapshot_id,
        workload_ir_id=workload_ir_id,
        semantic_analysis_id=semantic_analysis_id or packet.review_id,
        source_capability_passport_id=source_capability_passport_id,
        target_capability_passport_id=target_capability_passport_id,
        artifact_manifest_id=artifact_manifest_id,
        artifact_resolution_plan_id=artifact_resolution_plan_id,
        provider_execution_plan_id=provider_execution_plan_id,
        provider_rendered_script_sha256=provider_rendered_script_sha256,
        control_endpoint=control_endpoint,
        transfer_endpoint=transfer_endpoint,
        transfer_user=transfer_user,
        target_staging_root=target_staging_root,
        selected_candidate=evaluation.candidate,
        feasibility_result=evaluation.semantic_feasibility,
        execution_readiness=evaluation.execution_readiness.value,
        readiness_blockers=evaluation.readiness_blockers,
        artifact_resolution_status=packet.artifact_resolution_status,
        target_capability_provenance=packet.target_capability_provenance,
        target_live_verified=packet.target_live_verified,
        execution_mode=execution_mode,
        selection_status=selection_status,
        approval_status=approval_status,
        created_at=created_at or packet.created_at,
        created_by=created_by,
    )
    return unsigned.model_copy(update={"canonical_hash": blueprint_hash(unsigned)})


def review_id_for(workload_id: str, evaluations: tuple[CandidateEvaluation, ...]) -> str:
    return "review-" + sha256_digest({
        "workload_id": workload_id,
        "candidates": [item.model_dump(mode="python") for item in evaluations],
    })[:24]
