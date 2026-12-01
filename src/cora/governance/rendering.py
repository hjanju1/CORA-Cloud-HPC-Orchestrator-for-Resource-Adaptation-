"""Deterministic YAML, JSON, and human-readable PDF representations."""

from __future__ import annotations

import hashlib
import json
from typing import Any

import yaml

from cora.core.canonical import canonical_json_bytes
from cora.core.models import ExecutionBlueprint

from .models import CandidateReviewPacket, ExecutionBlueprintPreview
from .models import HumanDecisionRequest


def _jsonable(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    return value


def render_review_packet_json(packet: CandidateReviewPacket) -> str:
    return canonical_json_bytes(packet).decode("utf-8")


def render_review_packet_yaml(packet: CandidateReviewPacket) -> str:
    return yaml.safe_dump(_jsonable(packet), allow_unicode=True, sort_keys=True, default_flow_style=False)


def render_blueprint_preview_json(preview: ExecutionBlueprintPreview) -> str:
    return canonical_json_bytes(preview).decode("utf-8")


def render_blueprint_preview_yaml(preview: ExecutionBlueprintPreview) -> str:
    return yaml.safe_dump(_jsonable(preview), allow_unicode=True, sort_keys=True, default_flow_style=False)


def render_human_decision_request(
    preview: ExecutionBlueprintPreview,
    *,
    human_action_required: str | None = None,
    note: str | None = None,
) -> str:
    blueprint = preview.blueprint
    action = human_action_required or (
        "SELECT_OR_REJECT"
        if preview.selection_status.value == "PENDING_HUMAN_SELECTION"
        else "APPROVE_OR_REJECT"
    )
    default_note = (
        "Select or reject this candidate/blueprint. Approval of this advisory blueprint does not authorize execution because execution readiness remains blocked."
        if action == "SELECT_OR_REJECT"
        else "Approve or reject this selected blueprint. Approval authorizes only the governed action scope; execution remains blocked until readiness and artifact integrity gates pass."
    )
    request = HumanDecisionRequest(
        candidate_id=preview.candidate_id,
        candidate_family=blueprint.selected_candidate.candidate_family.value if blueprint.selected_candidate.candidate_family else "UNKNOWN",
        blueprint_id=blueprint.blueprint_id,
        blueprint_hash=blueprint.canonical_hash or "0" * 64,
        semantic_feasibility=blueprint.feasibility_result.status.value,
        execution_readiness=blueprint.execution_readiness,
        readiness_blockers=blueprint.readiness_blockers,
        target_capability_provenance=blueprint.target_capability_provenance,
        target_live_verified=blueprint.target_live_verified,
        artifact_resolution_status=blueprint.artifact_resolution_status or "UNKNOWN",
        execution_mode=blueprint.execution_mode.value,
        human_action_required=action,
        note=note or default_note,
    )
    lines = [
        f"CANDIDATE_ID={request.candidate_id}",
        f"CANDIDATE_FAMILY={request.candidate_family}",
        f"BLUEPRINT_ID={request.blueprint_id}",
        f"BLUEPRINT_HASH={request.blueprint_hash}",
        f"SEMANTIC_FEASIBILITY={request.semantic_feasibility}",
        f"EXECUTION_READINESS={request.execution_readiness}",
        f"READINESS_BLOCKERS={','.join(request.readiness_blockers) or 'NONE'}",
        f"TARGET_CAPABILITY_PROVENANCE={','.join(request.target_capability_provenance) or 'UNKNOWN'}",
        f"TARGET_LIVE_VERIFIED={request.target_live_verified}",
        f"ARTIFACT_RESOLUTION_STATUS={request.artifact_resolution_status}",
        f"EXECUTION_MODE={request.execution_mode}",
        f"HUMAN_ACTION_REQUIRED={request.human_action_required}",
        "NOTE:",
        request.note,
    ]
    return "\n".join(lines) + "\n"


def render_approval_request(blueprint: ExecutionBlueprint) -> str:
    """Render an approval request for an already selected blueprint."""

    preview = ExecutionBlueprintPreview(
        blueprint=blueprint,
        selection_status="SELECTED",
        approval_status="UNAPPROVED",
        human_selection_required=False,
        execution_authorized=False,
    )
    request = render_human_decision_request(
        preview,
        human_action_required="APPROVE_OR_REJECT",
    )
    return request + "APPROVAL_STATUS=UNAPPROVED\n"


def load_blueprint_json(value: str) -> ExecutionBlueprint:
    payload = json.loads(value)
    return ExecutionBlueprint.model_validate(payload["blueprint"] if "blueprint" in payload else payload)


def load_blueprint_yaml(value: str) -> ExecutionBlueprint:
    payload = yaml.safe_load(value)
    return ExecutionBlueprint.model_validate(payload["blueprint"] if "blueprint" in payload else payload)


def render_blueprint_pdf(
    preview: ExecutionBlueprintPreview,
    *,
    additional_lines: tuple[str, ...] = (),
    execution_status_lines: tuple[str, ...] | None = None,
) -> bytes:
    blueprint = preview.blueprint
    blockers = ", ".join(blueprint.readiness_blockers) or "NONE"
    target_status = "YES" if blueprint.target_live_verified is True else "NO" if blueprint.target_live_verified is False else "UNKNOWN"
    artifact_status = blueprint.artifact_resolution_status or "UNKNOWN"
    if blueprint.execution_mode.value == "EXECUTION":
        readiness = blueprint.execution_readiness
    else:
        readiness = "READY" if blueprint.execution_readiness == "READY" else "NOT EXECUTION READY"
    status_lines = execution_status_lines if execution_status_lines is not None else (
        "NOT STAGED",
        "NOT TRANSFERRED",
        "CONTAINER NOT CONVERTED",
        "NOT SUBMITTED",
        "NOT RUN",
    )
    lines = [
        "CORA Execution Blueprint",
        f"Blueprint ID: {blueprint.blueprint_id}",
        f"Blueprint Version: {blueprint.blueprint_version}",
        f"Canonical Hash: {blueprint.canonical_hash}",
        f"Execution Mode: {blueprint.execution_mode.value}",
        f"Candidate Family: {blueprint.selected_candidate.candidate_family.value if blueprint.selected_candidate.candidate_family else 'UNKNOWN'}",
        f"Scheduler Architecture: {blueprint.selected_candidate.scheduler_shape or 'UNKNOWN'}",
        f"Application Architecture: {blueprint.selected_candidate.application_parallelism or 'UNKNOWN'}",
        f"Rank Count: {blueprint.selected_candidate.rank_count or 'N/A'}",
        f"Semantic Feasibility: {blueprint.feasibility_result.status.value}",
        f"Execution Readiness: {readiness}",
        f"Readiness Blockers: {blockers}",
        f"Target Live Verified: {target_status}",
        f"Artifact Resolution Status: {artifact_status}",
        f"Selection Status: {preview.selection_status.value}",
        f"Approval Status: {preview.approval_status.value}",
        (
            "PENDING HUMAN EXECUTION APPROVAL"
            if blueprint.execution_mode.value == "EXECUTION"
            else "NOT APPROVED"
        ),
        status_lines if blueprint.execution_mode.value == "EXECUTION" else (
            "NOT EXECUTION READY" if readiness != "READY" else "EXECUTION READINESS REQUIRES GOVERNANCE GATES",
        ),
        *additional_lines,
        "Security/Governance: human selection and approval are required; no execution authority is present.",
    ]
    flattened = [item for line in lines for item in (line if isinstance(line, tuple) else (line,))]
    return _minimal_pdf(flattened)


def pdf_sha256(pdf: bytes) -> str:
    return hashlib.sha256(pdf).hexdigest()


def _minimal_pdf(lines: list[str]) -> bytes:
    content_lines = [b"BT", b"/F1 10 Tf", b"50 760 Td"]
    for line in lines:
        safe = line.encode("ascii", "replace").replace(b"\\", b"\\\\").replace(b"(", b"\\(").replace(b")", b"\\)")
        content_lines.append(b"(" + safe + b") Tj")
        content_lines.append(b"0 -14 Td")
    content_lines.append(b"ET")
    stream = b"\n".join(content_lines) + b"\n"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length " + str(len(stream)).encode("ascii") + b" >>\nstream\n" + stream + b"endstream",
    ]
    output = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for index, body in enumerate(objects, start=1):
        offsets.append(len(output))
        output.extend(f"{index} 0 obj\n".encode("ascii"))
        output.extend(body)
        output.extend(b"\nendobj\n")
    xref_offset = len(output)
    output.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    output.extend(b"0000000000 65535 f\n")
    for offset in offsets[1:]:
        output.extend(f"{offset:010d} 00000 n\n".encode("ascii"))
    output.extend(f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n".encode("ascii"))
    return bytes(output)
