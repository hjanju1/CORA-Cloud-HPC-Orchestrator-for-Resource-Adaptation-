"""Review invariants and explicit state-machine integration helpers."""

from __future__ import annotations

from datetime import datetime

from cora.core.enums import ApprovalDecision, ExecutionState
from cora.core.errors import CORAValidationError
from cora.core.models import ApprovalRecord, CandidateSelection
from cora.core.state_machine import CORAStateMachine

from .models import CandidateReviewPacket, ExecutionBlueprintPreview


def validate_review_packet(packet: CandidateReviewPacket) -> None:
    if packet.selection_status.value != "PENDING_HUMAN_SELECTION":
        raise CORAValidationError("new review packet must remain pending human selection")
    if packet.selected_candidate_id is not None:
        raise CORAValidationError("review packet cannot carry an implicit selection")
    if packet.approval_status.value != "UNAPPROVED":
        raise CORAValidationError("review packet cannot carry an approval")
    if packet.selection_available != bool(packet.candidate_options):
        raise CORAValidationError("selection availability does not match offered candidates")


def validate_blueprint_preview(preview: ExecutionBlueprintPreview) -> None:
    if preview.selection_status.value != "PENDING_HUMAN_SELECTION":
        raise CORAValidationError("preview must remain pending human selection")
    if preview.approval_status.value != "UNAPPROVED":
        raise CORAValidationError("preview must remain unapproved")
    if preview.execution_authorized:
        raise CORAValidationError("preview cannot be execution-authorized")


def transition_after_selection(
    machine: CORAStateMachine,
    selection: CandidateSelection,
    *,
    actor: str,
    reason: str,
    correlation_id: str,
    timestamp: datetime | None = None,
) -> None:
    if machine.state is not ExecutionState.AWAITING_SELECTION:
        raise CORAValidationError("selection transition requires AWAITING_SELECTION")
    machine.transition(
        ExecutionState.SELECTED,
        actor=actor,
        reason=reason,
        correlation_id=correlation_id,
        timestamp=timestamp,
    )


def transition_after_approval(
    machine: CORAStateMachine,
    approval: ApprovalRecord,
    *,
    actor: str,
    reason: str,
    correlation_id: str,
    timestamp: datetime | None = None,
) -> None:
    if approval.decision is not ApprovalDecision.APPROVED:
        raise CORAValidationError("only an explicit APPROVED decision can enter APPROVED")
    if machine.state is not ExecutionState.AWAITING_APPROVAL:
        raise CORAValidationError("approval transition requires AWAITING_APPROVAL")
    machine.transition(
        ExecutionState.APPROVED,
        actor=actor,
        reason=reason,
        correlation_id=correlation_id,
        timestamp=timestamp,
    )
