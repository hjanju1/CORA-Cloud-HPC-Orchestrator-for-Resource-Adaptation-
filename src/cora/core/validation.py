"""Fail-closed validation of governance and contract relationships."""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from .canonical import assert_blueprint_hash, blueprint_hash
from .enums import ApprovalDecision, ExecutionMode, ExecutionState, FeasibilityStatus
from .errors import ApprovalError, CORAValidationError
from .models import (
    ApprovalRecord,
    CandidateSelection,
    ExecutionBlueprint,
    FeasibilityResult,
    HPCArchitectureCandidate,
    WorkloadIR,
)


def validate_selected_candidate(
    selection: CandidateSelection,
    candidates: Iterable[HPCArchitectureCandidate],
) -> HPCArchitectureCandidate:
    candidate_map = {candidate.candidate_id: candidate for candidate in candidates}
    try:
        return candidate_map[selection.selected_candidate_id]
    except KeyError as error:
        raise CORAValidationError(
            f"selected candidate {selection.selected_candidate_id!r} is not in candidate set"
        ) from error


def validate_feasibility(
    candidate: HPCArchitectureCandidate,
    result: FeasibilityResult,
) -> None:
    if result.candidate_id != candidate.candidate_id:
        raise CORAValidationError("feasibility result references a different candidate")
    if result.status is FeasibilityStatus.INFEASIBLE:
        raise CORAValidationError("an infeasible candidate cannot be authorized")


def validate_blueprint(blueprint: ExecutionBlueprint) -> str:
    expected = blueprint_hash(blueprint)
    if blueprint.canonical_hash is None:
        raise CORAValidationError("blueprint must carry a canonical hash")
    assert_blueprint_hash(blueprint)
    if blueprint.selected_candidate.candidate_id != blueprint.feasibility_result.candidate_id:
        raise CORAValidationError("blueprint candidate and feasibility result do not match")
    validate_feasibility(blueprint.selected_candidate, blueprint.feasibility_result)
    return expected


def validate_approval(blueprint: ExecutionBlueprint, approval: ApprovalRecord) -> None:
    if approval.blueprint_id != blueprint.blueprint_id:
        raise ApprovalError("approval references a different blueprint")
    if approval.blueprint_hash != blueprint_hash(blueprint):
        raise ApprovalError("approval is stale because its blueprint hash differs")
    validate_blueprint(blueprint)
    if approval.decision is not ApprovalDecision.APPROVED:
        raise ApprovalError("rejected blueprint cannot be executed")


def validate_execution_authorization(
    blueprint: ExecutionBlueprint,
    approval: ApprovalRecord | None,
    state: ExecutionState,
) -> None:
    if blueprint.execution_mode is not ExecutionMode.EXECUTION:
        raise ApprovalError("only EXECUTION mode can authorize execution")
    if state not in {
        ExecutionState.APPROVED,
        ExecutionState.STAGING,
        ExecutionState.STAGED,
        ExecutionState.VALIDATING,
        ExecutionState.READY_TO_EXECUTE,
        ExecutionState.SUBMITTING,
        ExecutionState.SUBMITTED,
        ExecutionState.RUNNING,
        ExecutionState.COLLECTING,
        ExecutionState.VERIFYING,
    }:
        raise ApprovalError(f"state {state} is not an executable lifecycle state")
    if approval is None:
        raise ApprovalError("explicit approval is required before execution")
    validate_approval(blueprint, approval)


def workload_ir_from_semantic_contract(contract: Mapping[str, object]) -> WorkloadIR:
    """Load known P0-D ground truth into WorkloadIR shape; do not infer."""

    try:
        return WorkloadIR.from_semantic_contract(contract)
    except (KeyError, TypeError, ValueError) as error:
        raise CORAValidationError("semantic contract cannot populate WorkloadIR") from error
