"""Governed final authorization, submission, monitoring, and result evidence.

This module is deliberately a governance wrapper around the existing MN5
provider actions.  It does not render a second Slurm engine and it never
submits, monitors, or reads target state unless an operator invokes the
corresponding command.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.models import require_sha256, require_utc

from .execution import MN5ExecutionActions, SchedulerObservation, parse_job_id
from .final_readiness import (
    ExecutionApprovalPacket,
    FinalExecutionAuthorization,
    FinalExecutionReadiness,
    FinalExecutionSpecification,
    FinalReadinessValidationError,
    ReadinessCheck,
    assert_canonical_hash,
    validate_final_script,
)
from .models import MN5ProviderConfig


class ExecutionGovernanceError(ValueError):
    """A final execution action cannot pass its immutable governance gates."""


_APPROVAL_REQUEST_FILENAME = re.compile(r"^(?P<revision>[0-9]+)-execution-approval-request\.json$")
_EXECUTION_CORRECTION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]*")
EXECUTION_AUTHORIZATION_CORRECTIONS_DIRNAME = "execution-authorization-corrections"
EXECUTION_AUTHORIZATION_CORRECTION_AUTH_NAME = "authorization-correction.json"
EXECUTION_AUTHORIZATION_CORRECTION_RESULT_NAME = "authorization-correction-result.json"
RUNTIME_GUARD_POLICY = "ACKNOWLEDGE_RUNTIME_GUARDS"
DEFERRABLE_RUNTIME_RISKS = frozenset({"NODE_CAPACITY_UNVERIFIED", "COMPUTE_NODE_RUNTIME_UNVERIFIED"})
_RUNTIME_GUARD_FRAGMENTS = (
    "CORA runtime allocation does not match",
    "CORA SingularityCE binary is unavailable on the compute node",
    "CORA target SIF is unavailable on the compute node",
    "CORA output directory is not prepared and writable",
)


def approval_request_revision_from_path(path: Path) -> int:
    match = _APPROVAL_REQUEST_FILENAME.fullmatch(path.name)
    if match is None:
        raise ExecutionGovernanceError(f"invalid approval-request filename: {path.name}")
    return int(match.group("revision"))


def next_approval_request_path(run_path: Path) -> tuple[int, Path]:
    paths = [
        path for path in run_path.glob("*-execution-approval-request.json")
        if _APPROVAL_REQUEST_FILENAME.fullmatch(path.name)
    ]
    revision = max((approval_request_revision_from_path(path) for path in paths), default=19) + 1
    return revision, run_path / f"{revision}-execution-approval-request.json"


def authorization_paths_for_request(request_path: Path) -> tuple[Path, Path]:
    revision = approval_request_revision_from_path(request_path)
    return (
        request_path.with_name(f"{revision}-execution-authorization.json"),
        request_path.with_name(f"{revision}-execution-authorization-result.json"),
    )


def canonical_hash(value: BaseModel) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_hash(value: BaseModel) -> None:
    observed = getattr(value, "canonical_hash", None)
    expected = canonical_hash(value)
    if observed != expected:
        raise ExecutionGovernanceError(f"canonical hash mismatch: expected {expected}, got {observed}")


class ExecutionApprovalRequest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-approval-request/v1"
    request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    candidate_family: str = Field(min_length=1)
    original_blueprint_id: str = Field(min_length=1)
    original_blueprint_hash: str = Field(min_length=64, max_length=64)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_revision: int = Field(ge=1)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    readiness_status: str = Field(min_length=1)
    readiness_findings: tuple[str, ...] = ()
    artifact_readiness: str = Field(min_length=1)
    output_directory_readiness: str = Field(min_length=1)
    scheduler_eligibility: str = Field(min_length=1)
    compute_node_runtime_prerequisites: str = Field(min_length=1)
    execution_plan_validity: str = Field(min_length=1)
    authorization_eligibility: str = Field(min_length=1)
    authorization_policy: str = RUNTIME_GUARD_POLICY
    acknowledgement_required: tuple[str, ...] = ()
    runtime_checks_deferred_to_allocation: tuple[str, ...] = ()
    script_reference: str = Field(min_length=1)
    script_sha256: str = Field(min_length=64, max_length=64)
    source_artifact_reference: str = Field(min_length=1)
    target_sif_path: str = Field(min_length=1)
    target_sif_sha256: str = Field(min_length=64, max_length=64)
    target_id: str = Field(min_length=1)
    target_identity: str = Field(min_length=1)
    control_endpoint: str = Field(min_length=1)
    control_user: str = Field(min_length=1)
    resources: dict[str, Any]
    scheduler: dict[str, Any]
    hold_policy: dict[str, Any]
    output_location: str = Field(min_length=1)
    scientific_configuration: dict[str, Any]
    unverified_runtime_assumptions: tuple[str, ...] = ()
    requested_by: str = Field(min_length=1)
    requested_at: datetime
    reason: str = Field(min_length=1)
    canonical_hash: str | None = None

    _utc_requested_at = field_validator("requested_at")(require_utc)
    _sha_blueprint = field_validator("original_blueprint_hash")(require_sha256)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_sif = field_validator("target_sif_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class ExecutionAuthorizationDecision(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-authorization/v1"
    authorization_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    approval_request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    original_blueprint_id: str = Field(min_length=1)
    original_blueprint_hash: str = Field(min_length=64, max_length=64)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    script_reference: str = Field(min_length=1)
    script_sha256: str = Field(min_length=64, max_length=64)
    target_sif_path: str = Field(min_length=1)
    target_sif_sha256: str = Field(min_length=64, max_length=64)
    target_id: str = Field(min_length=1)
    target_identity: str = Field(min_length=1)
    control_endpoint: str = Field(min_length=1)
    control_user: str = Field(min_length=1)
    output_location: str = Field(min_length=1)
    authorization_policy: str = RUNTIME_GUARD_POLICY
    acknowledged_runtime_risks: tuple[str, ...] = ()
    action_scope: tuple[str, ...] = ()
    decision: str
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)
    canonical_hash: str | None = None

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha_request = field_validator("approval_request_hash")(require_sha256)
    _sha_blueprint = field_validator("original_blueprint_hash")(require_sha256)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_sif = field_validator("target_sif_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class ExecutionAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-authorization-result/v1"
    authorization_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    approval_request_hash: str = Field(min_length=64, max_length=64)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    status: str
    eligibility_status: str = "NOT_ASSESSED"
    acknowledged_runtime_risks: tuple[str, ...] = ()
    reasons: tuple[str, ...] = ()
    evaluated_at: datetime
    canonical_hash: str | None = None

    _utc_evaluated_at = field_validator("evaluated_at")(require_utc)
    _sha_request = field_validator("approval_request_hash")(require_sha256)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class ExecutionAuthorizationCorrection(BaseModel):
    """Append-only human correction for one blocked execution authorization."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-authorization-correction/v1"
    correction_id: str = Field(min_length=1)
    original_authorization_hash: str = Field(min_length=64, max_length=64)
    original_authorization_result_hash: str = Field(min_length=64, max_length=64)
    reviewed_by: str = Field(min_length=1)
    reviewed_at: datetime
    authorization: ExecutionAuthorizationDecision
    canonical_hash: str | None = None

    _utc_reviewed_at = field_validator("reviewed_at")(require_utc)
    _sha_original_authorization = field_validator("original_authorization_hash")(require_sha256)
    _sha_original_result = field_validator("original_authorization_result_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)

    @field_validator("correction_id")
    @classmethod
    def _validate_correction_id(cls, value: str) -> str:
        if _EXECUTION_CORRECTION_ID.fullmatch(value) is None:
            raise ValueError("unsafe execution authorization correction identifier")
        return value

    @field_validator("reviewed_by")
    @classmethod
    def _validate_reviewer(cls, value: str) -> str:
        if value.strip().startswith("<") or len(value.strip()) < 2:
            raise ValueError("reviewed_by must identify a human reviewer")
        return value

    @model_validator(mode="after")
    def _validate_human_scope(self) -> "ExecutionAuthorizationCorrection":
        if self.authorization.reason.strip().startswith("<") or len(self.authorization.reason.strip()) < 12:
            raise ValueError("execution correction approval reason is not meaningful")
        if self.authorization.authorized_by.strip().startswith("<") or len(self.authorization.authorized_by.strip()) < 2:
            raise ValueError("authorized_by must identify a human approver")
        return self


class ExecutionAuthorizationCorrectionResult(BaseModel):
    """Independent validation result for one execution authorization correction."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-authorization-correction-result/v1"
    correction_id: str = Field(min_length=1)
    correction_hash: str = Field(min_length=64, max_length=64)
    original_authorization_hash: str = Field(min_length=64, max_length=64)
    original_authorization_result_hash: str = Field(min_length=64, max_length=64)
    reviewed_by: str = Field(min_length=1)
    reviewed_at: datetime
    authorization_result: ExecutionAuthorizationResult
    canonical_hash: str | None = None

    _utc_reviewed_at = field_validator("reviewed_at")(require_utc)
    _sha_correction = field_validator("correction_hash")(require_sha256)
    _sha_original_authorization = field_validator("original_authorization_hash")(require_sha256)
    _sha_original_result = field_validator("original_authorization_result_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class ExecutionSubmissionEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-submission-evidence/v1"
    attempt_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    authorization_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    approval_request_hash: str = Field(min_length=64, max_length=64)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    script_reference: str = Field(min_length=1)
    script_sha256: str = Field(min_length=64, max_length=64)
    target_id: str = Field(min_length=1)
    control_endpoint: str = Field(min_length=1)
    control_user: str = Field(min_length=1)
    target_identity_observed: str | None = None
    target_user_observed: str | None = None
    command: tuple[str, ...] = ("sbatch",)
    status: str
    job_id: str | None = None
    return_code: int | None = None
    stdout: str = ""
    stderr: str = ""
    failure_reasons: tuple[str, ...] = ()
    started_at: datetime
    finished_at: datetime
    submission_attempts: int = 0
    remote_mutation_performed: bool = False
    application_executed: bool = False
    kubernetes_mutations: int = 0
    canonical_hash: str | None = None

    _utc_started = field_validator("started_at", "finished_at")(require_utc)
    _sha_request = field_validator("approval_request_hash")(require_sha256)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


def execution_authorization_correction_directory(run_path: Path, correction_id: str) -> Path:
    if _EXECUTION_CORRECTION_ID.fullmatch(correction_id) is None:
        raise ExecutionGovernanceError("unsafe execution authorization correction identifier")
    return run_path / EXECUTION_AUTHORIZATION_CORRECTIONS_DIRNAME / correction_id


def _discover_execution_authorization_correction_ids(run_path: Path) -> tuple[str, ...]:
    root = run_path / EXECUTION_AUTHORIZATION_CORRECTIONS_DIRNAME
    if not root.exists():
        return ()
    if root.is_symlink() or not root.is_dir():
        raise ExecutionGovernanceError("execution authorization correction root is not a directory")
    ids: list[str] = []
    for child in root.iterdir():
        if child.is_symlink() or not child.is_dir() or _EXECUTION_CORRECTION_ID.fullmatch(child.name) is None:
            raise ExecutionGovernanceError("invalid execution authorization correction directory")
        ids.append(child.name)
    return tuple(sorted(ids))


def execution_authorization_correction_hash(value: ExecutionAuthorizationCorrection) -> str:
    return canonical_hash(value)


def assert_execution_authorization_correction_hash(value: ExecutionAuthorizationCorrection) -> None:
    expected = execution_authorization_correction_hash(value)
    if value.canonical_hash != expected:
        raise ExecutionGovernanceError(
            f"execution authorization correction hash mismatch: expected {expected}, got {value.canonical_hash}"
        )


def execution_authorization_correction_result_hash(value: ExecutionAuthorizationCorrectionResult) -> str:
    return canonical_hash(value)


def assert_execution_authorization_correction_result_hash(value: ExecutionAuthorizationCorrectionResult) -> None:
    expected = execution_authorization_correction_result_hash(value)
    if value.canonical_hash != expected:
        raise ExecutionGovernanceError(
            f"execution authorization correction result hash mismatch: expected {expected}, got {value.canonical_hash}"
        )


def _execution_authorization_correction_binding_reasons(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    request: ExecutionApprovalRequest,
    authorization: ExecutionAuthorizationDecision,
    *,
    script: str,
) -> set[str]:
    reasons: set[str] = set()
    script_hash = __import__("hashlib").sha256(script.encode("utf-8")).hexdigest()
    bindings = (
        (authorization.approval_request_id, request.request_id, "APPROVAL_REQUEST_BINDING_MISMATCH"),
        (authorization.approval_request_hash, request.canonical_hash, "APPROVAL_REQUEST_HASH_MISMATCH"),
        (authorization.run_id, request.run_id, "RUN_BINDING_MISMATCH"),
        (authorization.candidate_id, request.candidate_id, "CANDIDATE_BINDING_MISMATCH"),
        (authorization.original_blueprint_id, request.original_blueprint_id, "BLUEPRINT_BINDING_MISMATCH"),
        (authorization.original_blueprint_hash, request.original_blueprint_hash, "BLUEPRINT_HASH_MISMATCH"),
        (authorization.specification_id, specification.specification_id, "SPECIFICATION_BINDING_MISMATCH"),
        (authorization.specification_hash, specification.canonical_hash, "SPECIFICATION_HASH_MISMATCH"),
        (authorization.readiness_id, readiness.readiness_id, "READINESS_BINDING_MISMATCH"),
        (authorization.readiness_hash, readiness.canonical_hash, "READINESS_HASH_MISMATCH"),
        (authorization.script_reference, request.script_reference, "SCRIPT_REFERENCE_MISMATCH"),
        (authorization.script_sha256, specification.rendered_script_sha256, "SCRIPT_HASH_MISMATCH"),
        (authorization.script_sha256, script_hash, "SCRIPT_BYTES_HASH_MISMATCH"),
        (authorization.target_sif_path, specification.artifact_binding.target_sif_path, "TARGET_SIF_PATH_MISMATCH"),
        (authorization.target_sif_sha256, specification.artifact_binding.target_sif_sha256, "TARGET_SIF_HASH_MISMATCH"),
        (authorization.target_sif_path, request.target_sif_path, "TARGET_SIF_REQUEST_BINDING_MISMATCH"),
        (authorization.target_sif_sha256, request.target_sif_sha256, "TARGET_SIF_REQUEST_HASH_MISMATCH"),
        (authorization.target_id, request.target_id, "TARGET_ID_MISMATCH"),
        (authorization.target_identity, request.target_identity, "TARGET_IDENTITY_MISMATCH"),
        (authorization.control_endpoint, request.control_endpoint, "TARGET_ENDPOINT_MISMATCH"),
        (authorization.control_user, request.control_user, "TARGET_USER_MISMATCH"),
        (authorization.output_location, request.output_location, "OUTPUT_LOCATION_MISMATCH"),
        (authorization.authorization_policy, request.authorization_policy, "AUTHORIZATION_POLICY_MISMATCH"),
    )
    for observed, expected, reason in bindings:
        if observed != expected:
            reasons.add(reason)
    expected_scope = ("SUBMIT_JOB",) if authorization.decision == "APPROVED" else ()
    if authorization.action_scope != expected_scope:
        reasons.add("SUBMIT_JOB_SCOPE_NOT_EXACT")
    if request.authorization_eligibility != "ELIGIBLE_WITH_RUNTIME_GUARDS":
        reasons.add("ORIGINAL_APPROVAL_REQUEST_NOT_ELIGIBLE_FOR_CORRECTION")
    return reasons


def evaluate_execution_authorization_correction(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    request: ExecutionApprovalRequest,
    original_authorization: ExecutionAuthorizationDecision,
    original_result: ExecutionAuthorizationResult,
    correction: ExecutionAuthorizationCorrection,
    *,
    script: str,
    existing_submission: ExecutionSubmissionEvidence | None = None,
    existing_submissions: tuple[ExecutionSubmissionEvidence, ...] = (),
    enforce_submission_history: bool = True,
    evaluated_at: datetime | None = None,
) -> ExecutionAuthorizationCorrectionResult:
    """Independently validate one append-only correction against live local evidence."""

    reasons: set[str] = set()
    for value, is_new_evidence in (
        (request, True),
        (original_authorization, True),
        (original_result, True),
        (correction, True),
        (specification, False),
        (readiness, False),
    ):
        try:
            assert_hash(value) if is_new_evidence else assert_canonical_hash(value)
        except Exception:
            reasons.add("FINAL_EVIDENCE_HASH_INVALID")
    try:
        assert_execution_authorization_correction_hash(correction)
    except Exception:
        reasons.add("CORRECTION_HASH_INVALID")
    try:
        assert_hash(correction.authorization)
    except Exception:
        reasons.add("CORRECTED_AUTHORIZATION_HASH_INVALID")

    if original_result.status != "BLOCKED":
        reasons.add("ORIGINAL_AUTHORIZATION_NOT_BLOCKED")
    if original_result.authorization_id != original_authorization.authorization_id:
        reasons.add("ORIGINAL_AUTHORIZATION_RESULT_BINDING_MISMATCH")
    if original_result.approval_request_id != request.request_id or original_result.approval_request_hash != request.canonical_hash:
        reasons.add("ORIGINAL_AUTHORIZATION_REQUEST_BINDING_MISMATCH")
    if correction.original_authorization_hash != original_authorization.canonical_hash:
        reasons.add("ORIGINAL_AUTHORIZATION_HASH_MISMATCH")
    if correction.original_authorization_result_hash != original_result.canonical_hash:
        reasons.add("ORIGINAL_AUTHORIZATION_RESULT_HASH_MISMATCH")
    if (
        correction.authorization.authorization_id.strip().startswith("<")
        or correction.authorization.authorization_id == original_authorization.authorization_id
    ):
        reasons.add("CORRECTION_AUTHORIZATION_ID_INVALID")
    if correction.authorization.decision == "APPROVED" and not correction.authorization.acknowledged_runtime_risks:
        reasons.add("RUNTIME_RISK_ACKNOWLEDGEMENT_REQUIRED")
    if len(correction.authorization.acknowledged_runtime_risks) != len(set(correction.authorization.acknowledged_runtime_risks)):
        reasons.add("RUNTIME_RISK_ACKNOWLEDGEMENT_INVALID")
    reasons.update(
        _execution_authorization_correction_binding_reasons(
            specification,
            readiness,
            request,
            correction.authorization,
            script=script,
        )
    )
    if enforce_submission_history:
        submission_history = list(existing_submissions)
        if existing_submission is not None:
            submission_history.append(existing_submission)
        if any(not submission_evidence_allows_new_attempt(item) for item in submission_history):
            reasons.add("EXECUTION_ALREADY_SUBMITTED")

    evaluated = evaluate_execution_authorization(
        specification,
        readiness,
        request,
        correction.authorization,
        script=script,
        # The correction review timestamp is the immutable evaluation event.
        # Reusing it lets later consumers independently recompute the exact
        # stored result without introducing a new wall-clock value.
        evaluated_at=evaluated_at or correction.reviewed_at,
    )
    all_reasons = tuple(sorted(set(evaluated.reasons) | reasons))
    if correction.authorization.decision == "REJECTED":
        status = "DENIED"
    else:
        status = "AUTHORIZED" if not all_reasons else "BLOCKED"
    evaluated = evaluated.model_copy(update={"status": status, "reasons": all_reasons, "canonical_hash": None})
    evaluated = _with_hash(evaluated)
    result = ExecutionAuthorizationCorrectionResult(
        correction_id=correction.correction_id,
        correction_hash=correction.canonical_hash or "0" * 64,
        original_authorization_hash=original_authorization.canonical_hash or "0" * 64,
        original_authorization_result_hash=original_result.canonical_hash or "0" * 64,
        reviewed_by=correction.reviewed_by,
        reviewed_at=correction.reviewed_at,
        authorization_result=evaluated,
    )
    return result.model_copy(update={"canonical_hash": execution_authorization_correction_result_hash(result)})


def load_effective_execution_authorization(
    run_path: Path,
    request_path: Path,
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    request: ExecutionApprovalRequest,
    *,
    script: str,
    correction_id: str | None = None,
) -> tuple[ExecutionAuthorizationDecision, ExecutionAuthorizationResult, Path | None]:
    """Load the original authorization or one unambiguous validated correction."""

    if request.run_id != run_path.name:
        raise ExecutionGovernanceError("execution approval request is bound to a different run")
    authorization_path, result_path = authorization_paths_for_request(request_path)
    original_authorization = load_execution_authorization(authorization_path)
    original_result = load_execution_authorization_result(result_path)
    correction_ids = _discover_execution_authorization_correction_ids(run_path)
    if correction_id is not None:
        if correction_id not in correction_ids:
            raise ExecutionGovernanceError("requested execution authorization correction is missing")
    elif len(correction_ids) > 1:
        raise ExecutionGovernanceError("multiple execution authorization corrections are ambiguous")
    selected_id = correction_id or (correction_ids[0] if correction_ids else None)
    if selected_id is None:
        return original_authorization, original_result, None
    if len(correction_ids) != 1:
        raise ExecutionGovernanceError("conflicting execution authorization corrections are present")
    correction_directory = execution_authorization_correction_directory(run_path, selected_id)
    correction_path = correction_directory / EXECUTION_AUTHORIZATION_CORRECTION_AUTH_NAME
    correction_result_path = correction_directory / EXECUTION_AUTHORIZATION_CORRECTION_RESULT_NAME
    if not correction_path.is_file() or not correction_result_path.is_file():
        raise ExecutionGovernanceError("execution authorization correction evidence is incomplete")
    correction = ExecutionAuthorizationCorrection.model_validate(json.loads(correction_path.read_text(encoding="utf-8")))
    stored_result = ExecutionAuthorizationCorrectionResult.model_validate(json.loads(correction_result_path.read_text(encoding="utf-8")))
    if correction.correction_id != selected_id or stored_result.correction_id != selected_id:
        raise ExecutionGovernanceError("execution authorization correction ID binding mismatch")
    submission_history = submission_evidence_history(run_path)
    expected = evaluate_execution_authorization_correction(
        specification,
        readiness,
        request,
        original_authorization,
        original_result,
        correction,
        script=script,
        enforce_submission_history=False,
    )
    if stored_result != expected:
        raise ExecutionGovernanceError("execution authorization correction result does not match independent validation")
    return correction.authorization, stored_result.authorization_result, correction_directory


class ExecutionStatusEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-status-evidence/v1"
    status_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    authorization_id: str = Field(min_length=1)
    scheduler_state: str = "UNKNOWN"
    elapsed: str | None = None
    exit_code: str | None = None
    node_list: str | None = None
    queue_reason: str | None = None
    requested_resources: dict[str, Any]
    scheduler_observation: SchedulerObservation
    findings: tuple[str, ...] = ()
    observed_at: datetime
    canonical_hash: str | None = None

    _utc_observed = field_validator("observed_at")(require_utc)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class ExecutionResultEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-result-evidence/v1"
    result_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    verification_status: str
    files_observed: tuple[str, ...] = ()
    scientific_checks: tuple[ReadinessCheck, ...] = ()
    training_summary: dict[str, Any] | None = None
    rank_summaries: tuple[dict[str, Any], ...] = ()
    findings: tuple[str, ...] = ()
    observed_at: datetime
    canonical_hash: str | None = None

    _utc_observed = field_validator("observed_at")(require_utc)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


def _with_hash(value: BaseModel) -> Any:
    return value.model_copy(update={"canonical_hash": canonical_hash(value)})


def _target_fields(specification: FinalExecutionSpecification) -> dict[str, str]:
    report = specification.provider_validation_report
    plan = specification.provider_execution_plan
    endpoint = report.control_endpoint or plan.control_endpoint
    user = report.authenticated_user
    target_identity = report.target_identity or endpoint
    if not all((report.target_id, endpoint, user, target_identity)):
        raise ExecutionGovernanceError("verified target identity is incomplete")
    return {
        "target_id": report.target_id,
        "target_identity": target_identity,
        "control_endpoint": endpoint,
        "control_user": user,
    }


def assess_authorization_eligibility(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    script: str,
) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    """Assess whether a human may review/authorize the first guarded run.

    This is intentionally distinct from execution readiness.  Compute-node
    uncertainty remains unresolved, but may be deferred only when the reviewed
    script contains the fail-fast allocation, runtime, SIF, and output guards.
    """

    reasons: set[str] = set()
    findings = {item.code for item in readiness.findings if item.severity == "BLOCKER"}
    deferred = tuple(sorted(findings & DEFERRABLE_RUNTIME_RISKS))
    non_deferrable = findings - DEFERRABLE_RUNTIME_RISKS - {"EXECUTION_AUTHORIZATION_REQUIRED"}
    reasons.update(non_deferrable)
    if readiness.artifact_readiness != "READY":
        reasons.add("ARTIFACT_READINESS_NOT_READY")
    if readiness.output_directory_readiness != "MATERIALIZED":
        reasons.add("OUTPUT_DIRECTORY_NOT_MATERIALIZED")
    if readiness.scheduler_eligibility != "PASS":
        reasons.add("SCHEDULER_ELIGIBILITY_NOT_VERIFIED")
    if readiness.execution_plan_validity != "PASS":
        reasons.add("EXECUTION_PLAN_NOT_VALID")
    script_findings = validate_final_script(
        script,
        specification.provider_execution_plan,
        sif_sha256=specification.artifact_binding.target_sif_sha256,
        hold_policy=specification.hold_policy,
    )
    reasons.update(f"SCRIPT_NOT_ELIGIBLE:{item}" for item in script_findings)
    reasons.update(
        f"RUNTIME_GUARD_MISSING:{fragment}"
        for fragment in _RUNTIME_GUARD_FRAGMENTS
        if fragment not in script
    )
    if reasons:
        return "NOT_ELIGIBLE", tuple(sorted(reasons)), deferred
    return "ELIGIBLE_WITH_RUNTIME_GUARDS", (), deferred


def build_execution_approval_request(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    packet: ExecutionApprovalPacket,
    script: str,
    *,
    readiness_revision: int,
    request_id: str,
    requested_by: str,
    reason: str,
    requested_at: datetime | None = None,
) -> ExecutionApprovalRequest:
    assert_canonical_hash(specification)
    assert_canonical_hash(readiness)
    assert_canonical_hash(packet)
    if readiness.run_id != specification.run_id or readiness.specification_id != specification.specification_id or readiness.specification_hash != specification.canonical_hash:
        raise ExecutionGovernanceError("readiness does not bind to the final specification")
    if packet.specification_id != specification.specification_id or packet.specification_hash != specification.canonical_hash:
        raise ExecutionGovernanceError("approval packet does not bind to the final specification")
    script_sha = __import__("hashlib").sha256(script.encode("utf-8")).hexdigest()
    if script_sha != specification.rendered_script_sha256 or packet.script_sha256 != script_sha:
        raise ExecutionGovernanceError("approved script hash does not match the final specification")
    target = _target_fields(specification)
    plan = specification.provider_execution_plan
    source = specification.source_contract
    eligibility, eligibility_reasons, acknowledgement_required = assess_authorization_eligibility(
        specification, readiness, script
    )
    request = ExecutionApprovalRequest(
        request_id=request_id,
        run_id=specification.run_id,
        candidate_id=specification.candidate_id,
        candidate_family=specification.candidate_family,
        original_blueprint_id=specification.original_blueprint_id,
        original_blueprint_hash=specification.original_blueprint_hash,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        readiness_revision=readiness_revision,
        readiness_id=readiness.readiness_id,
        readiness_hash=readiness.canonical_hash or "0" * 64,
        readiness_status=readiness.execution_readiness,
        readiness_findings=tuple(item.code for item in readiness.findings if item.severity == "BLOCKER"),
        artifact_readiness=readiness.artifact_readiness,
        output_directory_readiness=readiness.output_directory_readiness,
        scheduler_eligibility=readiness.scheduler_eligibility,
        compute_node_runtime_prerequisites=readiness.compute_node_runtime_prerequisites,
        execution_plan_validity=readiness.execution_plan_validity,
        authorization_eligibility=eligibility,
        acknowledgement_required=acknowledgement_required,
        runtime_checks_deferred_to_allocation=acknowledgement_required,
        script_reference=specification.script_reference,
        script_sha256=script_sha,
        source_artifact_reference=specification.artifact_binding.source_artifact_id,
        target_sif_path=specification.artifact_binding.target_sif_path,
        target_sif_sha256=specification.artifact_binding.target_sif_sha256,
        **target,
        resources={
            "nodes": plan.nodes,
            "tasks": plan.tasks,
            "tasks_per_node": plan.tasks_per_node,
            "cpus_per_task": plan.cpus_per_task,
            "memory_policy": plan.memory_policy.value,
            "memory_per_rank_gb": plan.derived_memory_per_rank_gb,
            "memory_per_node_gb": plan.derived_memory_per_node_gb,
            "memory_aggregate_gb": plan.derived_memory_aggregate_gb,
        },
        scheduler={
            "account": plan.account,
            "partition": plan.partition,
            "qos": plan.qos,
            "walltime": plan.walltime,
        },
        hold_policy=specification.hold_policy.model_dump(mode="json"),
        output_location=specification.output_locations["container_output"],
        scientific_configuration={
            "backend": source.backend,
            "world_size": source.world_size,
            "model_id": source.model_id,
            "model_revision": source.model_revision,
            "dataset_identity": source.dataset_identity,
            "dataset_sha256": source.dataset_sha256,
            "seed": source.seed,
            "training_steps": source.training_steps,
            "micro_batch_size": source.micro_batch_size,
            "sequence_length": source.sequence_length,
            "cpu_threads": source.cpu_threads,
            "learning_rate": source.learning_rate,
        },
        unverified_runtime_assumptions=tuple(
            item for item in packet.unverified_runtime_assumptions if item
        ),
        requested_by=requested_by,
        requested_at=requested_at or datetime.now(timezone.utc),
        reason=reason,
    )
    if eligibility_reasons:
        request = request.model_copy(update={"readiness_findings": tuple(sorted(set(request.readiness_findings + eligibility_reasons))), "canonical_hash": None})
    return _with_hash(request)


def build_execution_authorization(
    request: ExecutionApprovalRequest,
    *,
    decision: str,
    authorized_by: str,
    reason: str,
    authorization_id: str,
    acknowledged_runtime_risks: tuple[str, ...] = (),
    authorization_policy: str = RUNTIME_GUARD_POLICY,
    authorized_at: datetime | None = None,
) -> ExecutionAuthorizationDecision:
    if decision not in {"APPROVED", "REJECTED"}:
        raise ExecutionGovernanceError("execution decision must be APPROVED or REJECTED")
    return _with_hash(ExecutionAuthorizationDecision(
        authorization_id=authorization_id,
        approval_request_id=request.request_id,
        approval_request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        candidate_id=request.candidate_id,
        original_blueprint_id=request.original_blueprint_id,
        original_blueprint_hash=request.original_blueprint_hash,
        specification_id=request.specification_id,
        specification_hash=request.specification_hash,
        readiness_id=request.readiness_id,
        readiness_hash=request.readiness_hash,
        script_reference=request.script_reference,
        script_sha256=request.script_sha256,
        target_sif_path=request.target_sif_path,
        target_sif_sha256=request.target_sif_sha256,
        target_id=request.target_id,
        target_identity=request.target_identity,
        control_endpoint=request.control_endpoint,
        control_user=request.control_user,
        output_location=request.output_location,
        authorization_policy=authorization_policy,
        acknowledged_runtime_risks=tuple(sorted(set(acknowledged_runtime_risks))),
        action_scope=("SUBMIT_JOB",) if decision == "APPROVED" else (),
        decision=decision,
        authorized_by=authorized_by,
        authorized_at=authorized_at or datetime.now(timezone.utc),
        reason=reason,
    ))


def evaluate_execution_authorization(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    request: ExecutionApprovalRequest,
    authorization: ExecutionAuthorizationDecision,
    *,
    script: str | None = None,
    evaluated_at: datetime | None = None,
) -> ExecutionAuthorizationResult:
    reasons: set[str] = set()
    for value, is_new_evidence in ((request, True), (authorization, True), (specification, False), (readiness, False)):
        try:
            (assert_hash(value) if is_new_evidence else assert_canonical_hash(value))
        except Exception:
            reasons.add("FINAL_EVIDENCE_HASH_INVALID")
    bindings = (
        (authorization.approval_request_id, request.request_id, "APPROVAL_REQUEST_BINDING_MISMATCH"),
        (authorization.approval_request_hash, request.canonical_hash, "APPROVAL_REQUEST_HASH_MISMATCH"),
        (request.run_id, specification.run_id, "RUN_BINDING_MISMATCH"),
        (request.candidate_id, specification.candidate_id, "CANDIDATE_BINDING_MISMATCH"),
        (request.original_blueprint_id, specification.original_blueprint_id, "BLUEPRINT_BINDING_MISMATCH"),
        (request.original_blueprint_hash, specification.original_blueprint_hash, "BLUEPRINT_HASH_MISMATCH"),
        (request.specification_id, specification.specification_id, "SPECIFICATION_BINDING_MISMATCH"),
        (request.specification_hash, specification.canonical_hash, "SPECIFICATION_HASH_MISMATCH"),
        (request.readiness_id, readiness.readiness_id, "READINESS_BINDING_MISMATCH"),
        (request.readiness_hash, readiness.canonical_hash, "READINESS_HASH_MISMATCH"),
        (request.script_sha256, specification.rendered_script_sha256, "SCRIPT_HASH_MISMATCH"),
    )
    for observed, expected, reason in bindings:
        if observed != expected:
            reasons.add(reason)
    target = _target_fields(specification)
    for key, reason in (("target_id", "TARGET_IDENTITY_MISMATCH"), ("target_identity", "TARGET_IDENTITY_MISMATCH"), ("control_endpoint", "TARGET_ENDPOINT_MISMATCH"), ("control_user", "TARGET_USER_MISMATCH")):
        if getattr(request, key) != target[key]:
            reasons.add(reason)
    if authorization.decision == "REJECTED":
        reasons.add("EXECUTION_APPROVAL_REJECTED")
    elif authorization.decision != "APPROVED":
        reasons.add("EXECUTION_APPROVAL_DECISION_INVALID")
    if authorization.decision == "APPROVED" and authorization.action_scope != ("SUBMIT_JOB",):
        reasons.add("SUBMIT_JOB_SCOPE_NOT_EXACT")
    # The request binds the reviewed script digest; the caller-side submission
    # gate performs the actual byte check.  Authorization evaluation uses the
    # eligibility classification captured in the request and rechecks all
    # readiness categories without converting deferred risks to PASS.
    eligibility = request.authorization_eligibility
    required_risks = request.acknowledgement_required
    eligibility_reasons = tuple(
        item for item in request.readiness_findings
        if item not in DEFERRABLE_RUNTIME_RISKS and item != "EXECUTION_AUTHORIZATION_REQUIRED"
    )
    current_blockers = {
        item.code for item in readiness.findings
        if item.severity == "BLOCKER"
    }
    reasons.update(current_blockers - DEFERRABLE_RUNTIME_RISKS - {"EXECUTION_AUTHORIZATION_REQUIRED"})
    if readiness.artifact_readiness != "READY":
        reasons.add("ARTIFACT_READINESS_NOT_READY")
    if readiness.output_directory_readiness != "MATERIALIZED":
        reasons.add("OUTPUT_DIRECTORY_NOT_MATERIALIZED")
    if readiness.scheduler_eligibility != "PASS":
        reasons.add("SCHEDULER_ELIGIBILITY_NOT_VERIFIED")
    if readiness.execution_plan_validity != "PASS":
        reasons.add("EXECUTION_PLAN_NOT_VALID")
    if eligibility != "ELIGIBLE_WITH_RUNTIME_GUARDS":
        reasons.add("EXECUTION_APPROVAL_NOT_ELIGIBLE")
        reasons.update(eligibility_reasons)
    if script is not None:
        observed_eligibility, observed_reasons, observed_risks = assess_authorization_eligibility(
            specification, readiness, script
        )
        if observed_eligibility != request.authorization_eligibility or tuple(observed_risks) != tuple(required_risks):
            reasons.add("AUTHORIZATION_ELIGIBILITY_BINDING_MISMATCH")
        reasons.update(observed_reasons)
        eligibility = observed_eligibility
        required_risks = observed_risks
    if authorization.authorization_policy != RUNTIME_GUARD_POLICY:
        reasons.add("AUTHORIZATION_POLICY_INVALID")
    acknowledged = set(authorization.acknowledged_runtime_risks)
    required = set(required_risks)
    if authorization.decision == "APPROVED" and acknowledged != required:
        reasons.add("RUNTIME_RISK_ACKNOWLEDGEMENT_INCOMPLETE")
        reasons.update(
            f"RUNTIME_RISK_ACKNOWLEDGEMENT_REQUIRED:{risk}"
            for risk in sorted(required - acknowledged)
        )
    if acknowledged - DEFERRABLE_RUNTIME_RISKS:
        reasons.add("RUNTIME_RISK_ACKNOWLEDGEMENT_INVALID")
    status = "DENIED" if authorization.decision == "REJECTED" else ("AUTHORIZED" if not reasons else "BLOCKED")
    return _with_hash(ExecutionAuthorizationResult(
        authorization_id=authorization.authorization_id,
        approval_request_id=request.request_id,
        approval_request_hash=request.canonical_hash or "0" * 64,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        readiness_id=readiness.readiness_id,
        readiness_hash=readiness.canonical_hash or "0" * 64,
        script_sha256=specification.rendered_script_sha256,
        status=status,
        eligibility_status=eligibility,
        acknowledged_runtime_risks=tuple(sorted(acknowledged)),
        reasons=tuple(sorted(reasons)),
        evaluated_at=evaluated_at or datetime.now(timezone.utc),
    ))


def _submission_evidence(
    request: ExecutionApprovalRequest,
    authorization: ExecutionAuthorizationDecision,
    *,
    attempt_id: str,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    job_id: str | None = None,
    return_code: int | None = None,
    stdout: str = "",
    stderr: str = "",
    failures: tuple[str, ...] = (),
    target_identity_observed: str | None = None,
    target_user_observed: str | None = None,
    submission_attempts: int = 0,
    remote_mutation_performed: bool = False,
) -> ExecutionSubmissionEvidence:
    return _with_hash(ExecutionSubmissionEvidence(
        attempt_id=attempt_id,
        run_id=request.run_id,
        candidate_id=request.candidate_id,
        authorization_id=authorization.authorization_id,
        approval_request_id=request.request_id,
        approval_request_hash=request.canonical_hash or "0" * 64,
        specification_id=request.specification_id,
        specification_hash=request.specification_hash,
        readiness_id=request.readiness_id,
        readiness_hash=request.readiness_hash,
        script_reference=request.script_reference,
        script_sha256=request.script_sha256,
        target_id=request.target_id,
        control_endpoint=request.control_endpoint,
        control_user=request.control_user,
        target_identity_observed=target_identity_observed,
        target_user_observed=target_user_observed,
        status=status,
        job_id=job_id,
        return_code=return_code,
        stdout=stdout,
        stderr=stderr,
        failure_reasons=failures,
        started_at=started_at,
        finished_at=finished_at,
        submission_attempts=submission_attempts,
        remote_mutation_performed=remote_mutation_performed,
    ))


def submit_authorized_execution(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    request: ExecutionApprovalRequest,
    authorization: ExecutionAuthorizationDecision,
    script: str,
    *,
    config: MN5ProviderConfig,
    actions: MN5ExecutionActions | None = None,
    attempt_id: str,
    started_at: datetime | None = None,
) -> ExecutionSubmissionEvidence:
    started = started_at or datetime.now(timezone.utc)
    script_sha = __import__("hashlib").sha256(script.encode("utf-8")).hexdigest()
    if script_sha != request.script_sha256 or script_sha != specification.rendered_script_sha256:
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=("SCRIPT_HASH_MISMATCH",))
    result = evaluate_execution_authorization(specification, readiness, request, authorization, script=script)
    if result.status != "AUTHORIZED":
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=result.reasons)
    if config.host != request.control_endpoint or config.user != request.control_user:
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=("TARGET_CONFIGURATION_MISMATCH",))
    runner = actions or MN5ExecutionActions(config)
    try:
        hostname_action, username_action = runner.observe_control_identity()
    except Exception as exc:
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=("TARGET_IDENTITY_OBSERVATION_FAILED", type(exc).__name__))
    observed_host = hostname_action.stdout.strip()
    observed_user = username_action.stdout.strip()
    if hostname_action.return_code != 0 or username_action.return_code != 0:
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=("TARGET_IDENTITY_OBSERVATION_FAILED",), target_identity_observed=observed_host, target_user_observed=observed_user)
    if observed_host != request.control_endpoint or observed_user != request.control_user:
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=("TARGET_HOSTNAME_MISMATCH" if observed_host != request.control_endpoint else "TARGET_USERNAME_MISMATCH",), target_identity_observed=observed_host, target_user_observed=observed_user)
    try:
        action = runner.submit_script(script)
        attempts = 1
        if action.return_code != 0:
            return _submission_evidence(request, authorization, attempt_id=attempt_id, status="REJECTED", started_at=started, finished_at=action.finished_at, return_code=action.return_code, stdout=action.stdout, stderr=action.stderr, failures=("SBATCH_REJECTED",), target_identity_observed=observed_host, target_user_observed=observed_user, submission_attempts=attempts, remote_mutation_performed=True)
        try:
            job_id = parse_job_id(action.stdout)
        except ValueError:
            return _submission_evidence(request, authorization, attempt_id=attempt_id, status="UNKNOWN", started_at=started, finished_at=action.finished_at, return_code=action.return_code, stdout=action.stdout, stderr=action.stderr, failures=("SUBMISSION_OUTCOME_UNCERTAIN", "JOB_ID_NOT_PARSED"), target_identity_observed=observed_host, target_user_observed=observed_user, submission_attempts=attempts, remote_mutation_performed=True)
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="SUBMITTED", started_at=started, finished_at=action.finished_at, job_id=job_id, return_code=action.return_code, stdout=action.stdout, stderr=action.stderr, target_identity_observed=observed_host, target_user_observed=observed_user, submission_attempts=attempts, remote_mutation_performed=True)
    except Exception as exc:
        return _submission_evidence(request, authorization, attempt_id=attempt_id, status="UNKNOWN", started_at=started, finished_at=datetime.now(timezone.utc), stderr=str(exc), failures=("SUBMISSION_OUTCOME_UNCERTAIN", type(exc).__name__), target_identity_observed=observed_host, target_user_observed=observed_user, submission_attempts=1, remote_mutation_performed=True)


def load_execution_approval_request(path: Path) -> ExecutionApprovalRequest:
    value = ExecutionApprovalRequest.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_hash(value)
    return value


def latest_execution_approval_request(run_path: Path) -> tuple[Path, ExecutionApprovalRequest]:
    paths = [
        path for path in run_path.glob("*-execution-approval-request.json")
        if _APPROVAL_REQUEST_FILENAME.fullmatch(path.name)
    ]
    if not paths:
        raise ExecutionGovernanceError("execution approval request is missing")
    path = max(paths, key=approval_request_revision_from_path)
    return path, load_execution_approval_request(path)


def load_execution_authorization(path: Path) -> ExecutionAuthorizationDecision:
    value = ExecutionAuthorizationDecision.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_hash(value)
    return value


def load_execution_authorization_result(path: Path) -> ExecutionAuthorizationResult:
    value = ExecutionAuthorizationResult.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_hash(value)
    return value


def load_submission_evidence(path: Path) -> ExecutionSubmissionEvidence:
    value = ExecutionSubmissionEvidence.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_hash(value)
    if value.job_id is not None and re.fullmatch(r"[0-9]+", value.job_id) is None:
        raise ExecutionGovernanceError("invalid recorded Slurm job ID")
    return value


def load_execution_status(path: Path) -> ExecutionStatusEvidence:
    value = ExecutionStatusEvidence.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_hash(value)
    if re.fullmatch(r"[0-9]+", value.job_id) is None:
        raise ExecutionGovernanceError("invalid recorded Slurm job ID")
    return value


def load_execution_result(path: Path) -> ExecutionResultEvidence:
    value = ExecutionResultEvidence.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_hash(value)
    if re.fullmatch(r"[0-9]+", value.job_id) is None:
        raise ExecutionGovernanceError("invalid recorded Slurm job ID")
    return value


def latest_submission_evidence(run_path: Path) -> tuple[Path, ExecutionSubmissionEvidence] | None:
    paths = sorted((run_path / "execution-submission").glob("*/submission-evidence.json"))
    if not paths:
        return None
    values = [(path, load_submission_evidence(path)) for path in paths]
    return max(values, key=lambda item: item[1].started_at)


def submission_evidence_history(run_path: Path) -> tuple[ExecutionSubmissionEvidence, ...]:
    """Load every submission record so prior successful/uncertain attempts cannot be hidden."""

    paths = sorted((run_path / "execution-submission").glob("*/submission-evidence.json"))
    values = [(path, load_submission_evidence(path)) for path in paths]
    return tuple(value for _path, value in values)


def submission_evidence_allows_new_attempt(evidence: ExecutionSubmissionEvidence) -> bool:
    """Allow retry only when the earlier attempt never reached Slurm."""

    return (
        evidence.status == "BLOCKED"
        and evidence.job_id is None
        and evidence.submission_attempts == 0
        and not evidence.remote_mutation_performed
        and not evidence.application_executed
        and evidence.kubernetes_mutations == 0
    )


def latest_execution_status(run_path: Path) -> tuple[Path, ExecutionStatusEvidence] | None:
    paths = sorted((run_path / "execution-status").glob("*/status-evidence.json"))
    if not paths:
        return None
    values = [(path, load_execution_status(path)) for path in paths]
    return max(values, key=lambda item: item[1].observed_at)


def latest_execution_result(run_path: Path) -> tuple[Path, ExecutionResultEvidence] | None:
    paths = sorted((run_path / "execution-results").glob("*/result-evidence.json"))
    if not paths:
        return None
    values = [(path, load_execution_result(path)) for path in paths]
    return max(values, key=lambda item: item[1].observed_at)


def _field_from_output(value: str, index: int) -> str | None:
    parts = value.strip().split("|")
    return parts[index] if len(parts) > index else None


def _scontrol_field(value: str, key: str) -> str | None:
    """Return an exact whitespace-delimited ``scontrol`` key value.

    ``scontrol show job`` emits key/value fields across one or more lines.
    Exact token matching is intentional: ``ReqNodeList`` and ``ExcNodeList``
    must never satisfy a lookup for ``NodeList``.
    """

    for line in value.splitlines():
        for token in line.split():
            field, separator, field_value = token.partition("=")
            if separator and field == key:
                return field_value
    return None


def _allocated_node_from_scontrol(value: str) -> str | None:
    """Extract the allocated-node field without confusing request fields."""

    return _scontrol_field(value, "NodeList") or _scontrol_field(value, "Nodes")


def observe_authorized_execution(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    request: ExecutionApprovalRequest,
    authorization: ExecutionAuthorizationDecision,
    submission: ExecutionSubmissionEvidence,
    *,
    config: MN5ProviderConfig,
    status_id: str,
    job_id: str | None = None,
    actions: MN5ExecutionActions | None = None,
    observed_at: datetime | None = None,
) -> ExecutionStatusEvidence:
    if submission.status not in {"SUBMITTED", "UNKNOWN"}:
        raise ExecutionGovernanceError("job status cannot be queried for a non-submitted attempt")
    selected_job = job_id or submission.job_id
    if selected_job is None:
        raise ExecutionGovernanceError("uncertain submission requires an explicitly reconciled job ID")
    if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", selected_job) is None:
        raise ExecutionGovernanceError("invalid Slurm job ID")
    if submission.job_id is not None and selected_job != submission.job_id:
        raise ExecutionGovernanceError("status job ID does not match submission evidence")
    result = evaluate_execution_authorization(specification, readiness, request, authorization)
    if result.status != "AUTHORIZED" and submission.status != "UNKNOWN":
        raise ExecutionGovernanceError("execution authorization is no longer valid")
    runner = actions or MN5ExecutionActions(config)
    observation = runner.observe_job(selected_job)
    squeue = observation.squeue.stdout.strip()
    sacct = next((line.strip() for line in observation.sacct.stdout.splitlines() if line.strip()), "")
    scontrol = observation.scontrol.stdout
    queue_parts = squeue.split("|", 3)
    scheduler_state = queue_parts[0] if queue_parts and queue_parts[0] else None
    queue_reason = queue_parts[1] if len(queue_parts) > 1 else None
    node_list = queue_parts[2] if len(queue_parts) > 2 else None
    elapsed = queue_parts[3] if len(queue_parts) > 3 else None
    if sacct:
        scheduler_state = _field_from_output(sacct, 2) or scheduler_state
        exit_code = _field_from_output(sacct, 3)
        elapsed = _field_from_output(sacct, 4) or elapsed
        node_list = _field_from_output(sacct, 11) or node_list
    else:
        exit_code = None
    state_match = re.search(r"JobState=([^\s]+)", scontrol)
    scheduler_state = state_match.group(1) if state_match else (scheduler_state or "UNKNOWN")
    # If an exact allocated-node field is absent, retain the queue/accounting
    # fallback already selected above.  The reporting layer independently
    # rejects a successful but malformed scontrol record; this parser must not
    # manufacture a node from ReqNodeList or ExcNodeList.
    node_list = _allocated_node_from_scontrol(scontrol) or node_list
    findings = []
    if observation.squeue.return_code != 0 and observation.sacct.return_code != 0:
        findings.append("SLURM_STATUS_QUERIES_UNAVAILABLE")
    return _with_hash(ExecutionStatusEvidence(
        status_id=status_id,
        run_id=request.run_id,
        attempt_id=submission.attempt_id,
        job_id=selected_job,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        readiness_id=readiness.readiness_id,
        readiness_hash=readiness.canonical_hash or "0" * 64,
        authorization_id=authorization.authorization_id,
        scheduler_state=scheduler_state,
        elapsed=elapsed,
        exit_code=exit_code,
        node_list=node_list,
        queue_reason=queue_reason,
        requested_resources={
            "nodes": specification.provider_execution_plan.nodes,
            "tasks": specification.provider_execution_plan.tasks,
            "tasks_per_node": specification.provider_execution_plan.tasks_per_node,
            "cpus_per_task": specification.provider_execution_plan.cpus_per_task,
        },
        scheduler_observation=observation,
        findings=tuple(sorted(set(findings))),
        observed_at=observed_at or datetime.now(timezone.utc),
    ))


def verify_scientific_results(
    specification: FinalExecutionSpecification,
    *,
    result_id: str,
    submission: ExecutionSubmissionEvidence,
    status: ExecutionStatusEvidence,
    files: dict[str, str],
    observed_at: datetime | None = None,
) -> ExecutionResultEvidence:
    findings: list[str] = []
    checks: list[ReadinessCheck] = []
    training = None
    ranks: tuple[dict[str, Any], ...] = ()
    expected = specification.source_contract
    try:
        training = json.loads(files["training_summary.json"])
        ranks = tuple(sorted((json.loads(files[f"rank_{rank}_summary.json"]) for rank in (0, 1)), key=lambda item: item.get("rank", -1)))
    except (KeyError, json.JSONDecodeError, TypeError) as exc:
        findings.append("SCIENTIFIC_RESULT_FILES_INCOMPLETE")
    if status.scheduler_state not in {"COMPLETED", "COMPLETED+", "CD"}:
        findings.append("SLURM_JOB_NOT_COMPLETED")
    if training is not None:
        values = {
            "status": (training.get("status"), "PASS"),
            "scientific_status": (training.get("scientific_status"), "COMPLETED"),
            "world_size": (training.get("world_size"), expected.world_size),
            "backend": (training.get("backend"), expected.backend),
            "max_steps": (training.get("max_steps"), expected.training_steps),
            "completed_steps": (training.get("completed_steps"), expected.training_steps),
            "model_id": (training.get("model_id"), expected.model_id),
            "model_revision": (training.get("model_revision"), expected.model_revision),
            "dataset_sha256": (training.get("dataset_sha256"), expected.dataset_sha256),
        }
        for name, (observed, wanted) in values.items():
            passed = observed == wanted
            checks.append(ReadinessCheck(name=f"result_{name}", passed=passed, message=f"observed={observed!r}; expected={wanted!r}", evidence=("training_summary.json",)))
            if not passed:
                findings.append(f"SCIENTIFIC_RESULT_MISMATCH:{name}")
        for name in ("gradient_sync_passed", "parameter_sync_passed"):
            passed = training.get(name) is True
            checks.append(ReadinessCheck(name=f"result_{name}", passed=passed, message=f"observed={training.get(name)!r}; expected=True", evidence=("training_summary.json",)))
            if not passed:
                findings.append(f"SCIENTIFIC_RESULT_MISMATCH:{name}")
        rank_ids = tuple(item.get("rank") for item in ranks)
        if rank_ids != (0, 1):
            findings.append("DISTRIBUTED_RANK_EVIDENCE_INCOMPLETE")
        rank_expected = {
            "world_size": expected.world_size,
            "backend": expected.backend,
            "model_id": expected.model_id,
            "model_revision": expected.model_revision,
            "dataset_sha256": expected.dataset_sha256,
            "seed": expected.seed,
            "max_steps": expected.training_steps,
            "completed_steps": expected.training_steps,
        }
        for rank in ranks:
            for name, wanted in rank_expected.items():
                passed = rank.get(name) == wanted
                checks.append(ReadinessCheck(name=f"rank_{rank.get('rank')}_{name}", passed=passed, message=f"observed={rank.get(name)!r}; expected={wanted!r}", evidence=(f"rank_{rank.get('rank')}_summary.json",)))
                if not passed:
                    findings.append(f"SCIENTIFIC_RESULT_MISMATCH:RANK_{rank.get('rank')}_{name}")
    return _with_hash(ExecutionResultEvidence(
        result_id=result_id,
        run_id=specification.run_id,
        attempt_id=submission.attempt_id,
        job_id=submission.job_id or status.job_id,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        readiness_id=status.readiness_id,
        readiness_hash=status.readiness_hash,
        verification_status="PASS" if not findings else "BLOCKED",
        files_observed=tuple(sorted(files)),
        scientific_checks=tuple(checks),
        training_summary=training,
        rank_summaries=ranks,
        findings=tuple(sorted(set(findings))),
        observed_at=observed_at or datetime.now(timezone.utc),
    ))


def collect_scientific_results(
    specification: FinalExecutionSpecification,
    submission: ExecutionSubmissionEvidence,
    status: ExecutionStatusEvidence,
    *,
    result_id: str,
    actions: MN5ExecutionActions,
    observed_at: datetime | None = None,
) -> ExecutionResultEvidence:
    """Read only the bounded CORA result files from the prepared output path."""

    if status.scheduler_state not in {"COMPLETED", "COMPLETED+", "CD"}:
        return _with_hash(ExecutionResultEvidence(
            result_id=result_id,
            run_id=specification.run_id,
            attempt_id=submission.attempt_id,
            job_id=submission.job_id or status.job_id,
            specification_id=specification.specification_id,
            specification_hash=specification.canonical_hash or "0" * 64,
            readiness_id=status.readiness_id,
            readiness_hash=status.readiness_hash,
            verification_status="BLOCKED",
            findings=("SLURM_JOB_NOT_TERMINAL",),
            observed_at=observed_at or datetime.now(timezone.utc),
        ))
    inventory = actions.inventory_directory(specification.output_locations["container_output"])
    files: dict[str, str] = {}
    findings: list[str] = []
    if inventory.return_code != 0:
        findings.append("OUTPUT_INVENTORY_UNAVAILABLE")
    allowed = {"training_summary.json", "rank_0_summary.json", "rank_1_summary.json"}
    for name in sorted(set(inventory.stdout.splitlines()) & allowed):
        action = actions.read_remote_file(specification.output_locations["container_output"].rstrip("/") + "/" + name)
        if action.return_code == 0:
            files[name] = action.stdout
        else:
            findings.append(f"RESULT_FILE_READ_FAILED:{name}")
    evidence = verify_scientific_results(
        specification,
        result_id=result_id,
        submission=submission,
        status=status,
        files=files,
        observed_at=observed_at,
    )
    if findings:
        evidence = evidence.model_copy(update={"findings": tuple(sorted(set(evidence.findings + tuple(findings)))), "verification_status": "BLOCKED", "canonical_hash": None})
        evidence = evidence.model_copy(update={"canonical_hash": canonical_hash(evidence)})
    return evidence
