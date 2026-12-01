"""Governed preparation of one private execution output directory.

This module records a request and a separate human decision.  It deliberately
does not create directories or authorize Slurm execution.
"""

from __future__ import annotations

import re
from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.enums import ApprovalDecision
from cora.core.models import require_sha256, require_utc


class OutputPreparationAction(str, Enum):
    CREATE_OUTPUT_DIRECTORY = "CREATE_OUTPUT_DIRECTORY"
    CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE = "CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE"


class OutputModePolicy(str, Enum):
    """Explicit permission policy for a newly created output directory."""

    EXACT_REQUESTED_MODE = "EXACT_REQUESTED_MODE"
    CLEAR_INHERITED_SPECIAL_BITS = "CLEAR_INHERITED_SPECIAL_BITS"


class OutputPreparationStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"
    AUTHORIZED = "AUTHORIZED"
    DENIED = "DENIED"


class OutputPreparationAttemptStatus(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    BLOCKED = "BLOCKED"


class OutputRecoveryAction(str, Enum):
    NORMALIZE_OUTPUT_DIRECTORY_MODE = "NORMALIZE_OUTPUT_DIRECTORY_MODE"


class OutputRecoveryAuthorizationStatus(str, Enum):
    AUTHORIZED = "AUTHORIZED"
    BLOCKED = "BLOCKED"
    DENIED = "DENIED"


class OutputRecoveryAttemptStatus(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    BLOCKED = "BLOCKED"


def _safe_path(value: str, label: str) -> str:
    if (
        not value.startswith("/")
        or any(char in value for char in (";", "|", "&", "`", "\\", "\n", "\r", " "))
        or ".." in value.split("/")
    ):
        raise ValueError(f"{label} must be a safe absolute path")
    return value


def _under_root(path: str, root: str) -> bool:
    root = root.rstrip("/") or "/"
    return path == root or path.startswith(root + "/")


class OutputPreparationRequest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.output-preparation-request/v1"
    request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    approved_project_root: str = Field(min_length=1)
    output_directory: str = Field(min_length=1)
    stdout_path: str = Field(min_length=1)
    stderr_path: str = Field(min_length=1)
    # P0-B may have separate results and Slurm-log directories.  Empty keeps
    # the legacy single-directory contract used by the coordinated workflow.
    target_directories: tuple[str, ...] = ()
    container_output_path: str = "/outputs"
    action: OutputPreparationAction = OutputPreparationAction.CREATE_OUTPUT_DIRECTORY
    target_platform: str = "mn5"
    target_host: str | None = None
    target_user: str | None = None
    workload_family: str | None = None
    readiness_revision: str | None = None
    readiness_hash: str | None = None
    dynamic_plan_hash: str | None = None
    assignment_manifest_hash: str | None = None
    scheduler_validation_id: str | None = None
    scheduler_validation_hash: str | None = None
    execution_attempt_id: str | None = None
    target_passport_id: str | None = None
    requested_mode: str = "700"
    mode_policy: OutputModePolicy = OutputModePolicy.EXACT_REQUESTED_MODE
    no_overwrite: bool = True
    requested_by: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    created_at: datetime
    canonical_hash: str | None = None

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha_blueprint = field_validator("blueprint_hash")(require_sha256)
    _sha_specification = field_validator("specification_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)

    @field_validator(
        "readiness_hash",
        "dynamic_plan_hash",
        "assignment_manifest_hash",
        "scheduler_validation_hash",
    )
    @classmethod
    def _optional_sha(cls, value: str | None) -> str | None:
        return None if value is None else require_sha256(value)

    @field_validator("approved_project_root", "output_directory", "stdout_path", "stderr_path")
    @classmethod
    def _validate_paths(cls, value: str, info):
        return _safe_path(value, info.field_name)

    @field_validator("target_directories")
    @classmethod
    def _validate_target_directories(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(_safe_path(item, "target_directory") for item in value)

    @field_validator("requested_mode")
    @classmethod
    def _validate_mode(cls, value: str) -> str:
        if value != "700":
            raise ValueError("output preparation must request private mode 700")
        return value

    @model_validator(mode="after")
    def _validate_binding(self) -> "OutputPreparationRequest":
        if self.action not in {
            OutputPreparationAction.CREATE_OUTPUT_DIRECTORY,
            OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE,
        }:
            raise ValueError("unsupported output preparation action")
        if self.action is OutputPreparationAction.CREATE_OUTPUT_DIRECTORY and self.mode_policy is not OutputModePolicy.EXACT_REQUESTED_MODE:
            raise ValueError("legacy output preparation action cannot authorize mode normalization")
        if self.action is OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE and self.mode_policy is not OutputModePolicy.CLEAR_INHERITED_SPECIAL_BITS:
            raise ValueError("normalized output preparation requires explicit special-bit clearing policy")
        if not self.no_overwrite:
            raise ValueError("output preparation must prohibit overwrite")
        if self.output_directory == self.approved_project_root:
            raise ValueError("output directory must be below the approved project root")
        if not _under_root(self.output_directory, self.approved_project_root):
            raise ValueError("output directory is outside approved project root")
        targets = self.target_directories or (self.output_directory,)
        if self.output_directory not in targets:
            raise ValueError("output directory must be one of the approved target directories")
        if len(set(targets)) != len(targets):
            raise ValueError("output target directories must be unique")
        for target in targets:
            if target == self.approved_project_root or not _under_root(target, self.approved_project_root):
                raise ValueError("output target directory is outside approved project root")
        if not any(_under_root(self.stdout_path, target) for target in targets) or not any(_under_root(self.stderr_path, target) for target in targets):
            raise ValueError("Slurm log paths must remain inside an approved target directory")
        return self


class OutputPreparationAuthorization(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_type: str = "OUTPUT_DIRECTORY_PREPARATION"
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    output_directory: str = Field(min_length=1)
    action: OutputPreparationAction = OutputPreparationAction.CREATE_OUTPUT_DIRECTORY
    mode_policy: OutputModePolicy = OutputModePolicy.EXACT_REQUESTED_MODE
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha_request = field_validator("request_hash")(require_sha256)
    _sha_specification = field_validator("specification_hash")(require_sha256)


class OutputPreparationAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    status: OutputPreparationStatus
    authorized_by: str | None = None
    authorized_actions: tuple[OutputPreparationAction, ...] = ()
    reasons: tuple[str, ...] = ()

    _sha_request = field_validator("request_hash")(require_sha256)


class OutputPreparationAuthorizationCorrection(BaseModel):
    """Append-only correction for one blocked output authorization record.

    A correction is deliberately separate from the original authorization.  It
    records the human review, binds the corrected scope to the original output
    request and final specification, and can only be effective after the
    original blocked result has been independently revalidated.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.output-preparation-authorization-correction/v1"
    correction_id: str = Field(min_length=1)
    original_authorization_result_hash: str = Field(min_length=64, max_length=64)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    output_directory: str = Field(min_length=1)
    action: OutputPreparationAction
    mode_policy: OutputModePolicy
    decision: ApprovalDecision
    reviewed_by: str = Field(min_length=1)
    reviewed_at: datetime
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)
    canonical_hash: str | None = None

    _utc_reviewed_at = field_validator("reviewed_at")(require_utc)
    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha_original = field_validator("original_authorization_result_hash")(require_sha256)
    _sha_request = field_validator("request_hash")(require_sha256)
    _sha_specification = field_validator("specification_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)

    @field_validator("correction_id")
    @classmethod
    def _validate_correction_id(cls, value: str) -> str:
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", value) is None:
            raise ValueError("unsafe output authorization correction identifier")
        return value

    @model_validator(mode="after")
    def _validate_scope(self) -> "OutputPreparationAuthorizationCorrection":
        if self.action is OutputPreparationAction.CREATE_OUTPUT_DIRECTORY and self.mode_policy is not OutputModePolicy.EXACT_REQUESTED_MODE:
            raise ValueError("legacy output correction cannot authorize mode normalization")
        if self.action is OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE and self.mode_policy is not OutputModePolicy.CLEAR_INHERITED_SPECIAL_BITS:
            raise ValueError("normalized output correction requires explicit special-bit clearing policy")
        return self


class OutputPreparationAuthorizationCorrectionResult(BaseModel):
    """Independent validation result for one output-authorization correction."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.output-preparation-authorization-correction-result/v1"
    correction_id: str = Field(min_length=1)
    correction_hash: str = Field(min_length=64, max_length=64)
    original_authorization_result_hash: str = Field(min_length=64, max_length=64)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    output_directory: str = Field(min_length=1)
    action: OutputPreparationAction
    mode_policy: OutputModePolicy
    status: OutputPreparationStatus
    reviewed_by: str = Field(min_length=1)
    reviewed_at: datetime
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    authorized_actions: tuple[OutputPreparationAction, ...] = ()
    reasons: tuple[str, ...] = ()
    canonical_hash: str | None = None

    _utc_reviewed_at = field_validator("reviewed_at")(require_utc)
    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha_correction = field_validator("correction_hash")(require_sha256)
    _sha_original = field_validator("original_authorization_result_hash")(require_sha256)
    _sha_request = field_validator("request_hash")(require_sha256)
    _sha_specification = field_validator("specification_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class OutputPreflightEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.output-preparation-preflight/v2"
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    output_directory: str = Field(min_length=1)
    stdout_path: str = Field(min_length=1)
    stderr_path: str = Field(min_length=1)
    authorization_status: str = Field(min_length=1)
    mode_observed: str | None = None
    parent_exists: bool | None = None
    parent_writable: bool | None = None
    output_exists: bool | None = None
    output_is_symlink: bool | None = None
    ancestors_safe: bool | None = None
    parent_mode_observed: str | None = None
    parent_setgid_observed: bool | None = None
    mode_policy: OutputModePolicy = OutputModePolicy.EXACT_REQUESTED_MODE
    permission_normalization_authorized: bool = False
    filesystem_type: str | None = None
    acl_status: str = "UNVERIFIED"
    remote_observation: str = "NOT_RUN"
    status: OutputPreparationStatus
    failures: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0
    target_directories: tuple[str, ...] = ()
    directory_observations: tuple[dict[str, Any], ...] = ()
    checked_at: datetime
    canonical_hash: str | None = None

    _utc_checked_at = field_validator("checked_at")(require_utc)
    _sha_request = field_validator("request_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class OutputPreparationAttemptEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.output-preparation-attempt/v2"
    attempt_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    output_directory: str = Field(min_length=1)
    action: OutputPreparationAction = OutputPreparationAction.CREATE_OUTPUT_DIRECTORY
    authorization_status: OutputPreparationStatus
    status: OutputPreparationAttemptStatus
    remote_command: tuple[str, ...] = ()
    normalization_command: tuple[str, ...] = ()
    mode_policy: OutputModePolicy = OutputModePolicy.EXACT_REQUESTED_MODE
    parent_mode_observed: str | None = None
    parent_setgid_observed: bool | None = None
    mode_before: str | None = None
    mode_after: str | None = None
    filesystem_type: str | None = None
    acl_status: str = "UNVERIFIED"
    started_at: datetime
    finished_at: datetime
    mode_requested: str = "700"
    failures: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0
    target_directories: tuple[str, ...] = ()
    remote_commands: tuple[tuple[str, ...], ...] = ()
    normalization_commands: tuple[tuple[str, ...], ...] = ()
    canonical_hash: str | None = None

    _utc_started_at = field_validator("started_at")(require_utc)
    _utc_finished_at = field_validator("finished_at")(require_utc)
    _sha_request = field_validator("request_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class OutputRecoveryRequest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.output-recovery-request/v1"
    recovery_request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    output_request_id: str = Field(min_length=1)
    output_request_hash: str = Field(min_length=64, max_length=64)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    failed_attempt_id: str = Field(min_length=1)
    output_directory: str = Field(min_length=1)
    approved_project_root: str = Field(min_length=1)
    target_host: str | None = None
    target_user: str | None = None
    expected_owner: str = Field(min_length=1)
    expected_current_mode: str = "2700"
    requested_mode: str = "0700"
    action: OutputRecoveryAction = OutputRecoveryAction.NORMALIZE_OUTPUT_DIRECTORY_MODE
    requested_by: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    created_at: datetime
    canonical_hash: str | None = None

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha_output_request = field_validator("output_request_hash")(require_sha256)
    _sha_specification = field_validator("specification_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)

    @field_validator("output_directory", "approved_project_root")
    @classmethod
    def _validate_paths(cls, value: str, info):
        return _safe_path(value, info.field_name)

    @field_validator("recovery_request_id", "failed_attempt_id")
    @classmethod
    def _validate_ids(cls, value: str) -> str:
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", value) is None:
            raise ValueError("unsafe recovery identifier")
        return value

    @model_validator(mode="after")
    def _validate_recovery_scope(self) -> "OutputRecoveryRequest":
        if self.action is not OutputRecoveryAction.NORMALIZE_OUTPUT_DIRECTORY_MODE:
            raise ValueError("unsupported output recovery action")
        if self.expected_current_mode != "2700":
            raise ValueError("recovery is limited to the observed recoverable mode 2700")
        if self.requested_mode != "0700":
            raise ValueError("recovery must request exact mode 0700")
        if self.output_directory == self.approved_project_root or not _under_root(self.output_directory, self.approved_project_root):
            raise ValueError("recovery destination is outside the approved project root")
        return self


class OutputRecoveryAuthorization(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_type: str = "OUTPUT_DIRECTORY_MODE_RECOVERY"
    recovery_request_id: str = Field(min_length=1)
    recovery_request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    output_directory: str = Field(min_length=1)
    action: OutputRecoveryAction = OutputRecoveryAction.NORMALIZE_OUTPUT_DIRECTORY_MODE
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha_request = field_validator("recovery_request_hash")(require_sha256)
    _sha_specification = field_validator("specification_hash")(require_sha256)


class OutputRecoveryAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    recovery_request_id: str = Field(min_length=1)
    recovery_request_hash: str = Field(min_length=64, max_length=64)
    status: OutputRecoveryAuthorizationStatus
    authorized_by: str | None = None
    authorized_actions: tuple[OutputRecoveryAction, ...] = ()
    reasons: tuple[str, ...] = ()

    _sha_request = field_validator("recovery_request_hash")(require_sha256)


class OutputRecoveryEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.output-recovery-evidence/v1"
    attempt_id: str = Field(min_length=1)
    recovery_request_id: str = Field(min_length=1)
    recovery_request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    failed_attempt_id: str = Field(min_length=1)
    output_directory: str = Field(min_length=1)
    action: OutputRecoveryAction = OutputRecoveryAction.NORMALIZE_OUTPUT_DIRECTORY_MODE
    authorization_status: OutputRecoveryAuthorizationStatus
    status: OutputRecoveryAttemptStatus
    remote_command: tuple[str, ...] = ()
    mode_before: str | None = None
    mode_after: str | None = None
    owner_before: str | None = None
    owner_after: str | None = None
    directory_empty: bool | None = None
    destination_is_symlink: bool | None = None
    started_at: datetime
    finished_at: datetime
    failures: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0
    canonical_hash: str | None = None

    _utc_started_at = field_validator("started_at")(require_utc)
    _utc_finished_at = field_validator("finished_at")(require_utc)
    _sha_request = field_validator("recovery_request_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


def request_hash(request: OutputPreparationRequest) -> str:
    payload = request.model_dump(mode="python", exclude={"canonical_hash"})
    # v1 records predate the explicit mode policy.  Preserve their exact
    # request hash while requiring v2 requests to bind the new policy.
    if request.schema_version == "cora.output-preparation-request/v1":
        payload.pop("mode_policy", None)
    for field_name in (
        "target_directories",
        "workload_family",
        "readiness_revision",
        "readiness_hash",
        "dynamic_plan_hash",
        "assignment_manifest_hash",
        "scheduler_validation_id",
        "scheduler_validation_hash",
        "execution_attempt_id",
        "target_passport_id",
    ):
        if not payload.get(field_name):
            payload.pop(field_name, None)
    return sha256_digest(payload)


def assert_request_hash(request: OutputPreparationRequest) -> None:
    expected = request_hash(request)
    if request.canonical_hash != expected:
        raise ValueError(f"output preparation request hash mismatch: expected {expected}, got {request.canonical_hash}")


def recovery_request_hash(request: OutputRecoveryRequest) -> str:
    return sha256_digest(request.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_recovery_request_hash(request: OutputRecoveryRequest) -> None:
    expected = recovery_request_hash(request)
    if request.canonical_hash != expected:
        raise ValueError(f"output recovery request hash mismatch: expected {expected}, got {request.canonical_hash}")


def recovery_authorization_result(
    request: OutputRecoveryRequest,
    authorization: OutputRecoveryAuthorization,
) -> OutputRecoveryAuthorizationResult:
    reasons: set[str] = set()
    try:
        assert_recovery_request_hash(request)
    except Exception:
        reasons.add("RECOVERY_REQUEST_HASH_INVALID")
    if authorization.authorization_type != "OUTPUT_DIRECTORY_MODE_RECOVERY":
        reasons.add("AUTHORIZATION_TYPE_INVALID")
    if authorization.recovery_request_id != request.recovery_request_id:
        reasons.add("RECOVERY_REQUEST_ID_MISMATCH")
    if authorization.recovery_request_hash != request.canonical_hash:
        reasons.add("RECOVERY_REQUEST_HASH_MISMATCH")
    if authorization.run_id != request.run_id:
        reasons.add("RUN_ID_MISMATCH")
    if authorization.specification_id != request.specification_id or authorization.specification_hash != request.specification_hash:
        reasons.add("SPECIFICATION_BINDING_MISMATCH")
    if authorization.output_directory != request.output_directory:
        reasons.add("OUTPUT_DIRECTORY_MISMATCH")
    if authorization.action is not request.action:
        reasons.add("ACTION_SCOPE_MISMATCH")
    if authorization.mode_policy is not request.mode_policy:
        reasons.add("MODE_POLICY_MISMATCH")
    if authorization.decision is ApprovalDecision.REJECTED:
        return OutputRecoveryAuthorizationResult(
            recovery_request_id=request.recovery_request_id,
            recovery_request_hash=request.canonical_hash or "0" * 64,
            status=OutputRecoveryAuthorizationStatus.DENIED,
            authorized_by=authorization.authorized_by,
            reasons=("AUTHORIZATION_REJECTED",),
        )
    if reasons:
        return OutputRecoveryAuthorizationResult(
            recovery_request_id=request.recovery_request_id,
            recovery_request_hash=request.canonical_hash or "0" * 64,
            status=OutputRecoveryAuthorizationStatus.BLOCKED,
            authorized_by=authorization.authorized_by,
            reasons=tuple(sorted(reasons)),
        )
    return OutputRecoveryAuthorizationResult(
        recovery_request_id=request.recovery_request_id,
        recovery_request_hash=request.canonical_hash or "0" * 64,
        status=OutputRecoveryAuthorizationStatus.AUTHORIZED,
        authorized_by=authorization.authorized_by,
        authorized_actions=(request.action,),
    )


def authorization_result(
    request: OutputPreparationRequest,
    authorization: OutputPreparationAuthorization,
) -> OutputPreparationAuthorizationResult:
    reasons: set[str] = set()
    try:
        assert_request_hash(request)
    except Exception:
        reasons.add("REQUEST_HASH_INVALID")
    if authorization.authorization_type != "OUTPUT_DIRECTORY_PREPARATION":
        reasons.add("AUTHORIZATION_TYPE_INVALID")
    if authorization.request_id != request.request_id:
        reasons.add("REQUEST_ID_MISMATCH")
    if authorization.request_hash != request.canonical_hash:
        reasons.add("REQUEST_HASH_MISMATCH")
    if authorization.run_id != request.run_id:
        reasons.add("RUN_ID_MISMATCH")
    if authorization.specification_id != request.specification_id or authorization.specification_hash != request.specification_hash:
        reasons.add("SPECIFICATION_BINDING_MISMATCH")
    if authorization.output_directory != request.output_directory:
        reasons.add("OUTPUT_DIRECTORY_MISMATCH")
    if authorization.action is not request.action:
        reasons.add("ACTION_SCOPE_MISMATCH")
    if authorization.mode_policy is not request.mode_policy:
        reasons.add("MODE_POLICY_MISMATCH")
    if authorization.decision is ApprovalDecision.REJECTED:
        return OutputPreparationAuthorizationResult(
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=OutputPreparationStatus.DENIED,
            authorized_by=authorization.authorized_by,
            reasons=("AUTHORIZATION_REJECTED",),
        )
    if reasons:
        return OutputPreparationAuthorizationResult(
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=OutputPreparationStatus.BLOCKED,
            authorized_by=authorization.authorized_by,
            reasons=tuple(sorted(reasons)),
        )
    return OutputPreparationAuthorizationResult(
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        status=OutputPreparationStatus.AUTHORIZED,
        authorized_by=authorization.authorized_by,
        authorized_actions=(request.action,),
    )


def authorization_result_record_hash(result: OutputPreparationAuthorizationResult) -> str:
    """Hash the complete immutable authorization result record."""

    return sha256_digest(result.model_dump(mode="python"))


def correction_hash(correction: OutputPreparationAuthorizationCorrection) -> str:
    return sha256_digest(correction.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_correction_hash(correction: OutputPreparationAuthorizationCorrection) -> None:
    expected = correction_hash(correction)
    if correction.canonical_hash != expected:
        raise ValueError(f"output authorization correction hash mismatch: expected {expected}, got {correction.canonical_hash}")


def correction_result_hash(result: OutputPreparationAuthorizationCorrectionResult) -> str:
    return sha256_digest(result.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_correction_result_hash(result: OutputPreparationAuthorizationCorrectionResult) -> None:
    expected = correction_result_hash(result)
    if result.canonical_hash != expected:
        raise ValueError(f"output authorization correction result hash mismatch: expected {expected}, got {result.canonical_hash}")


def correction_authorization_result(
    request: OutputPreparationRequest,
    correction: OutputPreparationAuthorizationCorrection,
    original_result: OutputPreparationAuthorizationResult,
    *,
    specification_id: str,
    specification_hash: str,
) -> OutputPreparationAuthorizationCorrectionResult:
    """Validate a correction against the original blocked result and request."""

    reasons: set[str] = set()
    try:
        assert_request_hash(request)
    except Exception:
        reasons.add("REQUEST_HASH_INVALID")
    try:
        assert_correction_hash(correction)
    except Exception:
        reasons.add("CORRECTION_HASH_INVALID")

    original_hash = authorization_result_record_hash(original_result)
    if original_result.status is not OutputPreparationStatus.BLOCKED:
        reasons.add("ORIGINAL_AUTHORIZATION_NOT_BLOCKED")
    if original_result.request_id != request.request_id or original_result.request_hash != request.canonical_hash:
        reasons.add("ORIGINAL_AUTHORIZATION_BINDING_MISMATCH")
    if correction.original_authorization_result_hash != original_hash:
        reasons.add("ORIGINAL_AUTHORIZATION_RESULT_HASH_MISMATCH")
    if correction.request_id != request.request_id:
        reasons.add("REQUEST_ID_MISMATCH")
    if correction.request_hash != request.canonical_hash:
        reasons.add("REQUEST_HASH_MISMATCH")
    if correction.run_id != request.run_id:
        reasons.add("RUN_ID_MISMATCH")
    if correction.specification_id != specification_id or correction.specification_hash != specification_hash:
        reasons.add("SPECIFICATION_BINDING_MISMATCH")
    if correction.output_directory != request.output_directory:
        reasons.add("OUTPUT_DIRECTORY_MISMATCH")
    if correction.action is not request.action:
        reasons.add("ACTION_SCOPE_MISMATCH")
    if correction.mode_policy is not request.mode_policy:
        reasons.add("MODE_POLICY_MISMATCH")

    if correction.decision is ApprovalDecision.REJECTED:
        status = OutputPreparationStatus.DENIED
        result_reasons = ("AUTHORIZATION_REJECTED",)
        authorized_actions: tuple[OutputPreparationAction, ...] = ()
    elif reasons:
        status = OutputPreparationStatus.BLOCKED
        result_reasons = tuple(sorted(reasons))
        authorized_actions = ()
    else:
        corrected_authorization = OutputPreparationAuthorization(
            request_id=correction.request_id,
            request_hash=correction.request_hash,
            run_id=correction.run_id,
            specification_id=correction.specification_id,
            specification_hash=correction.specification_hash,
            output_directory=correction.output_directory,
            action=correction.action,
            mode_policy=correction.mode_policy,
            decision=correction.decision,
            authorized_by=correction.authorized_by,
            authorized_at=correction.authorized_at,
            reason=correction.reason,
        )
        validated = authorization_result(request, corrected_authorization)
        status = validated.status
        result_reasons = validated.reasons
        authorized_actions = validated.authorized_actions

    result = OutputPreparationAuthorizationCorrectionResult(
        correction_id=correction.correction_id,
        correction_hash=correction.canonical_hash or "0" * 64,
        original_authorization_result_hash=original_hash,
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        specification_id=correction.specification_id,
        specification_hash=correction.specification_hash,
        output_directory=request.output_directory,
        action=correction.action,
        mode_policy=correction.mode_policy,
        status=status,
        reviewed_by=correction.reviewed_by,
        reviewed_at=correction.reviewed_at,
        authorized_by=correction.authorized_by,
        authorized_at=correction.authorized_at,
        authorized_actions=authorized_actions,
        reasons=result_reasons,
    )
    return result.model_copy(update={"canonical_hash": correction_result_hash(result)})
