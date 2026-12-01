"""Governed private SIF staging.

Staging is deliberately separate from the artifact-resolution plan and from
execution authorization.  A request binds one verified local SIF to one
target path; a human decision authorizes only that request and the
``STAGE_PRIVATE`` action.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import json
import os
from pathlib import Path
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator, field_validator

from cora.core.canonical import assert_blueprint_hash, sha256_digest
from cora.core.enums import ApprovalDecision, ArtifactAction
from cora.core.models import require_sha256, require_utc
from cora.providers.mn5_slurm.execution import sha256_file
from cora.providers.mn5_slurm.staging import (
    MN5StagingActions,
    RemoteStagingPreflight,
    StagingTransferObservation,
    TargetArtifactVerification,
)

from .preparation import (
    PreparationAttemptEvidence,
    PreparationAttemptStatus,
    PreparationContext,
    SIFVerificationStatus,
    load_preparation_context,
    load_preparation_evidence,
)


class StagingValidationError(ValueError):
    """Staging evidence or a governance binding is invalid."""


class StagingBlockedError(RuntimeError):
    """A staging operation is not authorized or its prerequisites are blocked."""


class StagingStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


class StagingAttemptStatus(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    BLOCKED = "BLOCKED"


class StagingVerificationStatus(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    NOT_RUN = "NOT_RUN"


def _safe_path(value: str, *, label: str) -> str:
    if (
        not value.startswith("/")
        or any(char in value for char in (";", "|", "&", "`", "\n", "\r", " "))
        or ".." in value.split("/")
    ):
        raise ValueError(f"{label} must be a safe absolute path")
    return value


def _safe_id(value: str, *, label: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", value) is None:
        raise ValueError(f"unsafe {label}")
    return value


def _under_root(path: str, root: str) -> bool:
    normalized_root = root.rstrip("/") or "/"
    return path.startswith(normalized_root + "/")


def _host_equivalent(observed: str | None, declared: str) -> bool:
    if not observed:
        return False
    observed_value = observed.strip().lower().rstrip(".")
    declared_value = declared.strip().lower().rstrip(".")
    return observed_value == declared_value or (
        "." in declared_value and observed_value == declared_value.split(".", 1)[0]
    )


class StagingRequest(BaseModel):
    """Immutable, exact-file request for one private SIF transfer."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.private-sif-staging-request/v1"
    staging_request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    source_conversion_attempt_id: str = Field(min_length=1)
    source_artifact_id: str = Field(min_length=1)
    source_sif_path: str = Field(min_length=1)
    source_sif_sha256: str = Field(min_length=64, max_length=64)
    target_platform: str = Field(min_length=1)
    target_identity: str = Field(min_length=1)
    ssh_host: str = Field(min_length=1)
    ssh_user: str = Field(min_length=1)
    transfer_host: str = Field(min_length=1)
    transfer_user: str = Field(min_length=1)
    destination_path: str = Field(min_length=1)
    approved_target_root: str = Field(min_length=1)
    target_runtime_module: str = Field(min_length=1)
    target_runtime_binary: str = Field(min_length=1)
    action_scope: tuple[ArtifactAction, ...] = (ArtifactAction.STAGE_PRIVATE,)
    created_at: datetime
    created_by: str = Field(min_length=1)
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)
    _sha256_source_sif = field_validator("source_sif_sha256")(require_sha256)
    _sha256_canonical_hash = field_validator("canonical_hash")(require_sha256)

    @field_validator("source_sif_path", "destination_path", "approved_target_root", "target_runtime_binary")
    @classmethod
    def _validate_paths(cls, value: str, info: Any) -> str:
        return _safe_path(value, label=info.field_name)

    @field_validator("staging_request_id")
    @classmethod
    def _validate_request_id(cls, value: str) -> str:
        return _safe_id(value, label="staging request ID")

    @model_validator(mode="after")
    def _validate_scope_and_destination(self) -> "StagingRequest":
        if self.action_scope != (ArtifactAction.STAGE_PRIVATE,):
            raise ValueError("staging request scope must be exactly STAGE_PRIVATE")
        if not _under_root(self.destination_path, self.approved_target_root):
            raise ValueError("destination is outside the approved target root")
        return self


class StagingAuthorizationRecord(BaseModel):
    """Explicit human decision bound to the canonical staging request."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_type: str = "PRIVATE_SIF_STAGING"
    staging_request_id: str = Field(min_length=1)
    staging_request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    source_conversion_attempt_id: str = Field(min_length=1)
    source_sif_path: str = Field(min_length=1)
    source_sif_sha256: str = Field(min_length=64, max_length=64)
    destination_path: str = Field(min_length=1)
    action_scope: tuple[ArtifactAction, ...] = (ArtifactAction.STAGE_PRIVATE,)
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)
    _sha256_request_hash = field_validator("staging_request_hash")(require_sha256)
    _sha256_source_sif = field_validator("source_sif_sha256")(require_sha256)


class StagingAuthorizationStatus(str, Enum):
    AUTHORIZED = "AUTHORIZED"
    BLOCKED = "BLOCKED"
    DENIED = "DENIED"


class StagingAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    staging_request_id: str = Field(min_length=1)
    staging_request_hash: str = Field(min_length=64, max_length=64)
    status: StagingAuthorizationStatus
    authorized_actions: tuple[ArtifactAction, ...] = ()
    authorized_by: str | None = None
    reasons: tuple[str, ...] = ()

    _sha256_request_hash = field_validator("staging_request_hash")(require_sha256)


class StagingPreflight(BaseModel):
    """Read-only local/target preflight; it never creates remote state."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    staging_request_id: str | None = None
    source_conversion_attempt_id: str = Field(min_length=1)
    source_sif_path: str = Field(min_length=1)
    source_sif_sha256_recorded: str = Field(min_length=64, max_length=64)
    source_sif_sha256_observed: str | None = None
    source_sif_permissions: str | None = None
    target_platform: str = Field(min_length=1)
    target_identity_declared: str = Field(min_length=1)
    target_identity_observed: str | None = None
    ssh_host: str = Field(min_length=1)
    ssh_user: str = Field(min_length=1)
    transfer_host: str = Field(min_length=1)
    transfer_user: str = Field(min_length=1)
    observed_control_hostname: str | None = None
    observed_control_username: str | None = None
    observed_transfer_hostname: str | None = None
    observed_transfer_username: str | None = None
    destination_path: str = Field(min_length=1)
    destination_parent_accessible: bool | None = None
    destination_exists: bool | None = None
    destination_is_symlink: bool | None = None
    filesystem_info: str | None = None
    filesystem_type: str | None = None
    hardlink_publication_supported: bool = False
    quota_info: str | None = None
    target_runtime_version: str | None = None
    authorization_status: str = "MISSING"
    status: StagingStatus
    blockers: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0
    generated_at: datetime

    _utc_generated_at = field_validator("generated_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)
    _sha256_source_recorded = field_validator("source_sif_sha256_recorded")(require_sha256)
    _sha256_source_observed = field_validator("source_sif_sha256_observed")(require_sha256)


class StagingAttemptEvidence(BaseModel):
    """Immutable evidence for one transfer attempt, including failures."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.private-sif-staging-evidence/v1"
    attempt_id: str = Field(min_length=1)
    staging_request_id: str = Field(min_length=1)
    staging_request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    staging_authorized_by: str = Field(min_length=1)
    authorized_action: ArtifactAction = ArtifactAction.STAGE_PRIVATE
    source_conversion_attempt_id: str = Field(min_length=1)
    source_artifact_id: str = Field(min_length=1)
    source_sif_path: str = Field(min_length=1)
    source_sif_sha256: str = Field(min_length=64, max_length=64)
    target_platform: str = Field(min_length=1)
    target_identity: str = Field(min_length=1)
    ssh_host: str = Field(min_length=1)
    ssh_user: str = Field(min_length=1)
    transfer_host: str = Field(min_length=1)
    transfer_user: str = Field(min_length=1)
    observed_control_hostname: str | None = None
    observed_control_username: str | None = None
    observed_transfer_hostname: str | None = None
    observed_transfer_username: str | None = None
    destination_path: str = Field(min_length=1)
    temporary_path: str = Field(min_length=1)
    transfer_method: str = "scp"
    transfer_started_at: datetime
    transfer_finished_at: datetime
    publication_method: str = "same-filesystem-hard-link"
    local_sha256_before_transfer: str | None = None
    local_sha256_after_transfer: str | None = None
    remote_temporary_sha256: str | None = None
    remote_temporary_mode_owner: str | None = None
    remote_final_sha256: str | None = None
    remote_mode_owner: str | None = None
    temporary_removed: bool = False
    exclusive_publication: bool = False
    conversion_tool: str | None = None
    target_runtime_module: str = Field(min_length=1)
    target_runtime_version: str | None = None
    transfer_exit_status: int | None = None
    verification_result: StagingVerificationStatus = StagingVerificationStatus.NOT_RUN
    status: StagingAttemptStatus
    failures: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0

    _utc_started = field_validator("transfer_started_at")(require_utc)
    _utc_finished = field_validator("transfer_finished_at")(require_utc)
    _sha256_request_hash = field_validator("staging_request_hash")(require_sha256)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)
    _sha256_source = field_validator("source_sif_sha256")(require_sha256)
    _sha256_local_before = field_validator("local_sha256_before_transfer")(require_sha256)
    _sha256_local_after = field_validator("local_sha256_after_transfer")(require_sha256)
    _sha256_remote_tmp = field_validator("remote_temporary_sha256")(require_sha256)
    _sha256_remote_final = field_validator("remote_final_sha256")(require_sha256)


class StagingVerificationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.private-sif-target-verification/v1"
    staging_request_id: str = Field(min_length=1)
    staging_request_hash: str = Field(min_length=64, max_length=64)
    attempt_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    destination_path: str = Field(min_length=1)
    source_sif_sha256: str = Field(min_length=64, max_length=64)
    target_sha256: str | None = None
    target_identity: str = Field(min_length=1)
    target_runtime_module: str = Field(min_length=1)
    target_runtime_version: str | None = None
    target_mode_owner: str | None = None
    sif_inspect_status: str = "NOT_RUN"
    sif_list_status: str = "NOT_RUN"
    status: StagingVerificationStatus
    failures: tuple[str, ...] = ()
    verified_at: datetime

    _utc_verified_at = field_validator("verified_at")(require_utc)
    _sha256_request_hash = field_validator("staging_request_hash")(require_sha256)
    _sha256_source = field_validator("source_sif_sha256")(require_sha256)
    _sha256_target = field_validator("target_sha256")(require_sha256)


@dataclass(frozen=True)
class StagingContext:
    run_path: Path
    preparation: PreparationContext
    conversion: PreparationAttemptEvidence


def staging_request_hash(request: StagingRequest) -> str:
    return sha256_digest(request.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_staging_request_hash(request: StagingRequest) -> None:
    expected = staging_request_hash(request)
    if request.canonical_hash != expected:
        raise StagingValidationError("staging request canonical hash mismatch")


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise StagingValidationError(f"invalid staging evidence JSON: {path.name}") from exc


def _require_file(path: Path) -> None:
    if not path.is_file():
        raise StagingValidationError(f"required staging evidence missing: {path.name}")


def _exclusive_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value.model_dump(mode="json") if hasattr(value, "model_dump") else value,
                  handle, indent=2, sort_keys=True)
        handle.write("\n")


def _target_metadata(context: PreparationContext) -> tuple[str, str, str, str]:
    metadata = context.target.provider_metadata
    platform = metadata.get("target_id") or "mn5"
    identity = metadata.get("live_target_identity")
    user = metadata.get("live_authenticated_user")
    module = metadata.get("live_singularity_module")
    binary = metadata.get("live_singularity_binary")
    if not all((identity, user, module, binary)):
        raise StagingValidationError("target passport lacks live SSH/runtime identity evidence")
    return platform, identity, module, binary


def load_staging_context(run_path: Path, conversion_attempt_id: str) -> StagingContext:
    preparation = load_preparation_context(run_path)
    conversion = load_preparation_evidence(run_path, conversion_attempt_id)
    if conversion.status is not PreparationAttemptStatus.SUCCEEDED:
        raise StagingValidationError("conversion attempt is not SUCCEEDED")
    if conversion.sif_verification is not SIFVerificationStatus.PASS:
        raise StagingValidationError("conversion SIF verification is not PASS")
    if conversion.output_sif_path is None or conversion.output_sif_sha256 is None:
        raise StagingValidationError("verified conversion has no SIF path or SHA-256")
    if conversion.run_id != preparation.run_id:
        raise StagingValidationError("conversion/run binding mismatch")
    if conversion.candidate_id != preparation.blueprint.selected_candidate.candidate_id:
        raise StagingValidationError("conversion/candidate binding mismatch")
    if conversion.blueprint_id != preparation.blueprint.blueprint_id:
        raise StagingValidationError("conversion/blueprint binding mismatch")
    if conversion.blueprint_hash != preparation.blueprint.canonical_hash:
        raise StagingValidationError("conversion/blueprint hash mismatch")
    if conversion.artifact_manifest_id != preparation.manifest.manifest_id:
        raise StagingValidationError("conversion/manifest binding mismatch")
    if conversion.artifact_resolution_plan_id != preparation.resolution_plan.plan_id:
        raise StagingValidationError("conversion/resolution plan binding mismatch")

    sif = Path(conversion.output_sif_path).expanduser()
    if sif.is_symlink() or not sif.is_file():
        raise StagingValidationError("verified local SIF is missing or is a symlink")
    mode = sif.stat().st_mode & 0o777
    if mode & 0o077:
        raise StagingValidationError("local SIF is accessible by group or other users")
    observed = sha256_file(sif)
    if observed != conversion.output_sif_sha256:
        raise StagingValidationError("local SIF SHA-256 does not match conversion evidence")
    if conversion.source_artifact_id != preparation.source_artifact.artifact_id:
        raise StagingValidationError("conversion/source artifact binding mismatch")
    _target_metadata(preparation)
    return StagingContext(run_path=preparation.run_path, preparation=preparation, conversion=conversion)


def create_staging_request(
    context: StagingContext,
    *,
    staging_request_id: str,
    target_platform: str,
    target_identity: str,
    ssh_host: str,
    ssh_user: str,
    transfer_host: str,
    transfer_user: str,
    destination_path: str,
    approved_target_root: str,
    target_runtime_module: str,
    target_runtime_binary: str,
    created_by: str,
    created_at: datetime,
) -> StagingRequest:
    assert_blueprint_hash(context.preparation.blueprint)
    _safe_path(destination_path, label="destination_path")
    _safe_path(approved_target_root, label="approved_target_root")
    if not _under_root(destination_path, approved_target_root):
        raise StagingValidationError("destination is outside the approved target project tree")
    expected_platform, expected_identity, expected_module, expected_binary = _target_metadata(context.preparation)
    if (target_platform, target_identity, target_runtime_module, target_runtime_binary) != (
        expected_platform, expected_identity, expected_module, expected_binary
    ):
        raise StagingValidationError("staging target identity/runtime does not match target passport")
    request = StagingRequest(
        staging_request_id=staging_request_id,
        run_id=context.preparation.run_id,
        candidate_id=context.preparation.blueprint.selected_candidate.candidate_id,
        blueprint_id=context.preparation.blueprint.blueprint_id,
        blueprint_hash=context.preparation.blueprint.canonical_hash or "0" * 64,
        artifact_manifest_id=context.preparation.manifest.manifest_id,
        artifact_resolution_plan_id=context.preparation.resolution_plan.plan_id,
        source_conversion_attempt_id=context.conversion.attempt_id,
        source_artifact_id=context.preparation.source_artifact.artifact_id,
        source_sif_path=context.conversion.output_sif_path or "",
        source_sif_sha256=context.conversion.output_sif_sha256 or "0" * 64,
        target_platform=target_platform,
        target_identity=target_identity,
        ssh_host=ssh_host,
        ssh_user=ssh_user,
        transfer_host=transfer_host,
        transfer_user=transfer_user,
        destination_path=destination_path,
        approved_target_root=approved_target_root,
        target_runtime_module=target_runtime_module,
        target_runtime_binary=target_runtime_binary,
        created_at=created_at,
        created_by=created_by,
    )
    return request.model_copy(update={"canonical_hash": staging_request_hash(request)})


def validate_staging_request(context: StagingContext, request: StagingRequest) -> None:
    assert_staging_request_hash(request)
    expected_platform, expected_identity, expected_module, expected_binary = _target_metadata(context.preparation)
    checks = {
        "STAGING_REQUEST_RUN_MISMATCH": request.run_id == context.preparation.run_id,
        "STAGING_REQUEST_CANDIDATE_MISMATCH": request.candidate_id == context.preparation.blueprint.selected_candidate.candidate_id,
        "STAGING_REQUEST_BLUEPRINT_MISMATCH": request.blueprint_id == context.preparation.blueprint.blueprint_id,
        "STAGING_REQUEST_BLUEPRINT_HASH_MISMATCH": request.blueprint_hash == context.preparation.blueprint.canonical_hash,
        "STAGING_REQUEST_MANIFEST_MISMATCH": request.artifact_manifest_id == context.preparation.manifest.manifest_id,
        "STAGING_REQUEST_PLAN_MISMATCH": request.artifact_resolution_plan_id == context.preparation.resolution_plan.plan_id,
        "STAGING_REQUEST_CONVERSION_ATTEMPT_MISMATCH": request.source_conversion_attempt_id == context.conversion.attempt_id,
        "STAGING_REQUEST_ARTIFACT_MISMATCH": request.source_artifact_id == context.preparation.source_artifact.artifact_id,
        "STAGING_REQUEST_SIF_PATH_MISMATCH": request.source_sif_path == context.conversion.output_sif_path,
        "STAGING_REQUEST_SIF_SHA256_MISMATCH": request.source_sif_sha256 == context.conversion.output_sif_sha256,
        "STAGING_REQUEST_TARGET_PLATFORM_MISMATCH": request.target_platform == expected_platform,
        "STAGING_REQUEST_TARGET_IDENTITY_MISMATCH": request.target_identity == expected_identity,
        "STAGING_REQUEST_RUNTIME_MODULE_MISMATCH": request.target_runtime_module == expected_module,
        "STAGING_REQUEST_RUNTIME_BINARY_MISMATCH": request.target_runtime_binary == expected_binary,
        "STAGING_REQUEST_DESTINATION_OUTSIDE_ROOT": _under_root(request.destination_path, request.approved_target_root),
    }
    failures = tuple(sorted(key for key, passed in checks.items() if not passed))
    if failures:
        raise StagingValidationError(",".join(failures))


def create_staging_authorization(
    request: StagingRequest,
    *,
    decision: ApprovalDecision,
    authorized_by: str,
    authorized_at: datetime,
    reason: str,
) -> StagingAuthorizationRecord:
    assert_staging_request_hash(request)
    return StagingAuthorizationRecord(
        staging_request_id=request.staging_request_id,
        staging_request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        candidate_id=request.candidate_id,
        blueprint_id=request.blueprint_id,
        blueprint_hash=request.blueprint_hash,
        artifact_manifest_id=request.artifact_manifest_id,
        artifact_resolution_plan_id=request.artifact_resolution_plan_id,
        source_conversion_attempt_id=request.source_conversion_attempt_id,
        source_sif_path=request.source_sif_path,
        source_sif_sha256=request.source_sif_sha256,
        destination_path=request.destination_path,
        decision=decision,
        authorized_by=authorized_by,
        authorized_at=authorized_at,
        reason=reason,
    )


def authorize_staging_request(
    context: StagingContext,
    request: StagingRequest,
    authorization: StagingAuthorizationRecord | None,
) -> StagingAuthorizationResult:
    try:
        validate_staging_request(context, request)
    except Exception as exc:
        return StagingAuthorizationResult(
            staging_request_id=request.staging_request_id,
            staging_request_hash=request.canonical_hash or "0" * 64,
            status=StagingAuthorizationStatus.BLOCKED,
            reasons=(str(exc),),
        )
    if authorization is None:
        return StagingAuthorizationResult(
            staging_request_id=request.staging_request_id,
            staging_request_hash=request.canonical_hash or "0" * 64,
            status=StagingAuthorizationStatus.BLOCKED,
            reasons=("STAGING_AUTHORIZATION_REQUIRED",),
        )
    binding_checks = {
        "STAGING_AUTH_REQUEST_ID_MISMATCH": authorization.staging_request_id == request.staging_request_id,
        "STAGING_AUTH_REQUEST_HASH_MISMATCH": authorization.staging_request_hash == request.canonical_hash,
        "STAGING_AUTH_RUN_MISMATCH": authorization.run_id == request.run_id,
        "STAGING_AUTH_CANDIDATE_MISMATCH": authorization.candidate_id == request.candidate_id,
        "STAGING_AUTH_BLUEPRINT_MISMATCH": authorization.blueprint_id == request.blueprint_id,
        "STAGING_AUTH_BLUEPRINT_HASH_MISMATCH": authorization.blueprint_hash == request.blueprint_hash,
        "STAGING_AUTH_MANIFEST_MISMATCH": authorization.artifact_manifest_id == request.artifact_manifest_id,
        "STAGING_AUTH_PLAN_MISMATCH": authorization.artifact_resolution_plan_id == request.artifact_resolution_plan_id,
        "STAGING_AUTH_CONVERSION_ATTEMPT_MISMATCH": authorization.source_conversion_attempt_id == request.source_conversion_attempt_id,
        "STAGING_AUTH_SIF_PATH_MISMATCH": authorization.source_sif_path == request.source_sif_path,
        "STAGING_AUTH_SIF_SHA256_MISMATCH": authorization.source_sif_sha256 == request.source_sif_sha256,
        "STAGING_AUTH_DESTINATION_MISMATCH": authorization.destination_path == request.destination_path,
        "STAGING_AUTH_SCOPE_MISMATCH": authorization.action_scope == (ArtifactAction.STAGE_PRIVATE,),
    }
    failures = tuple(sorted(key for key, passed in binding_checks.items() if not passed))
    if failures:
        return StagingAuthorizationResult(
            staging_request_id=request.staging_request_id,
            staging_request_hash=request.canonical_hash or "0" * 64,
            status=StagingAuthorizationStatus.BLOCKED,
            authorized_by=authorization.authorized_by,
            reasons=failures,
        )
    if authorization.decision is ApprovalDecision.REJECTED:
        return StagingAuthorizationResult(
            staging_request_id=request.staging_request_id,
            staging_request_hash=request.canonical_hash or "0" * 64,
            status=StagingAuthorizationStatus.DENIED,
            authorized_by=authorization.authorized_by,
            reasons=("STAGING_AUTHORIZATION_REJECTED",),
        )
    return StagingAuthorizationResult(
        staging_request_id=request.staging_request_id,
        staging_request_hash=request.canonical_hash or "0" * 64,
        status=StagingAuthorizationStatus.AUTHORIZED,
        authorized_actions=(ArtifactAction.STAGE_PRIVATE,),
        authorized_by=authorization.authorized_by,
    )


def preflight_staging(
    context: StagingContext,
    *,
    destination_path: str,
    approved_target_root: str,
    ssh_host: str,
    ssh_user: str,
    transfer_host: str,
    transfer_user: str,
    target_platform: str,
    target_identity: str,
    request: StagingRequest | None = None,
    authorization_result: StagingAuthorizationResult | None = None,
    remote: RemoteStagingPreflight | None = None,
    generated_at: datetime | None = None,
) -> StagingPreflight:
    blockers: set[str] = set()
    expected_platform, expected_identity, _, _ = _target_metadata(context.preparation)
    observed: str | None = None
    permissions: str | None = None
    sif = Path(context.conversion.output_sif_path or "")
    try:
        observed = sha256_file(sif)
        mode = sif.stat().st_mode & 0o777
        permissions = format(mode, "03o")
    except OSError:
        blockers.add("LOCAL_SIF_READ_FAILED")
    if observed != context.conversion.output_sif_sha256:
        blockers.add("LOCAL_SIF_SHA256_MISMATCH")
    if target_platform != expected_platform:
        blockers.add("TARGET_PLATFORM_MISMATCH")
    if target_identity != expected_identity:
        blockers.add("TARGET_IDENTITY_MISMATCH")
    try:
        _safe_path(destination_path, label="destination_path")
        _safe_path(approved_target_root, label="approved_target_root")
        if not _under_root(destination_path, approved_target_root):
            blockers.add("DESTINATION_OUTSIDE_APPROVED_PROJECT_TREE")
    except ValueError:
        blockers.add("UNSAFE_DESTINATION_PATH")
    request_id = request.staging_request_id if request else None
    auth_status = "MISSING"
    if request is not None:
        try:
            validate_staging_request(context, request)
        except Exception:
            blockers.add("STAGING_REQUEST_INVALID")
        if authorization_result is None:
            blockers.add("STAGING_AUTHORIZATION_REQUIRED")
        else:
            auth_status = authorization_result.status.value
            if authorization_result.status is not StagingAuthorizationStatus.AUTHORIZED:
                blockers.add("STAGING_AUTHORIZATION_NOT_AUTHORIZED")
    else:
        blockers.add("STAGING_REQUEST_REQUIRED")
        blockers.add("STAGING_AUTHORIZATION_REQUIRED")
    if remote is None:
        blockers.add("REMOTE_PREFLIGHT_NOT_RUN")
    else:
        if not _host_equivalent(remote.observed_control_hostname, ssh_host):
            blockers.add("CONTROL_HOSTNAME_MISMATCH")
        if remote.observed_control_username != ssh_user:
            blockers.add("CONTROL_USERNAME_MISMATCH")
        if not _host_equivalent(remote.observed_transfer_hostname, transfer_host):
            blockers.add("TRANSFER_HOSTNAME_MISMATCH")
        if remote.observed_transfer_username != transfer_user:
            blockers.add("TRANSFER_USERNAME_MISMATCH")
        if not remote.hardlink_publication_supported:
            blockers.add("HARDLINK_FILESYSTEM_UNVERIFIED")
        blockers.update(remote.failures)
    return StagingPreflight(
        run_id=context.preparation.run_id,
        candidate_id=context.preparation.blueprint.selected_candidate.candidate_id,
        blueprint_id=context.preparation.blueprint.blueprint_id,
        blueprint_hash=context.preparation.blueprint.canonical_hash or "0" * 64,
        staging_request_id=request_id,
        source_conversion_attempt_id=context.conversion.attempt_id,
        source_sif_path=context.conversion.output_sif_path or "",
        source_sif_sha256_recorded=context.conversion.output_sif_sha256 or "0" * 64,
        source_sif_sha256_observed=observed,
        source_sif_permissions=permissions,
        target_platform=target_platform,
        target_identity_declared=target_identity,
        target_identity_observed=remote.observed_control_hostname if remote else None,
        ssh_host=ssh_host,
        ssh_user=ssh_user,
        transfer_host=transfer_host,
        transfer_user=transfer_user,
        observed_control_hostname=remote.observed_control_hostname if remote else None,
        observed_control_username=remote.observed_control_username if remote else None,
        observed_transfer_hostname=remote.observed_transfer_hostname if remote else None,
        observed_transfer_username=remote.observed_transfer_username if remote else None,
        destination_path=destination_path,
        destination_parent_accessible=(remote.parent_exists and remote.parent_writable) if remote else None,
        destination_exists=remote.destination_exists if remote else None,
        destination_is_symlink=remote.destination_is_symlink if remote else None,
        filesystem_info=remote.filesystem_info if remote else None,
        filesystem_type=remote.filesystem_type if remote else None,
        hardlink_publication_supported=remote.hardlink_publication_supported if remote else False,
        quota_info=remote.quota_info if remote else None,
        target_runtime_version=remote.runtime_version if remote else None,
        authorization_status=auth_status,
        status=StagingStatus.READY if not blockers else StagingStatus.BLOCKED,
        blockers=tuple(sorted(blockers)),
        generated_at=generated_at or datetime.now(timezone.utc),
    )


def _new_attempt_id(run_path: Path, requested: str | None = None) -> str:
    value = requested or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-stage-private"
    _safe_id(value, label="staging attempt ID")
    if (run_path / "artifact-staging" / value).exists():
        raise StagingValidationError("DUPLICATE_STAGING_ATTEMPT")
    return value


def _attempt_start(context: StagingContext, request: StagingRequest, authorization: StagingAuthorizationRecord, attempt_id: str) -> dict[str, Any]:
    return {
        "attempt_id": attempt_id,
        "staging_request_id": request.staging_request_id,
        "staging_request_hash": request.canonical_hash,
        "run_id": request.run_id,
        "blueprint_id": request.blueprint_id,
        "blueprint_hash": request.blueprint_hash,
        "authorized_by": authorization.authorized_by,
        "authorized_action": ArtifactAction.STAGE_PRIVATE.value,
        "source_conversion_attempt_id": request.source_conversion_attempt_id,
        "source_sif_path": request.source_sif_path,
        "source_sif_sha256": request.source_sif_sha256,
        "destination_path": request.destination_path,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "remote_writes_performed": False,
        "slurm_submission_attempts": 0,
        "kubernetes_mutations": 0,
    }


def execute_staging(
    context: StagingContext,
    request: StagingRequest,
    authorization: StagingAuthorizationRecord,
    provider: MN5StagingActions,
    *,
    attempt_id: str | None = None,
) -> StagingAttemptEvidence:
    result = authorize_staging_request(context, request, authorization)
    if result.status is not StagingAuthorizationStatus.AUTHORIZED:
        raise StagingBlockedError(";".join(result.reasons) or result.status.value)
    attempt = _new_attempt_id(context.run_path, attempt_id)
    attempt_dir = context.run_path / "artifact-staging" / attempt
    attempt_dir.mkdir(parents=True, exist_ok=False)
    _exclusive_json(attempt_dir / "attempt-start.json", _attempt_start(context, request, authorization, attempt))
    started = datetime.now(timezone.utc)
    local_before: str | None = None
    local_after: str | None = None
    observation: StagingTransferObservation | None = None
    failures: list[str] = []
    blockers: list[str] = []
    remote_writes = False
    runtime_version: str | None = None
    remote_preflight: RemoteStagingPreflight | None = None
    temporary = request.destination_path + f".cora-stage-{attempt}.tmp"
    try:
        local_before = sha256_file(Path(request.source_sif_path))
        if local_before != request.source_sif_sha256:
            failures.append("LOCAL_SIF_SHA256_MISMATCH_BEFORE_TRANSFER")
        if not failures:
            remote_preflight = provider.preflight(
                destination_path=request.destination_path,
                runtime_binary=request.target_runtime_binary,
                parent_probe_path=request.approved_target_root,
            )
            runtime_version = remote_preflight.runtime_version
            if not _host_equivalent(remote_preflight.observed_control_hostname, request.ssh_host):
                blockers.append("CONTROL_HOSTNAME_MISMATCH")
            if remote_preflight.observed_control_username != request.ssh_user:
                blockers.append("CONTROL_USERNAME_MISMATCH")
            if not _host_equivalent(remote_preflight.observed_transfer_hostname, request.transfer_host):
                blockers.append("TRANSFER_HOSTNAME_MISMATCH")
            if remote_preflight.observed_transfer_username != request.transfer_user:
                blockers.append("TRANSFER_USERNAME_MISMATCH")
            if not remote_preflight.hardlink_publication_supported:
                blockers.append("HARDLINK_FILESYSTEM_UNVERIFIED")
            blockers.extend(remote_preflight.failures)
        if not failures and not blockers:
            observation = provider.transfer_sif(
                local_path=Path(request.source_sif_path),
                destination_path=request.destination_path,
                attempt_id=attempt,
                expected_sha256=request.source_sif_sha256,
                parent_root=request.approved_target_root,
            )
            remote_writes = observation.remote_writes_performed
            failures.extend(observation.failures)
            temporary = observation.temporary_path
            runtime_version = runtime_version
            try:
                local_after = sha256_file(Path(request.source_sif_path))
            except OSError:
                failures.append("LOCAL_SIF_HASH_READ_FAILED_AFTER_TRANSFER")
            if local_after != request.source_sif_sha256:
                failures.append("LOCAL_SIF_SHA256_CHANGED_AFTER_TRANSFER")
    except Exception as exc:
        failures.append(str(exc) or type(exc).__name__)
    finished = datetime.now(timezone.utc)
    if observation is None:
        status = StagingAttemptStatus.BLOCKED if blockers else StagingAttemptStatus.FAILED
        verification = StagingVerificationStatus.NOT_RUN
        transfer_exit = None
    else:
        status = StagingAttemptStatus.SUCCEEDED if observation.status == "SUCCEEDED" and not failures and not blockers else StagingAttemptStatus.FAILED
        verification = StagingVerificationStatus.PASS if status is StagingAttemptStatus.SUCCEEDED else StagingVerificationStatus.FAIL
        transfer_exit = observation.transfer_exit_status
    evidence = StagingAttemptEvidence(
        attempt_id=attempt,
        staging_request_id=request.staging_request_id,
        staging_request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        candidate_id=request.candidate_id,
        blueprint_id=request.blueprint_id,
        blueprint_hash=request.blueprint_hash,
        artifact_manifest_id=request.artifact_manifest_id,
        artifact_resolution_plan_id=request.artifact_resolution_plan_id,
        staging_authorized_by=authorization.authorized_by,
        source_conversion_attempt_id=request.source_conversion_attempt_id,
        source_artifact_id=request.source_artifact_id,
        source_sif_path=request.source_sif_path,
        source_sif_sha256=request.source_sif_sha256,
        target_platform=request.target_platform,
        target_identity=request.target_identity,
        ssh_host=request.ssh_host,
        ssh_user=request.ssh_user,
        transfer_host=request.transfer_host,
        transfer_user=request.transfer_user,
        observed_control_hostname=remote_preflight.observed_control_hostname if remote_preflight else None,
        observed_control_username=remote_preflight.observed_control_username if remote_preflight else None,
        observed_transfer_hostname=remote_preflight.observed_transfer_hostname if remote_preflight else None,
        observed_transfer_username=remote_preflight.observed_transfer_username if remote_preflight else None,
        destination_path=request.destination_path,
        temporary_path=temporary,
        transfer_started_at=started,
        transfer_finished_at=finished,
        publication_method=observation.publication_method if observation else "same-filesystem-hard-link",
        local_sha256_before_transfer=local_before,
        local_sha256_after_transfer=local_after,
        remote_temporary_sha256=observation.remote_temporary_sha256 if observation else None,
        remote_temporary_mode_owner=observation.remote_temporary_mode_owner if observation else None,
        remote_final_sha256=observation.remote_final_sha256 if observation else None,
        remote_mode_owner=observation.remote_mode_owner if observation else None,
        temporary_removed=observation.temporary_removed if observation else False,
        exclusive_publication=observation.exclusive_publication if observation else False,
        conversion_tool=context.conversion.conversion_tool,
        target_runtime_module=request.target_runtime_module,
        target_runtime_version=runtime_version,
        transfer_exit_status=transfer_exit,
        verification_result=verification,
        status=status,
        failures=tuple(sorted(set(failures))),
        blockers=tuple(sorted(set(blockers))),
        remote_writes_performed=remote_writes,
    )
    _exclusive_json(attempt_dir / "staging-evidence.json", evidence)
    return evidence


def load_staging_request(run_path: Path) -> StagingRequest:
    path = run_path / "13-staging-request.json"
    _require_file(path)
    payload = _read_json(path)
    if payload.get("run_id") != run_path.name:
        raise StagingValidationError("staging request run binding mismatch")
    try:
        request = StagingRequest.model_validate(payload["request"])
    except Exception as exc:
        raise StagingValidationError("staging request is malformed") from exc
    if request.run_id != run_path.name:
        raise StagingValidationError("staging request run binding mismatch")
    assert_staging_request_hash(request)
    return request


def load_staging_authorization(run_path: Path) -> StagingAuthorizationRecord:
    path = run_path / "13-staging-authorization.json"
    _require_file(path)
    payload = _read_json(path)
    if payload.get("run_id") != run_path.name:
        raise StagingValidationError("staging authorization run binding mismatch")
    try:
        authorization = StagingAuthorizationRecord.model_validate(payload["authorization"])
    except Exception as exc:
        raise StagingValidationError("staging authorization is malformed") from exc
    if authorization.run_id != run_path.name:
        raise StagingValidationError("staging authorization run binding mismatch")
    return authorization


def load_staging_authorization_result(run_path: Path) -> StagingAuthorizationResult:
    path = run_path / "13-staging-authorization-result.json"
    _require_file(path)
    payload = _read_json(path)
    if payload.get("run_id") != run_path.name:
        raise StagingValidationError("staging authorization result run binding mismatch")
    try:
        return StagingAuthorizationResult.model_validate(payload["result"])
    except Exception as exc:
        raise StagingValidationError("staging authorization result is malformed") from exc


def load_staging_evidence(run_path: Path, attempt_id: str) -> StagingAttemptEvidence:
    _safe_id(attempt_id, label="staging attempt ID")
    path = run_path / "artifact-staging" / attempt_id / "staging-evidence.json"
    _require_file(path)
    try:
        evidence = StagingAttemptEvidence.model_validate(_read_json(path))
    except Exception as exc:
        raise StagingValidationError("staging attempt evidence is malformed") from exc
    if evidence.run_id != run_path.name or evidence.attempt_id != attempt_id:
        raise StagingValidationError("staging evidence run/attempt binding mismatch")
    return evidence


def verify_staged_artifact(
    context: StagingContext,
    request: StagingRequest,
    evidence: StagingAttemptEvidence,
    provider: MN5StagingActions,
) -> StagingVerificationEvidence:
    validate_staging_request(context, request)
    if evidence.status is not StagingAttemptStatus.SUCCEEDED:
        raise StagingValidationError("only a successful staging attempt can be target-verified")
    if evidence.staging_request_id != request.staging_request_id or evidence.staging_request_hash != request.canonical_hash:
        raise StagingValidationError("staging evidence/request binding mismatch")
    observed: TargetArtifactVerification = provider.verify_sif(
        destination_path=request.destination_path,
        runtime_binary=request.target_runtime_binary,
    )
    failures = list(observed.failures)
    if observed.remote_sha256 != request.source_sif_sha256:
        failures.append("TARGET_SHA256_MISMATCH")
    status = StagingVerificationStatus.PASS if not failures and observed.status == "PASS" else StagingVerificationStatus.FAIL
    return StagingVerificationEvidence(
        staging_request_id=request.staging_request_id,
        staging_request_hash=request.canonical_hash or "0" * 64,
        attempt_id=evidence.attempt_id,
        run_id=request.run_id,
        destination_path=request.destination_path,
        source_sif_sha256=request.source_sif_sha256,
        target_sha256=observed.remote_sha256,
        target_identity=request.target_identity,
        target_runtime_module=request.target_runtime_module,
        target_runtime_version=observed.runtime_version,
        target_mode_owner=observed.remote_mode_owner,
        sif_inspect_status=observed.sif_inspect_status,
        sif_list_status=observed.sif_list_status,
        status=status,
        failures=tuple(sorted(set(failures))),
        verified_at=observed.verified_at,
    )


def write_staging_request(run_path: Path, request: StagingRequest) -> None:
    if request.run_id != run_path.name:
        raise StagingValidationError("staging request/run binding mismatch")
    _exclusive_json(run_path / "13-staging-request.json", {"run_id": run_path.name, "request": request.model_dump(mode="json")})
    text_path = run_path / "13-staging-request.txt"
    with text_path.open("x", encoding="utf-8") as handle:
        handle.write(
            "CORA PRIVATE SIF STAGING REQUEST\n"
            f"RUN_ID={run_path.name}\n"
            f"STAGING_REQUEST_ID={request.staging_request_id}\n"
            f"STAGING_REQUEST_HASH={request.canonical_hash}\n"
            f"ACTION={ArtifactAction.STAGE_PRIVATE.value}\n"
            f"SOURCE_SIF={request.source_sif_path}\n"
            f"SOURCE_SIF_SHA256={request.source_sif_sha256}\n"
            f"TARGET={request.ssh_user}@{request.ssh_host}\n"
            f"DESTINATION={request.destination_path}\n"
            "HUMAN_ACTION_REQUIRED=EXPLICIT_STAGING_AUTHORIZATION\n"
        )


def write_staging_authorization(
    run_path: Path,
    request: StagingRequest,
    authorization: StagingAuthorizationRecord,
    result: StagingAuthorizationResult,
) -> None:
    if request.run_id != run_path.name or authorization.run_id != run_path.name:
        raise StagingValidationError("staging authorization/run binding mismatch")
    _exclusive_json(run_path / "13-staging-authorization.json", {
        "run_id": run_path.name,
        "staging_request_id": request.staging_request_id,
        "staging_request_hash": request.canonical_hash,
        "authorization": authorization.model_dump(mode="json"),
    })
    _exclusive_json(run_path / "13-staging-authorization-result.json", {
        "run_id": run_path.name,
        "result": result.model_dump(mode="json"),
    })


def write_staging_verification(run_path: Path, evidence: StagingVerificationEvidence) -> None:
    if evidence.run_id != run_path.name:
        raise StagingValidationError("staging verification/run binding mismatch")
    path = run_path / "artifact-staging" / evidence.attempt_id / "target-verification.json"
    _exclusive_json(path, evidence)


def config_for_staging_request(request: StagingRequest):
    """Bind the configured provider to the exact request endpoints."""

    from cora.providers.mn5_slurm.models import MN5ProviderConfig

    configured = MN5ProviderConfig.from_environment()
    if configured.host and configured.host != request.ssh_host:
        raise StagingValidationError("configured SSH host does not match staging request")
    if configured.user and configured.user != request.ssh_user:
        raise StagingValidationError("configured SSH user does not match staging request")
    if configured.transfer_host and configured.transfer_host != request.transfer_host:
        raise StagingValidationError("configured transfer host does not match staging request")
    if configured.transfer_user and configured.transfer_user != request.transfer_user:
        raise StagingValidationError("configured transfer user does not match staging request")
    return configured.model_copy(update={
        "host": request.ssh_host,
        "user": request.ssh_user,
        "transfer_host": request.transfer_host,
        "transfer_user": request.transfer_user,
    })
