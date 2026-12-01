"""Governed compute-node runtime validation for adapted workloads.

The module is deliberately workload-neutral at the governance and transport
boundary.  A validated workload adapter supplies the application contract;
this module binds it to a small, one-node Slurm smoke test, records the human
decision, and verifies the resulting evidence.  It never submits work unless
the caller explicitly invokes the authorized submit operation.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import shlex
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.enums import ApprovalDecision
from cora.core.models import require_sha256, require_utc
from cora.governance.output import (
    OutputPreparationAction,
    OutputPreparationAttemptEvidence,
    OutputPreparationAuthorization,
    OutputPreparationAuthorizationResult,
    OutputPreparationRequest,
    OutputPreparationStatus,
    OutputModePolicy,
    OutputPreflightEvidence,
    assert_request_hash,
    authorization_result,
    request_hash,
)
from .commands import (
    build_empty_directory_inventory_command,
    build_realpath_command,
    build_runtime_version_command,
    validate_read_only_command,
)
from .execution import ActionExecutionResult, MN5ExecutionActions, SchedulerObservation, parse_job_id
from .models import MN5ProviderConfig, ValidationStatus


class RuntimeValidationError(ValueError):
    """Runtime validation evidence is missing, stale, or out of scope."""


def _runtime_output_directory(run_path: Path, runtime_request_id: str, output_request_id: str) -> Path:
    return run_path / "runtime-validation" / _safe_id(runtime_request_id, "runtime request ID") / "output-preparation" / _safe_id(output_request_id, "output request ID")


def _runtime_reconciliation_directory(run_path: Path, runtime_request_id: str, reconciliation_id: str) -> Path:
    return (
        run_path
        / "runtime-validation"
        / _safe_id(runtime_request_id, "runtime request ID")
        / "reconciliations"
        / _safe_id(reconciliation_id, "runtime submission reconciliation ID")
    )


def runtime_reconciled_submission_path(
    run_path: Path,
    runtime_request_id: str,
    reconciliation_id: str,
) -> Path:
    return _runtime_reconciliation_directory(run_path, runtime_request_id, reconciliation_id) / "reconciled-submission.json"


def runtime_output_verification_path(
    run_path: Path,
    runtime_request_id: str,
    output_request_id: str,
    verification_id: str | None = None,
) -> Path:
    """Return the immutable path for one runtime-output verification.

    The original ``verification.json`` location remains the default for
    compatibility.  A corrected or repeated verification must supply an
    explicit identifier and is written below an append-only versioned
    directory; callers must never replace an existing record.
    """

    directory = _runtime_output_directory(run_path, runtime_request_id, output_request_id)
    if verification_id is None:
        return directory / "verification.json"
    return directory / "verifications" / _safe_id(verification_id, "runtime output verification ID") / "verification.json"


def _safe_id(value: str, label: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) is None:
        raise RuntimeValidationError(f"unsafe {label}")
    return value


def _safe_path(value: str, label: str) -> str:
    if (
        not value.startswith("/")
        or any(char in value for char in (";", "|", "&", "`", "\\", "\n", "\r", " "))
        or ".." in value.split("/")
    ):
        raise RuntimeValidationError(f"unsafe {label}")
    return value.rstrip("/") or "/"


def _digest(value: str, label: str) -> str:
    try:
        return require_sha256(value)
    except Exception as exc:
        raise RuntimeValidationError(f"invalid {label} SHA-256") from exc


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _json(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise RuntimeValidationError(f"missing or unsafe evidence: {path}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise RuntimeValidationError(f"invalid evidence JSON: {path}") from exc
    if not isinstance(value, dict):
        raise RuntimeValidationError(f"evidence is not an object: {path}")
    return value


def _canonical(value: BaseModel) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def _assert_canonical(value: BaseModel, label: str) -> None:
    observed = getattr(value, "canonical_hash", None)
    expected = _canonical(value)
    if observed != expected:
        raise RuntimeValidationError(f"{label} canonical hash mismatch")


def _revision(value: str) -> str:
    if re.fullmatch(r"[0-9]+", value) is None:
        raise RuntimeValidationError("runtime readiness revision must be numeric")
    return f"{int(value):03d}"


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise RuntimeValidationError("runtime evidence timestamps must be timezone-aware")
    return value.astimezone(timezone.utc)


def _under(path: str, root: str) -> bool:
    root = root.rstrip("/") or "/"
    return path == root or path.startswith(root + "/")


def _walltime(value: str) -> str:
    if re.fullmatch(r"(?:[0-9]{1,3}:)?[0-5][0-9]:[0-5][0-9]", value) is None:
        raise RuntimeValidationError("runtime validation walltime must be HH:MM:SS")
    return value


class RuntimeValidationContext(BaseModel):
    """Validated source/target context supplied by a workload adapter."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(min_length=1)
    workload_family: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    readiness_revision: str = Field(min_length=1)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    plan_id: str = Field(min_length=1)
    plan_hash: str = Field(min_length=64, max_length=64)
    assignment_manifest_hash: str | None = None
    scheduler_validation_id: str = Field(min_length=1)
    scheduler_validation_hash: str = Field(min_length=64, max_length=64)
    output_readiness_id: str = Field(min_length=1)
    output_readiness_hash: str = Field(min_length=64, max_length=64)
    source_snapshot_id: str = Field(min_length=1)
    target_passport_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    target_host: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    account: str = Field(min_length=1)
    partition: str = Field(min_length=1)
    qos: str = Field(min_length=1)
    container_runtime_binary: str = Field(min_length=1)
    container_runtime_module: str = Field(min_length=1)
    container_reference: str = Field(min_length=1)
    sif_sha256: str = Field(min_length=64, max_length=64)
    dataset_host_path: str = Field(min_length=1)
    dataset_sha256: str = Field(min_length=64, max_length=64)
    model_id: str = Field(min_length=1)
    model_revision: str = Field(min_length=40, max_length=40)
    model_cache_host_path: str = Field(min_length=1)
    model_cache_inventory_sha256: str = Field(min_length=64, max_length=64)
    full_output_directory: str = Field(min_length=1)
    full_log_directory: str = Field(min_length=1)
    application_contract: dict[str, Any]
    scientific_configuration: dict[str, Any]
    source_artifact_evidence: tuple[str, ...] = ()

    _sha = field_validator(
        "blueprint_hash", "readiness_hash", "plan_hash", "scheduler_validation_hash",
        "output_readiness_hash", "sif_sha256", "dataset_sha256", "model_cache_inventory_sha256",
    )
    @classmethod
    def _sha256(cls, value: str) -> str:
        return _digest(value, "context")


class RuntimeValidationRequest(BaseModel):
    """Immutable request for one small, independently authorized allocation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-request/v1"
    request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    workload_family: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    readiness_revision: str = Field(min_length=1)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    plan_id: str = Field(min_length=1)
    plan_hash: str = Field(min_length=64, max_length=64)
    assignment_manifest_hash: str | None = None
    scheduler_validation_id: str = Field(min_length=1)
    scheduler_validation_hash: str = Field(min_length=64, max_length=64)
    output_readiness_id: str = Field(min_length=1)
    output_readiness_hash: str = Field(min_length=64, max_length=64)
    source_snapshot_id: str = Field(min_length=1)
    target_passport_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    target_host: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    account: str = Field(min_length=1)
    partition: str = Field(min_length=1)
    qos: str = Field(min_length=1)
    walltime: str = Field(min_length=1)
    nodes: int = Field(default=1, ge=1)
    tasks: int = Field(default=1, ge=1)
    tasks_per_node: int = Field(default=1, ge=1)
    cpus_per_task: int = Field(default=4, ge=1)
    memory_policy: str = "MN5_GPP_IMPLICIT_CPU_DERIVED"
    memory_per_requested_cpu_gb: float = Field(default=2.0, gt=0)
    explicit_memory_directive: str | None = None
    container_runtime_binary: str = Field(min_length=1)
    container_runtime_module: str = Field(min_length=1)
    container_reference: str = Field(min_length=1)
    sif_sha256: str = Field(min_length=64, max_length=64)
    dataset_host_path: str = Field(min_length=1)
    dataset_sha256: str = Field(min_length=64, max_length=64)
    model_id: str = Field(min_length=1)
    model_revision: str = Field(min_length=40, max_length=40)
    model_cache_host_path: str = Field(min_length=1)
    model_cache_inventory_sha256: str = Field(min_length=64, max_length=64)
    runtime_output_directory: str = Field(min_length=1)
    runtime_log_directory: str = Field(min_length=1)
    runtime_output_files: tuple[str, ...] = (
        "runtime-node-evidence.json", "results.jsonl", "run_summary.json"
    )
    application_contract: dict[str, Any]
    scientific_configuration: dict[str, Any]
    source_artifact_evidence: tuple[str, ...] = ()
    requested_by: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    created_at: datetime
    runtime_script_sha256: str | None = None
    canonical_hash: str | None = None

    _sha = field_validator(
        "blueprint_hash", "readiness_hash", "plan_hash", "scheduler_validation_hash",
        "output_readiness_hash", "sif_sha256", "dataset_sha256", "model_cache_inventory_sha256",
        "runtime_script_sha256", "canonical_hash",
    )
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "request")

    _created = field_validator("created_at")(_utc)
    _wall = field_validator("walltime")(_walltime)

    @field_validator("runtime_output_directory", "runtime_log_directory", "dataset_host_path", "model_cache_host_path", "container_reference")
    @classmethod
    def _paths(cls, value: str, info) -> str:
        return _safe_path(value, info.field_name)

    def request_hash(self) -> str:
        return _canonical(self)


class RuntimeValidationAuthorization(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-authorization/v1"
    authorization_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    target_host: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    runtime_script_sha256: str = Field(min_length=64, max_length=64)
    runtime_output_directory: str = Field(min_length=1)
    runtime_log_directory: str = Field(min_length=1)
    action_scope: tuple[str, ...] = ()
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    authorized_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "runtime_script_sha256", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "authorization")

    _authorized = field_validator("authorized_at")(_utc)


class RuntimeValidationAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-authorization-result/v1"
    authorization_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    status: str
    action_scope: tuple[str, ...] = ()
    authorized_by: str | None = None
    reasons: tuple[str, ...] = ()
    evaluated_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "authorization result")

    _evaluated = field_validator("evaluated_at")(_utc)


class RuntimeValidationPreflightEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-preflight/v1"
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    authorization_id: str = Field(min_length=1)
    target_host: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    output_preparation_request_id: str = Field(min_length=1)
    output_preparation_verification_hash: str = Field(min_length=64, max_length=64)
    status: str
    observations: dict[str, Any] = Field(default_factory=dict)
    failures: tuple[str, ...] = ()
    checked_at: datetime
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    application_executed: bool = False
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "preflight")

    _checked = field_validator("checked_at")(_utc)


class RuntimeValidationSubmissionEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-submission/v1"
    attempt_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    authorization_id: str = Field(min_length=1)
    runtime_script_sha256: str = Field(min_length=64, max_length=64)
    target_host: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    status: str
    job_id: str | None = None
    return_code: int | None = None
    stdout: str = ""
    stderr: str = ""
    submission_attempts: int = 0
    remote_mutation_performed: bool = False
    failures: tuple[str, ...] = ()
    submitted_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "runtime_script_sha256", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "submission")

    _submitted = field_validator("submitted_at")(_utc)


class RuntimeValidationSubmissionReconciliation(BaseModel):
    """Append-only evidence associating an UNKNOWN submit with one job.

    This record never changes the original submission evidence and is only
    successful when independent read-only scheduler and runtime-artifact
    checks establish the binding.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-submission-reconciliation/v1"
    reconciliation_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    original_attempt_id: str = Field(min_length=1)
    original_submission_hash: str = Field(min_length=64, max_length=64)
    original_submission_status: str = Field(min_length=1)
    candidate_job_ids: tuple[str, ...] = ()
    recovered_job_id: str | None = None
    status: str
    provenance_checks: dict[str, bool] = Field(default_factory=dict)
    scheduler_observation: dict[str, Any] = Field(default_factory=dict)
    runtime_artifacts: tuple[dict[str, Any], ...] = ()
    limitations: tuple[str, ...] = ()
    created_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "original_submission_hash", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "submission reconciliation")

    _created = field_validator("created_at")(_utc)


class RuntimeValidationStatusEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-status/v1"
    status_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    job_id: str = Field(min_length=1)
    scheduler_state: str
    elapsed: str | None = None
    exit_code: str | None = None
    node_list: str | None = None
    requested_cpus: str | None = None
    allocated_cpus: str | None = None
    requested_memory: str | None = None
    findings: tuple[str, ...] = ()
    observed_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "status")

    _observed = field_validator("observed_at")(_utc)


class RuntimeValidationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-validation-evidence/v1"
    verification_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    authorization_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    compute_node_compatibility_status: str
    offline_model_loading_status: str
    overall_status: str
    node_identity: dict[str, Any] = Field(default_factory=dict)
    scientific_observation: dict[str, Any] = Field(default_factory=dict)
    artifacts: tuple[dict[str, Any], ...] = ()
    failures: tuple[str, ...] = ()
    verified_at: datetime
    remote_writes_performed: bool = True
    application_executed: bool = True
    slurm_submission_attempts: int = 1
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "runtime evidence")

    _verified = field_validator("verified_at")(_utc)


class RuntimeReadinessReconciliation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-runtime-readiness-reconciliation/v1"
    reconciliation_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    base_readiness_revision: str = Field(min_length=1)
    base_readiness_hash: str = Field(min_length=64, max_length=64)
    runtime_verification_id: str = Field(min_length=1)
    runtime_verification_hash: str = Field(min_length=64, max_length=64)
    cleared_findings: tuple[str, ...] = ()
    preserved_findings: tuple[str, ...] = ()
    execution_readiness: str
    created_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("base_readiness_hash", "runtime_verification_hash", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        return None if value is None else _digest(value, "reconciliation")

    _created = field_validator("created_at")(_utc)


def runtime_request_hash(request: RuntimeValidationRequest) -> str:
    return _canonical(request)


def assert_runtime_request_hash(request: RuntimeValidationRequest) -> None:
    if request.canonical_hash != runtime_request_hash(request):
        raise RuntimeValidationError("runtime validation request canonical hash mismatch")


def _authorization_result(
    request: RuntimeValidationRequest,
    authorization: RuntimeValidationAuthorization,
) -> RuntimeValidationAuthorizationResult:
    reasons: set[str] = set()
    try:
        assert_runtime_request_hash(request)
    except Exception:
        reasons.add("REQUEST_HASH_INVALID")
    bindings = (
        (authorization.request_id, request.request_id, "REQUEST_ID_MISMATCH"),
        (authorization.request_hash, request.canonical_hash, "REQUEST_HASH_MISMATCH"),
        (authorization.run_id, request.run_id, "RUN_ID_MISMATCH"),
        (authorization.target_id, request.target_id, "TARGET_ID_MISMATCH"),
        (authorization.target_host, request.target_host, "TARGET_HOST_MISMATCH"),
        (authorization.target_user, request.target_user, "TARGET_USER_MISMATCH"),
        (authorization.runtime_script_sha256, request.runtime_script_sha256, "RUNTIME_SCRIPT_HASH_MISMATCH"),
        (authorization.runtime_output_directory, request.runtime_output_directory, "RUNTIME_OUTPUT_PATH_MISMATCH"),
        (authorization.runtime_log_directory, request.runtime_log_directory, "RUNTIME_LOG_PATH_MISMATCH"),
    )
    reasons.update(reason for observed, expected, reason in bindings if observed != expected)
    expected_scope = ("RUN_COMPUTE_NODE_RUNTIME_VALIDATION",)
    if authorization.decision is ApprovalDecision.APPROVED and authorization.action_scope != expected_scope:
        reasons.add("RUNTIME_ACTION_SCOPE_NOT_EXACT")
    if authorization.decision is ApprovalDecision.REJECTED:
        status = "DENIED"
        reasons = {"AUTHORIZATION_REJECTED"}
    else:
        status = "AUTHORIZED" if not reasons else "BLOCKED"
    value = RuntimeValidationAuthorizationResult(
        authorization_id=authorization.authorization_id,
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        status=status,
        action_scope=authorization.action_scope if status == "AUTHORIZED" else (),
        authorized_by=authorization.authorized_by,
        reasons=tuple(sorted(reasons)),
        evaluated_at=datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": _canonical(value)})


def _safe_application_contract(contract: dict[str, Any]) -> dict[str, Any]:
    required = ("executable", "input_flag", "output_flag", "summary_flag", "model_flag", "revision_flag", "batch_flag", "max_tokens_flag", "seed_flag", "threads_flag", "cache_dir_flag")
    if any(key not in contract for key in required):
        raise RuntimeValidationError("application contract is incomplete for runtime validation")
    executable = contract["executable"]
    if not isinstance(executable, (list, tuple)) or not executable or any(not isinstance(item, str) or not item for item in executable):
        raise RuntimeValidationError("application executable contract is invalid")
    for key in required[1:]:
        if not isinstance(contract[key], str) or not re.fullmatch(r"--[A-Za-z0-9-]+", contract[key]):
            raise RuntimeValidationError(f"unsafe application contract flag: {key}")
    return contract


def create_runtime_validation_request(
    context: RuntimeValidationContext,
    *,
    request_id: str,
    runtime_output_directory: str,
    runtime_log_directory: str,
    walltime: str,
    requested_by: str,
    reason: str,
    created_at: datetime | None = None,
) -> RuntimeValidationRequest:
    output = _safe_path(runtime_output_directory, "runtime output directory")
    logs = _safe_path(runtime_log_directory, "runtime log directory")
    if output == logs or _under(output, context.full_output_directory) or _under(output, context.full_log_directory) or _under(logs, context.full_output_directory) or _under(logs, context.full_log_directory):
        raise RuntimeValidationError("runtime smoke paths must be separate from the full execution paths")
    if not output.startswith("/gpfs/") or not logs.startswith("/gpfs/"):
        raise RuntimeValidationError("runtime smoke paths must be explicit GPFS paths")
    if context.partition == "gpp" and context.target_id == "mn5":
        memory_policy = "MN5_GPP_IMPLICIT_CPU_DERIVED"
    else:
        memory_policy = "TARGET_POLICY_REQUIRED"
    if memory_policy == "TARGET_POLICY_REQUIRED":
        raise RuntimeValidationError("target-specific runtime memory policy is not independently established")
    value = RuntimeValidationRequest(
        request_id=_safe_id(request_id, "runtime request ID"),
        run_id=context.run_id,
        workload_family=context.workload_family,
        candidate_id=context.candidate_id,
        blueprint_id=context.blueprint_id,
        blueprint_hash=context.blueprint_hash,
        readiness_revision=context.readiness_revision,
        readiness_id=context.readiness_id,
        readiness_hash=context.readiness_hash,
        plan_id=context.plan_id,
        plan_hash=context.plan_hash,
        assignment_manifest_hash=context.assignment_manifest_hash,
        scheduler_validation_id=context.scheduler_validation_id,
        scheduler_validation_hash=context.scheduler_validation_hash,
        output_readiness_id=context.output_readiness_id,
        output_readiness_hash=context.output_readiness_hash,
        source_snapshot_id=context.source_snapshot_id,
        target_passport_id=context.target_passport_id,
        target_id=context.target_id,
        target_host=context.target_host,
        target_user=context.target_user,
        account=context.account,
        partition=context.partition,
        qos=context.qos,
        walltime=walltime,
        nodes=1,
        tasks=1,
        tasks_per_node=1,
        cpus_per_task=4,
        memory_policy=memory_policy,
        memory_per_requested_cpu_gb=2.0,
        explicit_memory_directive=None,
        container_runtime_binary=context.container_runtime_binary,
        container_runtime_module=context.container_runtime_module,
        container_reference=context.container_reference,
        sif_sha256=context.sif_sha256,
        dataset_host_path=context.dataset_host_path,
        dataset_sha256=context.dataset_sha256,
        model_id=context.model_id,
        model_revision=context.model_revision,
        model_cache_host_path=context.model_cache_host_path,
        model_cache_inventory_sha256=context.model_cache_inventory_sha256,
        runtime_output_directory=output,
        runtime_log_directory=logs,
        application_contract=_safe_application_contract(context.application_contract),
        scientific_configuration=context.scientific_configuration,
        source_artifact_evidence=context.source_artifact_evidence,
        requested_by=requested_by,
        reason=reason,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return value


def finalize_runtime_validation_request(
    request: RuntimeValidationRequest,
    script: str,
) -> RuntimeValidationRequest:
    script_hash = hashlib.sha256(script.encode("utf-8")).hexdigest()
    value = request.model_copy(update={"runtime_script_sha256": script_hash, "canonical_hash": None})
    return value.model_copy(update={"canonical_hash": runtime_request_hash(value)})


def render_runtime_validation_script(request: RuntimeValidationRequest) -> str:
    if request.nodes != 1 or request.tasks != 1 or request.tasks_per_node != 1 or request.cpus_per_task != 4:
        raise RuntimeValidationError("runtime validation must use one task with four CPUs")
    if request.memory_policy == "MN5_GPP_IMPLICIT_CPU_DERIVED" and request.explicit_memory_directive is not None:
        raise RuntimeValidationError("MN5 GPP runtime validation must not render a memory directive")
    if request.runtime_script_sha256 is not None:
        # The script is rendered before its digest is bound; callers validate the
        # resulting bytes after finalization.
        pass
    contract = _safe_application_contract(request.application_contract)
    executable = " ".join(shlex.quote(str(value)) for value in contract["executable"])
    args = (
        f"{shlex.quote(contract['input_flag'])} /outputs/.cora-runtime-input.jsonl "
        f"{shlex.quote(contract['output_flag'])} /outputs/results.jsonl "
        f"{shlex.quote(contract['summary_flag'])} /outputs/run_summary.json "
        f"{shlex.quote(contract['model_flag'])} {shlex.quote(request.model_id)} "
        f"{shlex.quote(contract['revision_flag'])} {shlex.quote(request.model_revision)} "
        f"{shlex.quote(contract['batch_flag'])} {int(request.scientific_configuration.get('batch_size', 1))} "
        f"{shlex.quote(contract['max_tokens_flag'])} {int(request.scientific_configuration.get('max_new_tokens', 32))} "
        f"{shlex.quote(contract['seed_flag'])} {int(request.scientific_configuration.get('seed', 20261026))} "
        f"{shlex.quote(contract['threads_flag'])} {int(request.scientific_configuration.get('threads', 4))} "
        f"{shlex.quote(contract['cache_dir_flag'])} /workspace/model-cache"
    )
    runtime = shlex.quote(request.container_runtime_binary)
    sif = shlex.quote(request.container_reference)
    dataset = shlex.quote(request.dataset_host_path)
    cache = shlex.quote(request.model_cache_host_path)
    output = shlex.quote(request.runtime_output_directory)
    log = shlex.quote(request.runtime_log_directory)
    offline_env = "HF_HUB_OFFLINE=1,TRANSFORMERS_OFFLINE=1,HF_DATASETS_OFFLINE=1,HF_HOME=/workspace/model-cache,TRANSFORMERS_CACHE=/workspace/model-cache,HF_HUB_DISABLE_TELEMETRY=1"
    lines = [
        "#!/usr/bin/env bash",
        "# CORA governed compute-node runtime validation; one record only.",
        f"# CORA_RUNTIME_REQUEST_ID={request.request_id}",
        f"# CORA_RUN_ID={request.run_id}",
        f"# CORA_READINESS_HASH={request.readiness_hash}",
        f"# CORA_PLAN_HASH={request.plan_hash}",
        f"# CORA_SCHEDULER_VALIDATION_HASH={request.scheduler_validation_hash}",
        f"# CORA_SIF_SHA256={request.sif_sha256}",
        f"#SBATCH --job-name=cora-runtime-validation",
        f"#SBATCH --account={shlex.quote(request.account)}",
        f"#SBATCH --partition={shlex.quote(request.partition)}",
        f"#SBATCH --qos={shlex.quote(request.qos)}",
        f"#SBATCH --time={shlex.quote(request.walltime)}",
        "#SBATCH --nodes=1",
        "#SBATCH --ntasks=1",
        "#SBATCH --ntasks-per-node=1",
        "#SBATCH --cpus-per-task=4",
        f"#SBATCH --output={log}/slurm-%j.out",
        f"#SBATCH --error={log}/slurm-%j.err",
        "set -euo pipefail",
        "umask 077",
        f"CORA_RUNTIME_OUTPUT={output}",
        f"CORA_DATASET={dataset}",
        f"CORA_MODEL_CACHE={cache}",
        f"CORA_SIF={sif}",
        "test -d \"$CORA_RUNTIME_OUTPUT\"",
        "test ! -L \"$CORA_RUNTIME_OUTPUT\"",
        "test -w \"$CORA_RUNTIME_OUTPUT\"",
        "test -r \"$CORA_SIF\"",
        "test -f \"$CORA_DATASET\"",
        "test -d \"$CORA_MODEL_CACHE\"",
        f"module load {shlex.quote(request.container_runtime_module)}",
        f"{runtime} --version | grep -F '4.1.5'",
        f"{runtime} inspect \"$CORA_SIF\" >/dev/null",
        f"{runtime} exec --containall --env {shlex.quote(offline_env)} --bind \"$CORA_MODEL_CACHE:/workspace/model-cache:ro\" {sif} python3 -c 'import torch,transformers,app; print(\"CORA_DEPENDENCIES=PASS\")'",
        "if [[ -e \"$CORA_RUNTIME_OUTPUT/.cora-runtime-input.jsonl\" || -L \"$CORA_RUNTIME_OUTPUT/.cora-runtime-input.jsonl\" || -e \"$CORA_RUNTIME_OUTPUT/results.jsonl\" || -L \"$CORA_RUNTIME_OUTPUT/results.jsonl\" || -e \"$CORA_RUNTIME_OUTPUT/run_summary.json\" || -L \"$CORA_RUNTIME_OUTPUT/run_summary.json\" || -e \"$CORA_RUNTIME_OUTPUT/runtime-node-evidence.json\" || -L \"$CORA_RUNTIME_OUTPUT/runtime-node-evidence.json\" ]]; then",
        "  echo 'CORA_RUNTIME_OUTPUT_EXISTS=YES' >&2; exit 73",
        "fi",
        "set -C",
        "head -n 1 \"$CORA_DATASET\" > \"$CORA_RUNTIME_OUTPUT/.cora-runtime-input.jsonl\"",
        "set +C",
        f"export CORA_RUNTIME_BINARY={runtime}",
        "python3 - \"$CORA_RUNTIME_OUTPUT/runtime-node-evidence.json\" <<'PY'",
        "import json, os, socket, sys",
        "path = sys.argv[1]",
        "payload = {",
        "  'hostname': socket.gethostname(),",
        "  'slurm_job_id': os.environ.get('SLURM_JOB_ID'),",
        "  'slurm_nodelist': os.environ.get('SLURM_NODELIST'),",
        "  'slurm_cpus_per_task': os.environ.get('SLURM_CPUS_PER_TASK'),",
        "  'slurm_mem_per_cpu': os.environ.get('SLURM_MEM_PER_CPU'),",
        "  'slurm_mem_per_node': os.environ.get('SLURM_MEM_PER_NODE'),",
        "  'runtime_binary': os.environ.get('CORA_RUNTIME_BINARY', ''),",
        "  'offline_environment': {'HF_HUB_OFFLINE': '1', 'TRANSFORMERS_OFFLINE': '1', 'HF_DATASETS_OFFLINE': '1'},",
        "  'network_policy': 'OFFLINE_ENVIRONMENT',",
        "}",
        "with open(path, 'x', encoding='utf-8') as handle: json.dump(payload, handle, sort_keys=True); handle.write('\\n')",
        "PY",
        f"srun --ntasks=1 --cpus-per-task=4 {runtime} exec --containall --env {shlex.quote(offline_env)} --bind \"$CORA_DATASET:/input/source.jsonl:ro\" --bind \"$CORA_MODEL_CACHE:/workspace/model-cache:ro\" --bind \"$CORA_RUNTIME_OUTPUT:/outputs:rw\" {sif} {executable} {args}",
        "test -s \"$CORA_RUNTIME_OUTPUT/results.jsonl\"",
        "test -s \"$CORA_RUNTIME_OUTPUT/run_summary.json\"",
        "python3 - \"$CORA_RUNTIME_OUTPUT/run_summary.json\" <<'PY'",
        "import json, sys",
        "summary = json.load(open(sys.argv[1], encoding='utf-8'))",
        "if summary.get('input_count') != 1 or summary.get('output_count') != 1: raise SystemExit('runtime smoke must process exactly one record')",
        "PY",
        "echo 'CORA_RUNTIME_VALIDATION=COMPLETED'",
    ]
    return "\n".join(lines) + "\n"


def write_runtime_request(run_path: Path, request: RuntimeValidationRequest, script: str) -> tuple[Path, Path]:
    if request.run_id != run_path.name:
        raise RuntimeValidationError("runtime request run binding does not match evidence directory")
    assert_runtime_request_hash(request)
    directory = run_path / "runtime-validation" / request.request_id
    if directory.exists() or directory.is_symlink():
        raise RuntimeValidationError("runtime validation request already exists")
    directory.mkdir(mode=0o700, parents=True)
    request_path = directory / "request.json"
    script_path = directory / "runtime-validation.sh"
    with request_path.open("x", encoding="utf-8") as handle:
        json.dump(request.model_dump(mode="json"), handle, indent=2, sort_keys=True); handle.write("\n")
    request_path.chmod(0o600)
    with script_path.open("x", encoding="utf-8") as handle:
        handle.write(script)
    script_path.chmod(0o700)
    return request_path, script_path


def load_runtime_request(run_path: Path, request_id: str) -> RuntimeValidationRequest:
    request = RuntimeValidationRequest.model_validate(_json(run_path / "runtime-validation" / _safe_id(request_id, "runtime request ID") / "request.json"))
    if request.run_id != run_path.name:
        raise RuntimeValidationError("runtime request run binding does not match evidence directory")
    assert_runtime_request_hash(request)
    return request


def _runtime_output_scope(request: RuntimeValidationRequest, approved_project_root: str) -> tuple[str, str, str]:
    root = _safe_path(approved_project_root, "approved runtime output root")
    output = request.runtime_output_directory
    logs = request.runtime_log_directory
    output_parent = str(Path(output).parent)
    log_parent = str(Path(logs).parent)
    if output_parent != log_parent:
        raise RuntimeValidationError("runtime output and log directories must share one parent for governed creation")
    if output == logs or _under(output, logs) or _under(logs, output):
        raise RuntimeValidationError("runtime output and log directories must be distinct siblings")
    if root == output_parent or not _under(output_parent, root):
        raise RuntimeValidationError("runtime output parent is outside the approved root")
    if not _under(output, root) or not _under(logs, root):
        raise RuntimeValidationError("runtime output paths are outside the approved root")
    return output_parent, output, logs


def create_runtime_output_preparation_request(
    runtime_request: RuntimeValidationRequest,
    *,
    request_id: str,
    approved_project_root: str,
    requested_by: str,
    reason: str,
    created_at: datetime | None = None,
) -> OutputPreparationRequest:
    """Bind generic output governance to one immutable runtime request.

    The immediate runtime parent is deliberately included in the exact target
    set.  If it is absent, the generic provider may create it only as part of
    this separately approved request; it is never created implicitly.
    """

    assert_runtime_request_hash(runtime_request)
    parent, output, logs = _runtime_output_scope(runtime_request, approved_project_root)
    value = OutputPreparationRequest(
        schema_version="cora.output-preparation-request/v2",
        request_id=_safe_id(request_id, "runtime output request ID"),
        run_id=runtime_request.run_id,
        candidate_id=runtime_request.candidate_id,
        blueprint_id=runtime_request.blueprint_id,
        blueprint_hash=runtime_request.blueprint_hash,
        specification_id=runtime_request.request_id,
        specification_hash=runtime_request.canonical_hash or "0" * 64,
        script_sha256=runtime_request.runtime_script_sha256 or "0" * 64,
        approved_project_root=approved_project_root,
        output_directory=output,
        stdout_path=f"{logs}/slurm-%j.out",
        stderr_path=f"{logs}/slurm-%j.err",
        target_directories=(parent, output, logs),
        target_platform=runtime_request.target_id,
        target_host=runtime_request.target_host,
        target_user=runtime_request.target_user,
        workload_family=runtime_request.workload_family,
        readiness_revision=runtime_request.readiness_revision,
        readiness_hash=runtime_request.readiness_hash,
        dynamic_plan_hash=runtime_request.plan_hash,
        assignment_manifest_hash=runtime_request.assignment_manifest_hash,
        scheduler_validation_id=runtime_request.scheduler_validation_id,
        scheduler_validation_hash=runtime_request.scheduler_validation_hash,
        execution_attempt_id=runtime_request.request_id,
        target_passport_id=runtime_request.target_passport_id,
        action=OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE,
        mode_policy=OutputModePolicy.CLEAR_INHERITED_SPECIAL_BITS,
        requested_by=requested_by,
        reason=reason,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": request_hash(value)})


def validate_runtime_output_preparation_request(
    runtime_request: RuntimeValidationRequest,
    output_request: OutputPreparationRequest,
) -> None:
    assert_runtime_request_hash(runtime_request)
    assert_request_hash(output_request)
    parent, output, logs = _runtime_output_scope(runtime_request, output_request.approved_project_root)
    expected = {
        "run_id": runtime_request.run_id,
        "candidate_id": runtime_request.candidate_id,
        "blueprint_id": runtime_request.blueprint_id,
        "blueprint_hash": runtime_request.blueprint_hash,
        "specification_id": runtime_request.request_id,
        "specification_hash": runtime_request.canonical_hash,
        "script_sha256": runtime_request.runtime_script_sha256,
        "output_directory": output,
        "stdout_path": f"{logs}/slurm-%j.out",
        "stderr_path": f"{logs}/slurm-%j.err",
        "target_directories": (parent, output, logs),
        "target_platform": runtime_request.target_id,
        "target_host": runtime_request.target_host,
        "target_user": runtime_request.target_user,
        "workload_family": runtime_request.workload_family,
        "readiness_revision": runtime_request.readiness_revision,
        "readiness_hash": runtime_request.readiness_hash,
        "dynamic_plan_hash": runtime_request.plan_hash,
        "assignment_manifest_hash": runtime_request.assignment_manifest_hash,
        "scheduler_validation_id": runtime_request.scheduler_validation_id,
        "scheduler_validation_hash": runtime_request.scheduler_validation_hash,
        "execution_attempt_id": runtime_request.request_id,
        "target_passport_id": runtime_request.target_passport_id,
        "action": OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE,
        "mode_policy": OutputModePolicy.CLEAR_INHERITED_SPECIAL_BITS,
    }
    for field, expected_value in expected.items():
        if getattr(output_request, field) != expected_value:
            raise RuntimeValidationError(f"runtime output preparation binding mismatch: {field}")


def write_runtime_output_preparation_request(
    run_path: Path,
    runtime_request: RuntimeValidationRequest,
    output_request: OutputPreparationRequest,
) -> Path:
    validate_runtime_output_preparation_request(runtime_request, output_request)
    directory = _runtime_output_directory(run_path, runtime_request.request_id, output_request.request_id)
    for parent in (
        run_path / "runtime-validation",
        run_path / "runtime-validation" / runtime_request.request_id,
        run_path / "runtime-validation" / runtime_request.request_id / "output-preparation",
    ):
        if parent.is_symlink() or (parent.exists() and not parent.is_dir()):
            raise RuntimeValidationError("runtime output evidence path is not a safe directory")
    if directory.exists() or directory.is_symlink():
        raise RuntimeValidationError("runtime output preparation request already exists")
    directory.mkdir(mode=0o700, parents=True)
    path = directory / "request.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(output_request.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def load_runtime_output_preparation_request(
    run_path: Path,
    runtime_request: RuntimeValidationRequest,
    request_id: str,
) -> OutputPreparationRequest:
    path = _runtime_output_directory(run_path, runtime_request.request_id, request_id) / "request.json"
    output_request = OutputPreparationRequest.model_validate(_json(path))
    if output_request.request_id != request_id:
        raise RuntimeValidationError("runtime output request ID does not match its evidence directory")
    validate_runtime_output_preparation_request(runtime_request, output_request)
    return output_request


def write_runtime_output_authorization(
    run_path: Path,
    runtime_request: RuntimeValidationRequest,
    output_request: OutputPreparationRequest,
    *,
    decision: ApprovalDecision,
    authorized_by: str,
    reason: str,
    authorized_at: datetime | None = None,
) -> tuple[Path, Path, OutputPreparationAuthorizationResult]:
    validate_runtime_output_preparation_request(runtime_request, output_request)
    directory = _runtime_output_directory(run_path, runtime_request.request_id, output_request.request_id)
    auth_path = directory / "authorization.json"
    result_path = directory / "authorization-result.json"
    if auth_path.exists() or result_path.exists():
        raise RuntimeValidationError("runtime output authorization already exists")
    authorization = OutputPreparationAuthorization(
        request_id=output_request.request_id,
        request_hash=output_request.canonical_hash or "0" * 64,
        run_id=runtime_request.run_id,
        specification_id=runtime_request.request_id,
        specification_hash=runtime_request.canonical_hash or "0" * 64,
        output_directory=output_request.output_directory,
        action=output_request.action,
        mode_policy=output_request.mode_policy,
        decision=decision,
        authorized_by=authorized_by,
        authorized_at=authorized_at or datetime.now(timezone.utc),
        reason=reason,
    )
    result = authorization_result(output_request, authorization)
    for path, value in ((auth_path, authorization), (result_path, result)):
        with path.open("x", encoding="utf-8") as handle:
            json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
            handle.write("\n")
        path.chmod(0o600)
    return auth_path, result_path, result


def load_runtime_output_authorization(
    run_path: Path,
    runtime_request: RuntimeValidationRequest,
    output_request: OutputPreparationRequest,
) -> OutputPreparationAuthorizationResult:
    validate_runtime_output_preparation_request(runtime_request, output_request)
    directory = _runtime_output_directory(run_path, runtime_request.request_id, output_request.request_id)
    authorization = OutputPreparationAuthorization.model_validate(_json(directory / "authorization.json"))
    stored = OutputPreparationAuthorizationResult.model_validate(_json(directory / "authorization-result.json"))
    expected = authorization_result(output_request, authorization)
    if stored.model_dump(mode="json") != expected.model_dump(mode="json"):
        raise RuntimeValidationError("stored runtime output authorization does not match its request")
    if expected.status is not OutputPreparationStatus.AUTHORIZED:
        raise RuntimeValidationError("runtime output preparation is not authorized")
    return expected


def runtime_output_preflight(
    run_path: Path,
    runtime_request: RuntimeValidationRequest,
    output_request_id: str,
    *,
    config: MN5ProviderConfig,
    checked_at: datetime | None = None,
) -> OutputPreflightEvidence:
    from .final_readiness import output_preflight

    output_request = load_runtime_output_preparation_request(run_path, runtime_request, output_request_id)
    authorization = load_runtime_output_authorization(run_path, runtime_request, output_request)
    return output_preflight(
        output_request,
        authorization_result_value=authorization,
        config=config,
        live=True,
        checked_at=checked_at,
    )


def runtime_output_prepare(
    run_path: Path,
    runtime_request: RuntimeValidationRequest,
    output_request_id: str,
    *,
    attempt_id: str,
    config: MN5ProviderConfig,
    started_at: datetime | None = None,
) -> OutputPreparationAttemptEvidence:
    from .final_readiness import execute_output_preparation

    output_request = load_runtime_output_preparation_request(run_path, runtime_request, output_request_id)
    authorization = load_runtime_output_authorization(run_path, runtime_request, output_request)
    return execute_output_preparation(
        output_request,
        authorization,
        config=config.model_copy(update={"host": runtime_request.target_host, "user": runtime_request.target_user}),
        attempt_id=_safe_id(attempt_id, "runtime output preparation attempt ID"),
        started_at=started_at,
    )


def runtime_output_verify(
    run_path: Path,
    runtime_request: RuntimeValidationRequest,
    output_request_id: str,
    *,
    attempt_id: str,
    config: MN5ProviderConfig,
    checked_at: datetime | None = None,
) -> OutputPreflightEvidence:
    """Independently verify the exact prepared runtime directories read-only."""

    from .final_readiness import assert_canonical_hash, output_preflight

    output_request = load_runtime_output_preparation_request(run_path, runtime_request, output_request_id)
    authorization = load_runtime_output_authorization(run_path, runtime_request, output_request)
    attempt_path = _runtime_output_directory(run_path, runtime_request.request_id, output_request.request_id) / "attempts" / _safe_id(attempt_id, "runtime output preparation attempt ID") / "preparation-evidence.json"
    attempt = OutputPreparationAttemptEvidence.model_validate(_json(attempt_path))
    assert_canonical_hash(attempt)
    if (
        attempt.run_id != runtime_request.run_id
        or attempt.request_id != output_request.request_id
        or attempt.request_hash != output_request.canonical_hash
        or attempt.status.value != "SUCCEEDED"
        or attempt.remote_writes_performed is not True
        or attempt.target_directories != output_request.target_directories
    ):
        raise RuntimeValidationError("runtime output preparation attempt is not a valid successful binding")
    return output_preflight(
        output_request,
        authorization_result_value=authorization,
        config=config.model_copy(update={"host": runtime_request.target_host, "user": runtime_request.target_user}),
        live=True,
        expect_existing=True,
        checked_at=checked_at,
    )


def write_runtime_authorization(
    run_path: Path,
    request: RuntimeValidationRequest,
    *,
    authorization_id: str,
    decision: ApprovalDecision,
    authorized_by: str,
    reason: str,
    authorized_at: datetime | None = None,
) -> tuple[Path, Path, RuntimeValidationAuthorizationResult]:
    if request.run_id != run_path.name:
        raise RuntimeValidationError("runtime authorization run binding does not match evidence directory")
    assert_runtime_request_hash(request)
    if not request.runtime_script_sha256:
        raise RuntimeValidationError("runtime request is not bound to script bytes")
    directory = run_path / "runtime-validation" / request.request_id
    auth_path = directory / "authorization.json"
    result_path = directory / "authorization-result.json"
    if auth_path.exists() or result_path.exists():
        raise RuntimeValidationError("runtime validation authorization already exists")
    authorization = RuntimeValidationAuthorization(
        authorization_id=_safe_id(authorization_id, "runtime authorization ID"),
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        target_id=request.target_id,
        target_host=request.target_host,
        target_user=request.target_user,
        runtime_script_sha256=request.runtime_script_sha256,
        runtime_output_directory=request.runtime_output_directory,
        runtime_log_directory=request.runtime_log_directory,
        action_scope=("RUN_COMPUTE_NODE_RUNTIME_VALIDATION",) if decision is ApprovalDecision.APPROVED else (),
        decision=decision,
        authorized_by=authorized_by,
        reason=reason,
        authorized_at=authorized_at or datetime.now(timezone.utc),
    )
    authorization = authorization.model_copy(update={"canonical_hash": _canonical(authorization)})
    result = _authorization_result(request, authorization)
    for path, value in ((auth_path, authorization), (result_path, result)):
        with path.open("x", encoding="utf-8") as handle:
            json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True); handle.write("\n")
        path.chmod(0o600)
    return auth_path, result_path, result


def load_runtime_authorization(run_path: Path, request: RuntimeValidationRequest) -> RuntimeValidationAuthorizationResult:
    if request.run_id != run_path.name:
        raise RuntimeValidationError("runtime authorization run binding does not match evidence directory")
    directory = run_path / "runtime-validation" / request.request_id
    authorization = RuntimeValidationAuthorization.model_validate(_json(directory / "authorization.json"))
    stored = RuntimeValidationAuthorizationResult.model_validate(_json(directory / "authorization-result.json"))
    _assert_canonical(authorization, "runtime authorization")
    _assert_canonical(stored, "runtime authorization result")
    expected = _authorization_result(request, authorization)
    if (
        stored.authorization_id != expected.authorization_id
        or stored.request_id != expected.request_id
        or stored.request_hash != expected.request_hash
        or stored.status != expected.status
        or stored.action_scope != expected.action_scope
        or stored.authorized_by != expected.authorized_by
        or stored.reasons != expected.reasons
    ):
        raise RuntimeValidationError("stored runtime authorization result does not match authorization")
    if expected.status != "AUTHORIZED":
        raise RuntimeValidationError("runtime validation is not authorized")
    return expected


def _remote_target_config(request: RuntimeValidationRequest, config: MN5ProviderConfig) -> MN5ProviderConfig:
    return config.model_copy(update={"host": request.target_host, "user": request.target_user})


def runtime_preflight(
    run_path: Path,
    request: RuntimeValidationRequest,
    *,
    output_request_id: str,
    output_verification_id: str | None = None,
    config: MN5ProviderConfig,
    checked_at: datetime | None = None,
) -> RuntimeValidationPreflightEvidence:
    assert_runtime_request_hash(request)
    auth = load_runtime_authorization(run_path, request)
    output_request = load_runtime_output_preparation_request(run_path, request, output_request_id)
    output_verification_path = runtime_output_verification_path(
        run_path,
        request.request_id,
        output_request.request_id,
        output_verification_id,
    )
    output_verification = OutputPreflightEvidence.model_validate(_json(output_verification_path))
    from .final_readiness import assert_canonical_hash

    assert_canonical_hash(output_verification)
    if (
        output_verification.status is not OutputPreparationStatus.READY
        or output_verification.request_id != output_request.request_id
        or output_verification.request_hash != output_request.canonical_hash
        or output_verification.authorization_status != OutputPreparationStatus.AUTHORIZED
        or output_verification.target_directories != output_request.target_directories
    ):
        raise RuntimeValidationError("runtime output preparation verification is not valid for this request")
    actions = MN5ExecutionActions(_remote_target_config(request, config))
    failures: list[str] = []
    observations: dict[str, Any] = {"commands": []}
    try:
        host_action, user_action = actions.observe_control_identity()
        observations["control_hostname"] = host_action.stdout.strip()
        observations["authenticated_user"] = user_action.stdout.strip()
        if host_action.status is not ValidationStatus.PASS or observations["control_hostname"] != request.target_host:
            failures.append("TARGET_HOSTNAME_MISMATCH")
        if user_action.status is not ValidationStatus.PASS or observations["authenticated_user"] != request.target_user:
            failures.append("TARGET_USERNAME_MISMATCH")
        runtime = actions.control_read.run(build_runtime_version_command(request.container_runtime_binary))
        observations["runtime_version"] = runtime.stdout.strip()
        if runtime.return_code != 0 or "4.1.5" not in runtime.stdout:
            failures.append("SINGULARITY_VERSION_UNVERIFIED")
        for label, path in (
            ("sif", request.container_reference),
            ("dataset", request.dataset_host_path),
            ("model_cache", request.model_cache_host_path),
            ("runtime_output", request.runtime_output_directory),
            ("runtime_log", request.runtime_log_directory),
        ):
            flag = "-d" if label in {"model_cache", "runtime_output", "runtime_log"} else "-f"
            result = actions.control_read.run(validate_read_only_command(("test", flag, path)))
            observations[f"{label}_accessible"] = result.return_code == 0
            if result.return_code != 0:
                failures.append(f"{label.upper()}_INACCESSIBLE")
            symlink = actions.control_read.run(validate_read_only_command(("test", "-L", path)))
            if symlink.return_code == 0:
                failures.append(f"{label.upper()}_IS_SYMLINK")
            realpath = actions.control_read.run(build_realpath_command(path))
            observations[f"{label}_realpath"] = realpath.stdout.strip()
            if realpath.return_code != 0 or realpath.stdout.strip() != path:
                failures.append(f"{label.upper()}_REALPATH_UNVERIFIED")
        for label, path in (("runtime_output", request.runtime_output_directory), ("runtime_log", request.runtime_log_directory)):
            writable = actions.control_read.run(validate_read_only_command(("test", "-w", path)))
            if writable.return_code != 0:
                failures.append(f"{label.upper()}_NOT_WRITABLE")
            inventory = actions.control_read.run(build_empty_directory_inventory_command(path))
            if inventory.return_code != 0:
                failures.append(f"{label.upper()}_INVENTORY_UNAVAILABLE")
            elif inventory.stdout.strip():
                failures.append(f"{label.upper()}_NOT_EMPTY")
        sif_hash, _ = actions.remote_sha256(request.container_reference)
        dataset_hash, _ = actions.remote_sha256(request.dataset_host_path)
        observations["sif_sha256"] = sif_hash
        observations["dataset_sha256"] = dataset_hash
        if sif_hash != request.sif_sha256:
            failures.append("SIF_SHA256_MISMATCH")
        if dataset_hash != request.dataset_sha256:
            failures.append("DATASET_SHA256_MISMATCH")
    except Exception as exc:
        failures.append(f"PREFLIGHT_ERROR:{type(exc).__name__}")
        observations["error"] = str(exc)
    value = RuntimeValidationPreflightEvidence(
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        authorization_id=auth.authorization_id,
        target_host=request.target_host,
        target_user=request.target_user,
        output_preparation_request_id=output_request.request_id,
        output_preparation_verification_hash=output_verification.canonical_hash or "0" * 64,
        status="PASS" if not failures else "BLOCKED",
        observations=observations,
        failures=tuple(sorted(set(failures))),
        checked_at=checked_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": _canonical(value)})


def _runtime_script_directives(script: str) -> dict[str, str]:
    directives: dict[str, str] = {}
    for line in script.splitlines():
        match = re.fullmatch(r"#SBATCH\s+--([A-Za-z0-9_-]+)=(\S+)", line.strip())
        if match:
            directives[match.group(1).replace("_", "-")] = match.group(2).strip("'\"")
    return directives


def _sacct_job_record(stdout: str, job_id: str) -> dict[str, str] | None:
    for line in stdout.splitlines():
        fields = line.strip().split("|")
        if fields[0] != job_id:
            continue
        if len(fields) >= 19:
            names = (
                "job_id", "job_name", "user", "account", "partition", "qos",
                "state", "exit_code", "submit", "start", "end", "requested_cpus",
                "allocated_cpus", "nodes", "tasks", "requested_memory", "node_list",
                "requested_tres", "allocated_tres",
            )
            return dict(zip(names, fields[: len(names)]))
        if len(fields) >= 17:
            names = (
                "job_id", "job_name", "user", "account", "partition", "qos",
                "state", "exit_code", "submit", "start", "end", "requested_cpus",
                "allocated_cpus", "nodes", "tasks", "requested_memory", "node_list",
            )
            return dict(zip(names, fields[: len(names)]))
        if len(fields) >= 15:
            names = (
                "job_id", "job_name", "state", "exit_code", "elapsed", "allocated_cpus",
                "requested_cpus", "requested_memory", "max_rss", "nodes", "tasks",
                "node_list", "submit", "start", "end",
            )
            return dict(zip(names, fields[: len(names)]))
    return None


def _sacct_application_step_record(stdout: str, job_id: str) -> dict[str, str] | None:
    """Return one application step, excluding Slurm batch/extern records."""

    records: list[dict[str, str]] = []
    names = ("job_id", "job_name", "state", "exit_code", "tasks", "nodes", "allocated_cpus", "node_list")
    for line in stdout.splitlines():
        fields = line.strip().split("|")
        # Older providers returned only task count and node list. Keep parsing
        # that historical shape, but prefer the extended query when present.
        if len(fields) == 6:
            fields = fields[:5] + ["", "", fields[5]]
        if len(fields) < len(names):
            continue
        candidate = dict(zip(names, fields[: len(names)]))
        if candidate["job_id"] in {job_id, f"{job_id}.batch", f"{job_id}.extern"}:
            continue
        if not candidate["job_id"].startswith(f"{job_id}."):
            continue
        if candidate["job_id"].endswith((".batch", ".extern")):
            continue
        records.append(candidate)
    if not records:
        return None
    exact = next((record for record in records if record["job_id"] == f"{job_id}.0"), None)
    return exact or next((record for record in records if record["job_name"] not in {"batch", "extern"}), None)


def _normalize_slurm_timestamp(value: str, target_timezone: str | None) -> datetime:
    """Normalize Slurm's target-local timestamp to UTC without fixed offsets."""

    text = value.strip()
    if not text:
        raise RuntimeValidationError("Slurm timestamp is empty")
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        if not target_timezone:
            raise RuntimeValidationError("target timezone is required for a naive Slurm timestamp")
        try:
            parsed = parsed.replace(tzinfo=ZoneInfo(target_timezone))
        except Exception as exc:
            raise RuntimeValidationError(f"invalid target timezone: {target_timezone}") from exc
    return _utc(parsed)


def _scontrol_job_fields(stdout: str) -> dict[str, str]:
    return {
        key: value
        for key, value in re.findall(r"([A-Za-z][A-Za-z0-9_]*)=([^\s]+)", stdout)
    }


def _safe_runtime_job_id(job_id: str) -> str:
    if re.fullmatch(r"[0-9]+(?:_[0-9]+)?", job_id) is None:
        raise RuntimeValidationError("unsafe recovered Slurm job ID")
    return job_id


def _reconcile_runtime_artifacts(
    request: RuntimeValidationRequest,
    job_id: str,
    actions: MN5ExecutionActions,
) -> tuple[tuple[dict[str, Any], ...], dict[str, Any], dict[str, bool]]:
    """Read and bind the small runtime artifacts without modifying them."""

    output = request.runtime_output_directory.rstrip("/")
    artifact_paths = (
        ("runtime-node-evidence", f"{output}/runtime-node-evidence.json"),
        ("run-summary", f"{output}/run_summary.json"),
        ("results", f"{output}/results.jsonl"),
    )
    records: list[dict[str, Any]] = []
    checks: dict[str, bool] = {}
    parsed: dict[str, Any] = {}
    for name, path in artifact_paths:
        action = actions.read_remote_file(path)
        record: dict[str, Any] = {
            "name": name,
            "path": path,
            "read_return_code": action.return_code,
        }
        if action.return_code == 0:
            try:
                if name == "results":
                    parsed[name] = [json.loads(line) for line in action.stdout.splitlines() if line.strip()]
                else:
                    parsed[name] = json.loads(action.stdout)
                digest, stat = actions.remote_sha256(path)
                record.update({"sha256": digest, "stat": stat.model_dump(mode="json")})
            except Exception as exc:
                record["parse_error"] = type(exc).__name__
        records.append(record)

    node = parsed.get("runtime-node-evidence")
    summary = parsed.get("run-summary")
    results = parsed.get("results")
    checks["runtime_node_artifact_read"] = isinstance(node, dict)
    checks["run_summary_artifact_read"] = isinstance(summary, dict)
    checks["results_artifact_read"] = isinstance(results, list)
    checks["runtime_node_job_id"] = isinstance(node, dict) and node.get("slurm_job_id") == job_id
    checks["runtime_node_hostname"] = isinstance(node, dict) and bool(node.get("hostname"))
    checks["one_record_result"] = isinstance(results, list) and len(results) == 1
    checks["completed_result"] = bool(results and isinstance(results[0], dict) and results[0].get("status") == "completed")
    if isinstance(summary, dict):
        checks["runtime_summary_contract"] = (
            summary.get("model") == request.model_id
            and summary.get("model_revision") == request.model_revision
            and summary.get("input_count") == 1
            and summary.get("output_count") == 1
            and summary.get("threads") == int(request.scientific_configuration.get("threads", 4))
        )
    else:
        checks["runtime_summary_contract"] = False
    for suffix in ("out", "err"):
        path = f"{request.runtime_log_directory.rstrip('/')}/slurm-{job_id}.{suffix}"
        action = actions.remote_test("-f", path)
        record: dict[str, Any] = {
            "name": f"slurm-log-{suffix}",
            "path": path,
            "read_return_code": action.return_code,
        }
        checks[f"slurm_log_{suffix}"] = action.return_code == 0
        if action.return_code == 0:
            digest, stat = actions.remote_sha256(path)
            record.update({"sha256": digest, "stat": stat.model_dump(mode="json")})
        records.append(record)
    return tuple(records), {"node": node, "summary": summary, "results": results}, checks


def reconcile_runtime_submission(
    run_path: Path,
    request: RuntimeValidationRequest,
    *,
    reconciliation_id: str,
    recovered_job_id: str | None = None,
    candidate_job_ids: tuple[str, ...] = (),
    actions: MN5ExecutionActions,
    target_timezone: str | None = None,
    created_at: datetime | None = None,
) -> tuple[RuntimeValidationSubmissionReconciliation, RuntimeValidationSubmissionEvidence | None]:
    """Reconcile an UNKNOWN submission using only read-only evidence."""

    assert_runtime_request_hash(request)
    submission_path = run_path / "runtime-validation" / request.request_id / "submission.json"
    original = RuntimeValidationSubmissionEvidence.model_validate(_json(submission_path))
    _assert_canonical(original, "runtime submission")
    authorization = load_runtime_authorization(run_path, request)
    if original.authorization_id != authorization.authorization_id or authorization.status != "AUTHORIZED":
        raise RuntimeValidationError("unknown submission is not bound to valid runtime authorization")
    if original.request_id != request.request_id or original.request_hash != request.canonical_hash:
        raise RuntimeValidationError("unknown submission is not bound to the runtime request")
    if original.runtime_script_sha256 != request.runtime_script_sha256:
        raise RuntimeValidationError("unknown submission script binding does not match the request")
    if original.status != "UNKNOWN":
        raise RuntimeValidationError("submission reconciliation is only permitted for UNKNOWN submissions")

    candidate_values = list(candidate_job_ids)
    if recovered_job_id is not None:
        candidate_values.append(recovered_job_id)
    candidates = tuple(dict.fromkeys(_safe_runtime_job_id(item) for item in candidate_values))
    if len(candidates) > 1:
        value = RuntimeValidationSubmissionReconciliation(
            reconciliation_id=_safe_id(reconciliation_id, "runtime submission reconciliation ID"),
            run_id=request.run_id,
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            original_attempt_id=original.attempt_id,
            original_submission_hash=original.canonical_hash or "0" * 64,
            original_submission_status=original.status,
            candidate_job_ids=candidates,
            status="AMBIGUOUS",
            limitations=("multiple candidate Slurm jobs require operator reconciliation",),
            created_at=created_at or datetime.now(timezone.utc),
        )
        return value.model_copy(update={"canonical_hash": _canonical(value)}), None
    if not candidates:
        value = RuntimeValidationSubmissionReconciliation(
            reconciliation_id=_safe_id(reconciliation_id, "runtime submission reconciliation ID"),
            run_id=request.run_id,
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            original_attempt_id=original.attempt_id,
            original_submission_hash=original.canonical_hash or "0" * 64,
            original_submission_status=original.status,
            status="NOT_FOUND",
            limitations=("no candidate Slurm job was supplied",),
            created_at=created_at or datetime.now(timezone.utc),
        )
        return value.model_copy(update={"canonical_hash": _canonical(value)}), None

    job_id = candidates[0]
    observation = actions.observe_job(job_id)
    scheduler_observation = observation.model_dump(mode="json")
    historical_action = None
    application_steps_action = None
    if hasattr(actions, "historical_accounting"):
        historical_action, application_steps_action = actions.historical_accounting(job_id)
        historical = (
            _sacct_job_record(historical_action.stdout, job_id)
            if historical_action.return_code == 0
            else None
        )
        application_step = (
            _sacct_application_step_record(application_steps_action.stdout, job_id)
            if application_steps_action.return_code == 0
            else None
        )
        scheduler_observation["historical_accounting"] = historical_action.model_dump(mode="json")
        scheduler_observation["application_steps"] = application_steps_action.model_dump(mode="json")
    else:
        # Compatibility fallback for older provider doubles.  It remains
        # strict: the legacy output cannot prove fields absent from it.
        historical = (
            _sacct_job_record(observation.sacct.stdout, job_id)
            if observation.sacct.return_code == 0
            else None
        )
        application_step = None
    scontrol = _scontrol_job_fields(observation.scontrol.stdout)
    if historical is None and not scontrol.get("JobId") and not observation.sacct.stdout.strip() and not observation.scontrol.stdout.strip():
        value = RuntimeValidationSubmissionReconciliation(
            reconciliation_id=_safe_id(reconciliation_id, "runtime submission reconciliation ID"),
            run_id=request.run_id,
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            original_attempt_id=original.attempt_id,
            original_submission_hash=original.canonical_hash or "0" * 64,
            original_submission_status=original.status,
            candidate_job_ids=candidates,
            recovered_job_id=job_id,
            status="NOT_FOUND",
            scheduler_observation=scheduler_observation,
            limitations=("Slurm accounting and job metadata returned no matching record",),
            created_at=created_at or datetime.now(timezone.utc),
        )
        return value.model_copy(update={"canonical_hash": _canonical(value)}), None
    script_path = run_path / "runtime-validation" / request.request_id / "runtime-validation.sh"
    if script_path.is_symlink() or not script_path.is_file() or _file_sha256(script_path) != request.runtime_script_sha256:
        raise RuntimeValidationError("runtime script bytes do not match the authorized request")
    directives = _runtime_script_directives(script_path.read_text(encoding="utf-8"))
    records, artifact_data, artifact_checks = _reconcile_runtime_artifacts(request, job_id, actions)
    node = artifact_data.get("node")
    node_list = (historical or {}).get("node_list") or scontrol.get("NodeList", "")
    job_name = (historical or {}).get("job_name") or scontrol.get("JobName", "")
    user = (historical or {}).get("user") or scontrol.get("UserId", "").split("(", 1)[0]
    state = (historical or {}).get("state") or scontrol.get("JobState", "")
    exit_code = (historical or {}).get("exit_code") or scontrol.get("ExitCode", "")
    account = (historical or {}).get("account") or scontrol.get("Account", "")
    partition = (historical or {}).get("partition") or scontrol.get("Partition", "")
    qos = (historical or {}).get("qos") or scontrol.get("QOS", "")
    requested_cpus = (historical or {}).get("requested_cpus") or scontrol.get("NumCPUs", "")
    allocated_cpus = (historical or {}).get("allocated_cpus", "")
    allocated_nodes = (historical or {}).get("nodes") or scontrol.get("NumNodes", "")
    requested_nodes = directives.get("nodes", "")
    requested_memory = (historical or {}).get("requested_memory", "") or scontrol.get("MinMemoryCPU", "")
    checks = {
        "sacct_exact_job": historical is not None,
        # scontrol is a useful corroborating source, but unavailable
        # completed-job metadata is not a contradiction when sacct is valid.
        "scontrol_exact_job": not scontrol.get("JobId") or scontrol.get("JobId") == job_id,
        "job_name": bool(directives.get("job-name")) and job_name == directives.get("job-name"),
        "authenticated_user": user == request.target_user,
        "account": bool(directives.get("account")) and account == directives.get("account"),
        "partition": bool(directives.get("partition")) and partition == directives.get("partition"),
        "qos": bool(directives.get("qos")) and qos == directives.get("qos"),
        "completed_zero_exit": state.startswith("COMPLETED") and exit_code in {"0:0", "0"},
        "allocated_node": bool(node_list),
        "allocated_nodes_present": bool(allocated_nodes),
        "requested_nodes": bool(requested_nodes) and allocated_nodes == requested_nodes,
        "requested_cpus": requested_cpus == directives.get("cpus-per-task"),
        "allocated_cpus_present": bool(allocated_cpus),
        # Job-level NTasks may be blank in historical accounting.  Validate
        # application parallelism against the actual application step.
        "application_step_completed": (
            bool(application_step)
            and application_step.get("state", "").startswith("COMPLETED")
            and application_step.get("exit_code") in {"0:0", "0"}
        ),
        "application_tasks": bool(application_step) and application_step.get("tasks") == directives.get("ntasks"),
        "requested_memory_present": bool(requested_memory),
        "memory_policy": (
            request.memory_policy == "MN5_GPP_IMPLICIT_CPU_DERIVED"
            and request.explicit_memory_directive is None
            and not any(key in directives for key in ("mem", "mem-per-cpu", "mem-per-gpu"))
        ),
        "runtime_node_matches_job": artifact_checks.get("runtime_node_job_id", False),
        "runtime_node_matches_allocation": bool(node and node.get("hostname") and node.get("hostname") in node_list),
        **artifact_checks,
    }
    limitations: list[str] = []
    scheduler_observation["target_timezone"] = target_timezone
    if not scontrol.get("JobId"):
        limitations.append("scontrol job record unavailable; historical sacct used")
    if not historical:
        limitations.append("historical sacct metadata was unavailable")
    if historical and not historical.get("tasks"):
        limitations.append("job-level NTasks was blank; application-step NTasks used")
    limitations.append("Slurm accounting cannot independently reconstruct submitted stdin bytes")
    scheduler_observation["authoritative_record"] = historical or {}
    scheduler_observation["application_step_record"] = application_step or {}
    scheduler_observation["requested_cpus"] = requested_cpus
    scheduler_observation["allocated_cpus"] = allocated_cpus
    scheduler_observation["requested_nodes"] = requested_nodes
    scheduler_observation["allocated_nodes"] = allocated_nodes
    scheduler_observation["requested_memory"] = requested_memory
    submit_time_text = (historical or {}).get("submit", "")
    if not submit_time_text:
        checks["submission_timestamp_present"] = False
        checks["submission_timestamp_compatible"] = False
        limitations.append("Slurm Submit timestamp was unavailable")
    else:
        try:
            submit_time = _normalize_slurm_timestamp(submit_time_text, target_timezone)
            checks["submission_timestamp_present"] = True
            checks["submission_timestamp_compatible"] = abs(
                (submit_time - _utc(original.submitted_at)).total_seconds()
            ) <= 300
            scheduler_observation["submit_utc"] = submit_time.isoformat()
            for field in ("start", "end"):
                if (historical or {}).get(field):
                    scheduler_observation[f"{field}_utc"] = _normalize_slurm_timestamp((historical or {})[field], target_timezone).isoformat()
        except Exception:
            checks["submission_timestamp_present"] = False
            checks["submission_timestamp_compatible"] = False
            limitations.append("Slurm timestamps were not normalizable with the verified target timezone")
    status = "RECONCILED" if all(checks.values()) else "PROVENANCE_MISMATCH"
    value = RuntimeValidationSubmissionReconciliation(
        reconciliation_id=_safe_id(reconciliation_id, "runtime submission reconciliation ID"),
        run_id=request.run_id,
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        original_attempt_id=original.attempt_id,
        original_submission_hash=original.canonical_hash or "0" * 64,
        original_submission_status=original.status,
        candidate_job_ids=candidates,
        recovered_job_id=job_id,
        status=status,
        provenance_checks=checks,
        scheduler_observation=scheduler_observation,
        runtime_artifacts=records,
        limitations=tuple(limitations),
        created_at=created_at or datetime.now(timezone.utc),
    )
    value = value.model_copy(update={"canonical_hash": _canonical(value)})
    if status != "RECONCILED":
        return value, None
    recovered = RuntimeValidationSubmissionEvidence(
        attempt_id=original.attempt_id,
        request_id=original.request_id,
        request_hash=original.request_hash,
        authorization_id=original.authorization_id,
        runtime_script_sha256=original.runtime_script_sha256,
        target_host=original.target_host,
        target_user=original.target_user,
        status="RECONCILED",
        job_id=job_id,
        return_code=0,
        stdout=original.stdout,
        stderr=original.stderr,
        submission_attempts=original.submission_attempts,
        remote_mutation_performed=original.remote_mutation_performed,
        submitted_at=original.submitted_at,
    )
    recovered = recovered.model_copy(update={"canonical_hash": _canonical(recovered)})
    return value, recovered


def write_runtime_submission_reconciliation(
    run_path: Path,
    reconciliation: RuntimeValidationSubmissionReconciliation,
    recovered_submission: RuntimeValidationSubmissionEvidence | None,
) -> tuple[Path, Path | None]:
    if reconciliation.run_id != run_path.name:
        raise RuntimeValidationError("submission reconciliation run binding does not match evidence directory")
    _assert_canonical(reconciliation, "submission reconciliation")
    if recovered_submission is not None:
        _assert_canonical(recovered_submission, "reconciled submission")
        if (
            recovered_submission.request_id != reconciliation.request_id
            or recovered_submission.request_hash != reconciliation.request_hash
            or recovered_submission.job_id != reconciliation.recovered_job_id
            or reconciliation.status != "RECONCILED"
        ):
            raise RuntimeValidationError("reconciled submission does not match reconciliation evidence")
    directory = _runtime_reconciliation_directory(run_path, reconciliation.request_id, reconciliation.reconciliation_id)
    if directory.exists() or directory.is_symlink():
        raise RuntimeValidationError("runtime submission reconciliation already exists")
    directory.mkdir(mode=0o700, parents=True)
    reconciliation_path = directory / "reconciliation.json"
    with reconciliation_path.open("x", encoding="utf-8") as handle:
        json.dump(reconciliation.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    reconciliation_path.chmod(0o600)
    recovered_path = None
    if recovered_submission is not None:
        recovered_path = directory / "reconciled-submission.json"
        with recovered_path.open("x", encoding="utf-8") as handle:
            json.dump(recovered_submission.model_dump(mode="json"), handle, indent=2, sort_keys=True)
            handle.write("\n")
        recovered_path.chmod(0o600)
    return reconciliation_path, recovered_path


def submit_runtime_validation(
    run_path: Path,
    request: RuntimeValidationRequest,
    *,
    config: MN5ProviderConfig,
    attempt_id: str,
    actions: MN5ExecutionActions | None = None,
    started_at: datetime | None = None,
) -> RuntimeValidationSubmissionEvidence:
    assert_runtime_request_hash(request)
    auth = load_runtime_authorization(run_path, request)
    preflight_path = run_path / "runtime-validation" / request.request_id / "preflight.json"
    if not preflight_path.is_file() or preflight_path.is_symlink():
        raise RuntimeValidationError("runtime preflight evidence is required before submission")
    preflight = RuntimeValidationPreflightEvidence.model_validate(_json(preflight_path))
    _assert_canonical(preflight, "runtime preflight")
    if (
        preflight.status != "PASS"
        or preflight.request_id != request.request_id
        or preflight.request_hash != request.canonical_hash
        or preflight.authorization_id != auth.authorization_id
        or preflight.target_host != request.target_host
        or preflight.target_user != request.target_user
        or not preflight.output_preparation_request_id
        or not preflight.output_preparation_verification_hash
    ):
        raise RuntimeValidationError("runtime preflight is not a valid PASS for this request")
    script_path = run_path / "runtime-validation" / request.request_id / "runtime-validation.sh"
    evidence_path = run_path / "runtime-validation" / request.request_id / "submission.json"
    if evidence_path.exists() or evidence_path.is_symlink():
        raise RuntimeValidationError("runtime submission evidence already exists; duplicate submission is refused")
    if script_path.is_symlink() or not script_path.is_file() or _file_sha256(script_path) != request.runtime_script_sha256:
        raise RuntimeValidationError("runtime validation script bytes do not match the authorized request")
    runner = actions or MN5ExecutionActions(_remote_target_config(request, config))
    started = started_at or datetime.now(timezone.utc)
    try:
        # submit_script returns one ActionExecutionResult.  The older submit()
        # helper returns (job_id, action), but stdin submission deliberately
        # exposes the raw transport result so the exact script response is
        # retained.  Unpack only after parsing that response.
        action = runner.submit_script(script_path.read_text(encoding="utf-8"))
        job_id = parse_job_id(action.stdout) if action.status is ValidationStatus.PASS else None
        value = RuntimeValidationSubmissionEvidence(
            attempt_id=_safe_id(attempt_id, "runtime submission attempt ID"),
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            authorization_id=auth.authorization_id,
            runtime_script_sha256=request.runtime_script_sha256 or "0" * 64,
            target_host=request.target_host,
            target_user=request.target_user,
            status="SUBMITTED" if action.status is ValidationStatus.PASS else "FAILED",
            job_id=job_id if action.status is ValidationStatus.PASS else None,
            return_code=action.return_code,
            stdout=action.stdout,
            stderr=action.stderr,
            submission_attempts=1,
            remote_mutation_performed=True,
            failures=() if action.status is ValidationStatus.PASS else ("SBATCH_SUBMISSION_FAILED",),
            submitted_at=datetime.now(timezone.utc),
        )
    except Exception as exc:
        value = RuntimeValidationSubmissionEvidence(
            attempt_id=_safe_id(attempt_id, "runtime submission attempt ID"),
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            authorization_id=auth.authorization_id,
            runtime_script_sha256=request.runtime_script_sha256 or "0" * 64,
            target_host=request.target_host,
            target_user=request.target_user,
            status="UNKNOWN",
            submission_attempts=1,
            remote_mutation_performed=True,
            failures=("SUBMISSION_OUTCOME_UNKNOWN", type(exc).__name__),
            stderr=str(exc),
            submitted_at=datetime.now(timezone.utc),
        )
    return value.model_copy(update={"canonical_hash": _canonical(value)})


def observe_runtime_validation(
    request: RuntimeValidationRequest,
    submission: RuntimeValidationSubmissionEvidence,
    *,
    actions: MN5ExecutionActions,
    status_id: str,
    observed_at: datetime | None = None,
) -> RuntimeValidationStatusEvidence:
    _assert_canonical(submission, "runtime submission")
    if submission.status not in {"SUBMITTED", "RECONCILED"} or not submission.job_id:
        raise RuntimeValidationError("runtime job is not safely observable")
    observation: SchedulerObservation = actions.observe_job(submission.job_id)
    scheduler_state = "UNKNOWN"
    elapsed = exit_code = node_list = requested_cpus = allocated_cpus = requested_memory = None
    findings: list[str] = []
    if observation.sacct.stdout.strip():
        line = next((item.strip() for item in observation.sacct.stdout.splitlines() if item.strip()), "")
        fields = line.split("|")
        if len(fields) >= 12:
            scheduler_state, exit_code, elapsed, allocated_cpus, requested_cpus, requested_memory, node_list = fields[2], fields[3], fields[4], fields[5], fields[6], fields[7], fields[11]
    if not scheduler_state or scheduler_state == "UNKNOWN":
        findings.append("SCHEDULER_STATE_UNAVAILABLE")
    value = RuntimeValidationStatusEvidence(
        status_id=_safe_id(status_id, "runtime status ID"),
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        job_id=submission.job_id,
        scheduler_state=scheduler_state or "UNKNOWN",
        elapsed=elapsed,
        exit_code=exit_code,
        node_list=node_list,
        requested_cpus=requested_cpus,
        allocated_cpus=allocated_cpus,
        requested_memory=requested_memory,
        findings=tuple(sorted(set(findings))),
        observed_at=observed_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": _canonical(value)})


def _read_json_action(actions: MN5ExecutionActions, path: str) -> dict[str, Any]:
    result = actions.read_remote_file(path)
    if result.return_code != 0:
        raise RuntimeValidationError(f"unable to read runtime evidence: {path}")
    try:
        value = json.loads(result.stdout)
    except Exception as exc:
        raise RuntimeValidationError(f"invalid runtime JSON evidence: {path}") from exc
    if not isinstance(value, dict):
        raise RuntimeValidationError(f"runtime JSON evidence is not an object: {path}")
    return value


def verify_runtime_validation(
    request: RuntimeValidationRequest,
    authorization: RuntimeValidationAuthorizationResult,
    submission: RuntimeValidationSubmissionEvidence,
    status: RuntimeValidationStatusEvidence,
    *,
    actions: MN5ExecutionActions,
    verification_id: str,
    verified_at: datetime | None = None,
) -> RuntimeValidationEvidence:
    assert_runtime_request_hash(request)
    _assert_canonical(authorization, "runtime authorization result")
    _assert_canonical(submission, "runtime submission")
    _assert_canonical(status, "runtime status")
    failures: list[str] = []
    if (
        authorization.status != "AUTHORIZED"
        or authorization.request_id != request.request_id
        or authorization.request_hash != request.canonical_hash
        or authorization.authorization_id != submission.authorization_id
    ):
        failures.append("RUNTIME_AUTHORIZATION_NOT_VALID")
    if submission.request_id != request.request_id or submission.request_hash != request.canonical_hash:
        failures.append("RUNTIME_SUBMISSION_REQUEST_MISMATCH")
    if status.request_id != request.request_id or status.request_hash != request.canonical_hash or status.job_id != submission.job_id:
        failures.append("RUNTIME_STATUS_BINDING_MISMATCH")
    if status.scheduler_state not in {"COMPLETED", "COMPLETED+", "COMPLETING"} or status.exit_code not in {"0:0", "0"}:
        failures.append("RUNTIME_JOB_NOT_COMPLETED")
    node: dict[str, Any] = {}
    summary: dict[str, Any] = {}
    results: dict[str, Any] | None = None
    artifacts: list[dict[str, Any]] = []
    try:
        node_path = f"{request.runtime_output_directory}/runtime-node-evidence.json"
        summary_path = f"{request.runtime_output_directory}/run_summary.json"
        result_path = f"{request.runtime_output_directory}/results.jsonl"
        node = _read_json_action(actions, node_path)
        summary = _read_json_action(actions, summary_path)
        result_action = actions.read_remote_file(result_path)
        if result_action.return_code != 0:
            raise RuntimeValidationError("runtime result artifact is unreadable")
        rows = [json.loads(line) for line in result_action.stdout.splitlines() if line.strip()]
        if len(rows) != 1 or not isinstance(rows[0], dict):
            failures.append("RUNTIME_RESULT_CARDINALITY_INVALID")
        else:
            results = rows[0]
        for label, path, content in (
            ("node", node_path, None),
            ("summary", summary_path, None),
            ("results", result_path, result_action.stdout),
        ):
            digest, stat = actions.remote_sha256(path)
            artifacts.append({"name": label, "path": path, "sha256": digest, "size_bytes": len(content.encode()) if content is not None else None, "stat": stat.model_dump(mode="json")})
        if node.get("slurm_job_id") != submission.job_id:
            failures.append("RUNTIME_NODE_JOB_ID_MISMATCH")
        if not node.get("hostname") or node.get("slurm_cpus_per_task") not in {"4", 4}:
            failures.append("COMPUTE_NODE_ALLOCATION_INVALID")
        if node.get("offline_environment") != {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1", "HF_DATASETS_OFFLINE": "1"}:
            failures.append("OFFLINE_ENVIRONMENT_NOT_CONFIRMED")
        expected = {
            "model": request.model_id,
            "model_revision": request.model_revision,
            "input_count": 1,
            "output_count": 1,
            "batch_size": int(request.scientific_configuration.get("batch_size", 1)),
            "max_new_tokens": int(request.scientific_configuration.get("max_new_tokens", 32)),
            "seed": int(request.scientific_configuration.get("seed", 20261026)),
            "threads": int(request.scientific_configuration.get("threads", 4)),
        }
        for key, expected_value in expected.items():
            if summary.get(key) != expected_value:
                failures.append(f"RUNTIME_SUMMARY_MISMATCH:{key}")
        if results is None or results.get("status") != "completed":
            failures.append("RUNTIME_RESULT_INVALID")
    except Exception as exc:
        failures.append(f"RUNTIME_EVIDENCE_READ_FAILED:{type(exc).__name__}")
    compute_status = "PASS" if not any(item.startswith(("COMPUTE_NODE", "SINGULARITY", "RUNTIME_NODE", "OFFLINE_ENVIRONMENT")) for item in failures) else "BLOCKED"
    model_status = "PASS" if not any(item.startswith(("RUNTIME_SUMMARY", "RUNTIME_RESULT", "RUNTIME_EVIDENCE_READ")) for item in failures) else "BLOCKED"
    overall = "PASS" if not failures else "BLOCKED"
    value = RuntimeValidationEvidence(
        verification_id=_safe_id(verification_id, "runtime verification ID"),
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        authorization_id=authorization.authorization_id,
        job_id=submission.job_id or "unknown",
        compute_node_compatibility_status=compute_status,
        offline_model_loading_status=model_status,
        overall_status=overall,
        node_identity=node,
        scientific_observation={"summary": summary, "result": results},
        artifacts=tuple(artifacts),
        failures=tuple(sorted(set(failures))),
        verified_at=verified_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": _canonical(value)})


def reconcile_runtime_readiness(
    base_readiness: BaseModel,
    runtime_evidence: RuntimeValidationEvidence,
    *,
    reconciliation_id: str,
    base_readiness_revision: str | None = None,
    created_at: datetime | None = None,
) -> RuntimeReadinessReconciliation:
    _assert_canonical(runtime_evidence, "runtime evidence")
    findings = {getattr(item, "code", "") for item in getattr(base_readiness, "findings", ())}
    clearable = {"COMPUTE_NODE_RUNTIME_UNVERIFIED", "MODEL_RUNTIME_LOAD_UNVERIFIED"}
    cleared = clearable.intersection(findings) if runtime_evidence.overall_status == "PASS" else set()
    preserved = findings - cleared
    value = RuntimeReadinessReconciliation(
        reconciliation_id=_safe_id(reconciliation_id, "reconciliation ID"),
        run_id=base_readiness.run_id,
        base_readiness_revision=base_readiness_revision or str(getattr(base_readiness, "readiness_id", "unknown")),
        base_readiness_hash=getattr(base_readiness, "canonical_hash", "0" * 64),
        runtime_verification_id=runtime_evidence.verification_id,
        runtime_verification_hash=runtime_evidence.canonical_hash or "0" * 64,
        cleared_findings=tuple(sorted(cleared)),
        preserved_findings=tuple(sorted(preserved)),
        execution_readiness="BLOCKED" if preserved else "READY_WITH_RUNTIME_GUARDS",
        created_at=created_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": _canonical(value)})


def write_runtime_json(path: Path, value: BaseModel) -> Path:
    if path.exists() or path.is_symlink():
        raise RuntimeValidationError(f"runtime evidence already exists: {path}")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True); handle.write("\n")
    path.chmod(0o600)
    return path


__all__ = [
    "RuntimeValidationAuthorization",
    "RuntimeValidationAuthorizationResult",
    "RuntimeValidationContext",
    "RuntimeValidationError",
    "RuntimeValidationEvidence",
    "RuntimeValidationPreflightEvidence",
    "RuntimeValidationRequest",
    "RuntimeValidationSubmissionReconciliation",
    "RuntimeValidationStatusEvidence",
    "RuntimeValidationSubmissionEvidence",
    "assert_runtime_request_hash",
    "create_runtime_validation_request",
    "finalize_runtime_validation_request",
    "load_runtime_authorization",
    "load_runtime_request",
    "observe_runtime_validation",
    "reconcile_runtime_submission",
    "reconcile_runtime_readiness",
    "render_runtime_validation_script",
    "create_runtime_output_preparation_request",
    "validate_runtime_output_preparation_request",
    "write_runtime_output_preparation_request",
    "load_runtime_output_preparation_request",
    "write_runtime_output_authorization",
    "load_runtime_output_authorization",
    "runtime_output_preflight",
    "runtime_output_prepare",
    "runtime_output_verify",
    "runtime_output_verification_path",
    "runtime_reconciled_submission_path",
    "runtime_preflight",
    "runtime_request_hash",
    "submit_runtime_validation",
    "verify_runtime_validation",
    "write_runtime_authorization",
    "write_runtime_submission_reconciliation",
    "write_runtime_json",
]
