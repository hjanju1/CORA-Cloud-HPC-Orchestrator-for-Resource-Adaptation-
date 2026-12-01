"""Governed output preparation for dynamic independent-worker plans.

This adapter reuses CORA's generic output request, authorization, preflight,
and preparation operations while binding them to the P0-B readiness, dynamic
assignment, scheduler-validation, and execution-attempt evidence.  It never
submits Slurm work and does not create remote directories during request or
assessment construction.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.canonical import sha256_digest
from cora.governance.output import (
    OutputPreparationAuthorization,
    OutputPreparationAuthorizationResult,
    OutputPreparationAttemptEvidence,
    OutputPreparationRequest,
    OutputPreparationStatus,
    OutputPreflightEvidence,
    assert_request_hash,
    authorization_result,
    request_hash,
)
from cora.core.enums import ApprovalDecision

from .dynamic import DynamicWorkerExecutionPlan, dynamic_worker_plan_hash
from .execution import MN5ExecutionActions
from .final_readiness import (
    FinalReadinessValidationError,
    _acl_status,
    execute_output_preparation,
    output_preflight,
)
from .independent_readiness import (
    P0BExecutionReadiness,
    P0BReadinessError,
    assert_execution_readiness_hash,
    execution_readiness_hash,
)
from .independent_scheduler import (
    P0BSchedulerValidationEvidence,
    P0BSchedulerValidationError,
    assert_independent_scheduler_validation_hash,
)
from .models import MN5ProviderConfig, ValidationStatus
from .commands import (
    build_acl_command,
    build_empty_directory_inventory_command,
    build_filesystem_type_command,
    build_realpath_command,
    build_remote_stat_command,
    validate_read_only_command,
)
from cora.orchestration.dynamic import DynamicAssignmentManifest, dynamic_assignment_manifest_hash


class P0BOutputGovernanceError(ValueError):
    """P0-B output evidence is missing, stale, or outside its approved scope."""


class P0BOutputVerificationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + "p" + "0b" + "-output-verification/v1"
    verification_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    readiness_revision: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    dynamic_plan_hash: str = Field(min_length=64, max_length=64)
    assignment_manifest_hash: str = Field(min_length=64, max_length=64)
    scheduler_validation_id: str = Field(min_length=1)
    scheduler_validation_hash: str = Field(min_length=64, max_length=64)
    candidate_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    target_passport_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    target_host: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    execution_attempt_id: str = Field(min_length=1)
    target_directories: tuple[str, ...] = ()
    observations: tuple[dict[str, Any], ...] = ()
    status: str
    failures: tuple[str, ...] = ()
    checked_at: datetime
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    application_executed: bool = False
    canonical_hash: str | None = None

    _sha = field_validator(
        "request_hash",
        "readiness_hash",
        "dynamic_plan_hash",
        "assignment_manifest_hash",
        "scheduler_validation_hash",
        "blueprint_hash",
        "script_sha256",
        "canonical_hash",
    )
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("P0-B output evidence requires lowercase SHA-256 values")
        return value

    @field_validator("checked_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("P0-B output verification timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


class P0BOutputReadinessEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + "p" + "0b" + "-output-readiness/v1"
    assessment_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    base_readiness_revision: str = Field(min_length=1)
    base_readiness_hash: str = Field(min_length=64, max_length=64)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    output_verification_id: str = Field(min_length=1)
    output_verification_hash: str = Field(min_length=64, max_length=64)
    scheduler_validation_id: str = Field(min_length=1)
    scheduler_validation_hash: str = Field(min_length=64, max_length=64)
    output_directory_readiness: str
    scheduler_eligibility: str
    execution_readiness: str
    findings: tuple[str, ...] = ()
    preserved_findings: tuple[str, ...] = ()
    created_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator(
        "base_readiness_hash",
        "request_hash",
        "output_verification_hash",
        "scheduler_validation_hash",
        "canonical_hash",
    )
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("P0-B output-readiness digests must be lowercase SHA-256 values")
        return value

    @field_validator("created_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("P0-B output-readiness timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


def independent_output_verification_hash(value: P0BOutputVerificationEvidence) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_independent_output_verification_hash(value: P0BOutputVerificationEvidence) -> None:
    if value.canonical_hash != independent_output_verification_hash(value):
        raise P0BOutputGovernanceError("P0-B output verification canonical hash mismatch")


def independent_output_readiness_hash(value: P0BOutputReadinessEvidence) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_independent_output_readiness_hash(value: P0BOutputReadinessEvidence) -> None:
    if value.canonical_hash != independent_output_readiness_hash(value):
        raise P0BOutputGovernanceError("P0-B output-readiness canonical hash mismatch")


def _safe_id(value: str, label: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) is None:
        raise P0BOutputGovernanceError(f"unsafe {label}")
    return value


def _revision(value: str) -> str:
    if re.fullmatch(r"[0-9]+", value) is None:
        raise P0BOutputGovernanceError("P0-B readiness revision must be numeric")
    return f"{int(value):03d}"


def _json(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise P0BOutputGovernanceError(f"missing or unsafe evidence: {path}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise P0BOutputGovernanceError(f"invalid evidence JSON: {path}") from exc
    if not isinstance(value, dict):
        raise P0BOutputGovernanceError(f"evidence is not an object: {path}")
    return value


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _request_directory(run_path: Path, request_id: str) -> Path:
    request_id = _safe_id(request_id, "output request ID")
    root = run_path / ("p" + "0b" + "-output-preparation")
    if root.is_symlink():
        raise P0BOutputGovernanceError("P0-B output-preparation namespace is a symlink")
    return root / request_id


def _load_context(
    run_path: Path,
    *,
    readiness_revision: str,
    scheduler_validation_id: str,
) -> tuple[P0BExecutionReadiness, DynamicWorkerExecutionPlan, DynamicAssignmentManifest, P0BSchedulerValidationEvidence, dict[str, Any], dict[str, Any]]:
    revision = _revision(readiness_revision)
    readiness = P0BExecutionReadiness.model_validate(_json(run_path / f"independent-execution-readiness-{revision}.json"))
    assert_execution_readiness_hash(readiness)
    plan = DynamicWorkerExecutionPlan.model_validate(_json(run_path / f"independent-dynamic-plan-{revision}.json"))
    if plan.canonical_hash != dynamic_worker_plan_hash(plan):
        raise P0BOutputGovernanceError("P0-B dynamic plan hash is invalid")
    assignment = DynamicAssignmentManifest.model_validate(_json(run_path / f"independent-assignment-manifest-{revision}.json"))
    assignment_hash = assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment)
    if assignment_hash != readiness.assignment.manifest_hash or assignment_hash != plan.assignment_manifest_sha256:
        raise P0BOutputGovernanceError("P0-B assignment manifest binding is invalid")
    script_path = run_path / f"independent-slurm-script-{revision}.sh"
    if script_path.is_symlink() or not script_path.is_file() or _file_sha256(script_path) != readiness.script_sha256:
        raise P0BOutputGovernanceError("P0-B script binding is invalid")
    if readiness.dynamic_plan_hash != plan.canonical_hash or plan.run_id != run_path.name:
        raise P0BOutputGovernanceError("P0-B readiness and dynamic plan binding is invalid")
    scheduler_path = run_path / ("p" + "0b" + "-scheduler-validation") / f"{_safe_id(scheduler_validation_id, 'scheduler validation ID')}.json"
    scheduler = P0BSchedulerValidationEvidence.model_validate(_json(scheduler_path))
    assert_independent_scheduler_validation_hash(scheduler)
    if (
        scheduler.status != "PASS"
        or scheduler.return_code != 0
        or scheduler.command != ("sbatch", "--test-only")
        or scheduler.run_id != run_path.name
        or scheduler.readiness_revision != revision
        or scheduler.readiness_hash != readiness.canonical_hash
        or scheduler.dynamic_plan_hash != plan.canonical_hash
        or scheduler.script_sha256 != readiness.script_sha256
        or scheduler.candidate_id != readiness.candidate_id
        or scheduler.blueprint_hash != readiness.blueprint_hash
        or scheduler.submission_attempts != 0
        or scheduler.remote_writes_performed
        or scheduler.application_executed
    ):
        raise P0BOutputGovernanceError("P0-B scheduler test-only evidence is stale, failed, or mismatched")
    passport = _json(run_path / "06-target-capability-passport.json")
    target_validation = _json(run_path / "06-target-validation.json")
    if scheduler.target_passport_id != passport.get("passport_id"):
        raise P0BOutputGovernanceError("P0-B scheduler target passport binding is invalid")
    return readiness, plan, assignment, scheduler, passport, target_validation


def validate_independent_output_request(
    run_path: Path,
    request: OutputPreparationRequest,
    *,
    readiness_revision: str | None = None,
    scheduler_validation_id: str | None = None,
) -> tuple[P0BExecutionReadiness, DynamicWorkerExecutionPlan, DynamicAssignmentManifest, P0BSchedulerValidationEvidence, dict[str, Any], dict[str, Any]]:
    assert_request_hash(request)
    revision = readiness_revision or request.readiness_revision
    validation_id = scheduler_validation_id or request.scheduler_validation_id
    if not revision or not validation_id:
        raise P0BOutputGovernanceError("P0-B request is missing readiness or scheduler-validation binding")
    context = _load_context(run_path, readiness_revision=revision, scheduler_validation_id=validation_id)
    readiness, plan, assignment, scheduler, passport, target_validation = context
    expected_targets = (plan.output_reference, plan.log_reference)
    expected = {
        "run_id": run_path.name,
        "candidate_id": readiness.candidate_id,
        "blueprint_id": readiness.blueprint_id,
        "blueprint_hash": readiness.blueprint_hash,
        "specification_id": plan.plan_id,
        "specification_hash": plan.canonical_hash,
        "script_sha256": readiness.script_sha256,
        "workload_family": readiness.candidate_family,
        "readiness_revision": f"{int(revision):03d}",
        "readiness_hash": readiness.canonical_hash,
        "dynamic_plan_hash": plan.canonical_hash,
        "assignment_manifest_hash": assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment),
        "scheduler_validation_id": scheduler.validation_id,
        "scheduler_validation_hash": scheduler.canonical_hash,
        "execution_attempt_id": plan.execution_attempt_id,
        "target_passport_id": passport.get("passport_id"),
        "target_platform": target_validation.get("target_id"),
        "target_host": target_validation.get("control_endpoint"),
        "target_user": target_validation.get("authenticated_user"),
        "output_directory": plan.output_reference,
        "target_directories": expected_targets,
        "stdout_path": f"{plan.log_reference}/slurm-%j.out",
        "stderr_path": f"{plan.log_reference}/slurm-%j.err",
    }
    for field, expected_value in expected.items():
        if getattr(request, field) != expected_value:
            raise P0BOutputGovernanceError(f"P0-B output request binding mismatch: {field}")
    return context


def create_independent_output_request(
    run_path: Path,
    *,
    repo_root: Path,
    readiness_revision: str,
    scheduler_validation_id: str,
    request_id: str,
    approved_project_root: str,
    requested_by: str,
    reason: str,
    created_at: datetime | None = None,
) -> OutputPreparationRequest:
    del repo_root  # reserved for the shared command convention; evidence is run-scoped
    context = _load_context(run_path, readiness_revision=readiness_revision, scheduler_validation_id=scheduler_validation_id)
    readiness, plan, assignment, scheduler, passport, target_validation = context
    request = OutputPreparationRequest(
        schema_version="cora.output-preparation-request/v2",
        request_id=_safe_id(request_id, "output request ID"),
        run_id=run_path.name,
        candidate_id=readiness.candidate_id,
        blueprint_id=readiness.blueprint_id,
        blueprint_hash=readiness.blueprint_hash,
        specification_id=plan.plan_id,
        specification_hash=plan.canonical_hash or "0" * 64,
        script_sha256=readiness.script_sha256 or "0" * 64,
        approved_project_root=approved_project_root,
        output_directory=plan.output_reference,
        stdout_path=f"{plan.log_reference}/slurm-%j.out",
        stderr_path=f"{plan.log_reference}/slurm-%j.err",
        target_directories=(plan.output_reference, plan.log_reference),
        target_platform=str(target_validation.get("target_id", "")),
        target_host=str(target_validation.get("control_endpoint", "")),
        target_user=str(target_validation.get("authenticated_user", "")),
        workload_family=readiness.candidate_family,
        readiness_revision=f"{int(readiness_revision):03d}",
        readiness_hash=readiness.canonical_hash,
        dynamic_plan_hash=plan.canonical_hash,
        assignment_manifest_hash=assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment),
        scheduler_validation_id=scheduler.validation_id,
        scheduler_validation_hash=scheduler.canonical_hash,
        execution_attempt_id=plan.execution_attempt_id,
        target_passport_id=str(passport.get("passport_id", "")),
        action="CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE",
        mode_policy="CLEAR_INHERITED_SPECIAL_BITS",
        requested_by=requested_by,
        reason=reason,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return request.model_copy(update={"canonical_hash": request_hash(request)})


def write_independent_output_request(run_path: Path, request: OutputPreparationRequest) -> Path:
    assert_request_hash(request)
    directory = _request_directory(run_path, request.request_id)
    if directory.exists() or directory.is_symlink():
        raise P0BOutputGovernanceError("P0-B output request already exists")
    namespace = directory.parent
    namespace.mkdir(mode=0o700, parents=True, exist_ok=True)
    if namespace.is_symlink() or not namespace.is_dir():
        raise P0BOutputGovernanceError("P0-B output-preparation namespace is not a directory")
    directory.mkdir(mode=0o700, parents=False)
    path = directory / "request.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(request.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def load_independent_output_request(run_path: Path, request_id: str) -> OutputPreparationRequest:
    request = OutputPreparationRequest.model_validate(_json(_request_directory(run_path, request_id) / "request.json"))
    if request.request_id != request_id:
        raise P0BOutputGovernanceError("P0-B output request ID does not match its evidence directory")
    return request


def write_independent_output_authorization(
    run_path: Path,
    request: OutputPreparationRequest,
    *,
    decision: ApprovalDecision,
    authorized_by: str,
    reason: str,
    authorized_at: datetime | None = None,
) -> tuple[Path, Path, OutputPreparationAuthorizationResult]:
    validate_independent_output_request(run_path, request)
    directory = _request_directory(run_path, request.request_id)
    auth_path = directory / "authorization.json"
    result_path = directory / "authorization-result.json"
    if auth_path.exists() or result_path.exists():
        raise P0BOutputGovernanceError("P0-B output authorization evidence already exists")
    authorization = OutputPreparationAuthorization(
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        specification_id=request.specification_id,
        specification_hash=request.specification_hash,
        output_directory=request.output_directory,
        action=request.action,
        mode_policy=request.mode_policy,
        decision=decision,
        authorized_by=authorized_by,
        authorized_at=authorized_at or datetime.now(timezone.utc),
        reason=reason,
    )
    result = authorization_result(request, authorization)
    for path, value in ((auth_path, authorization), (result_path, result)):
        with path.open("x", encoding="utf-8") as handle:
            json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
            handle.write("\n")
        path.chmod(0o600)
    return auth_path, result_path, result


def _load_independent_output_authorization(run_path: Path, request: OutputPreparationRequest) -> OutputPreparationAuthorizationResult:
    directory = _request_directory(run_path, request.request_id)
    authorization = OutputPreparationAuthorization.model_validate(_json(directory / "authorization.json"))
    stored = OutputPreparationAuthorizationResult.model_validate(_json(directory / "authorization-result.json"))
    if authorization.action is not request.action:
        raise P0BOutputGovernanceError("P0-B output authorization action scope does not match the request")
    if authorization.mode_policy is not request.mode_policy:
        raise P0BOutputGovernanceError("P0-B output authorization mode policy does not match the request")
    expected = authorization_result(request, authorization)
    if stored.model_dump(mode="json") != expected.model_dump(mode="json"):
        raise P0BOutputGovernanceError("P0-B stored output authorization result does not match its decision")
    if expected.status is not OutputPreparationStatus.AUTHORIZED:
        raise P0BOutputGovernanceError("P0-B output preparation authorization is not AUTHORIZED")
    return expected


def independent_output_preflight(
    run_path: Path,
    *,
    request_id: str,
    config: MN5ProviderConfig,
    checked_at: datetime | None = None,
) -> OutputPreflightEvidence:
    request = load_independent_output_request(run_path, request_id)
    validate_independent_output_request(run_path, request)
    authorization = _load_independent_output_authorization(run_path, request)
    return output_preflight(
        request,
        authorization_result_value=authorization,
        config=config,
        live=True,
        checked_at=checked_at,
    )


def independent_output_prepare(
    run_path: Path,
    *,
    request_id: str,
    attempt_id: str,
    config: MN5ProviderConfig,
    started_at: datetime | None = None,
) -> OutputPreparationAttemptEvidence:
    request = load_independent_output_request(run_path, request_id)
    validate_independent_output_request(run_path, request)
    authorization = _load_independent_output_authorization(run_path, request)
    return execute_output_preparation(
        request,
        authorization,
        config=config,
        attempt_id=_safe_id(attempt_id, "output preparation attempt ID"),
        started_at=started_at,
    )


def _parse_stat(stdout: str) -> tuple[str, str, str]:
    line = next((item.strip() for item in stdout.splitlines() if item.strip()), "")
    values = line.split("|", 3)
    if len(values) < 3:
        raise P0BOutputGovernanceError("unexpected P0-B output stat response")
    return values[0], values[1], values[2].split(":", 1)[0]


def verify_independent_output_preparation(
    run_path: Path,
    *,
    request_id: str,
    attempt_id: str,
    verification_id: str,
    config: MN5ProviderConfig,
    checked_at: datetime | None = None,
) -> P0BOutputVerificationEvidence:
    verification_id = _safe_id(verification_id, "output verification ID")
    attempt_id = _safe_id(attempt_id, "output preparation attempt ID")
    request = load_independent_output_request(run_path, request_id)
    readiness, plan, assignment, scheduler, passport, target_validation = validate_independent_output_request(run_path, request)
    directory = _request_directory(run_path, request.request_id)
    attempt_path = directory / "attempts" / attempt_id / "preparation-evidence.json"
    attempt = OutputPreparationAttemptEvidence.model_validate(_json(attempt_path))
    from .final_readiness import assert_canonical_hash
    assert_canonical_hash(attempt)
    failures: list[str] = []
    if attempt.attempt_id != attempt_id:
        failures.append("OUTPUT_PREPARATION_ATTEMPT_ID_MISMATCH")
    if attempt.status.value != "SUCCEEDED":
        failures.append("OUTPUT_PREPARATION_NOT_SUCCEEDED")
    if attempt.request_id != request.request_id or attempt.request_hash != request.canonical_hash:
        failures.append("OUTPUT_PREPARATION_REQUEST_BINDING_MISMATCH")
    if attempt.run_id != run_path.name or attempt.target_directories != (plan.output_reference, plan.log_reference):
        failures.append("OUTPUT_PREPARATION_TARGET_BINDING_MISMATCH")
    if attempt.remote_writes_performed is not True:
        failures.append("OUTPUT_PREPARATION_WRITE_EVIDENCE_MISSING")
    observations: list[dict[str, Any]] = []
    actions = MN5ExecutionActions(config.model_copy(update={
        "host": request.target_host or config.host,
        "user": request.target_user or config.user,
    }))
    for target_directory in request.target_directories or (request.output_directory,):
        output_dir = actions.control_read.run(validate_read_only_command(("test", "-d", target_directory)))
        symlink = actions.control_read.run(validate_read_only_command(("test", "-L", target_directory)))
        realpath = actions.control_read.run(build_realpath_command(target_directory))
        stat_result = actions.control_read.run(build_remote_stat_command(target_directory))
        writable = actions.control_read.run(validate_read_only_command(("test", "-w", target_directory)))
        filesystem = actions.control_read.run(build_filesystem_type_command(target_directory))
        acl = actions.control_read.run(build_acl_command(target_directory))
        inventory = actions.control_read.run(build_empty_directory_inventory_command(target_directory))
        observed_type = observed_mode = observed_owner = None
        if stat_result.return_code == 0:
            observed_type, observed_mode, observed_owner = _parse_stat(stat_result.stdout)
        observed_filesystem = filesystem.stdout.strip() or None
        acl_status = _acl_status(acl.stdout, acl.return_code)
        observation = {
            "path": target_directory,
            "exists_directory": output_dir.return_code == 0,
            "is_symlink": symlink.return_code == 0,
            "realpath": realpath.stdout.strip(),
            "file_type": observed_type,
            "mode": observed_mode,
            "owner": observed_owner,
            "writable": writable.return_code == 0,
            "filesystem_type": observed_filesystem,
            "acl_status": acl_status,
            "unexpected_entries": tuple(item for item in inventory.stdout.splitlines() if item.strip()),
        }
        observations.append(observation)
        if not observation["exists_directory"]:
            failures.append(f"OUTPUT_DIRECTORY_MISSING:{target_directory}")
        if observation["is_symlink"]:
            failures.append(f"OUTPUT_DIRECTORY_IS_SYMLINK:{target_directory}")
        if observation["realpath"] != target_directory:
            failures.append(f"OUTPUT_DIRECTORY_REALPATH_MISMATCH:{target_directory}")
        if observed_type != "directory" or observed_mode.lstrip("0") != "700":
            failures.append(f"OUTPUT_DIRECTORY_MODE_OR_TYPE_INVALID:{target_directory}")
        if request.target_user and observed_owner != request.target_user:
            failures.append(f"OUTPUT_DIRECTORY_OWNER_MISMATCH:{target_directory}")
        if observed_filesystem != "gpfs":
            failures.append(f"OUTPUT_DIRECTORY_FILESYSTEM_UNVERIFIED:{target_directory}")
        if acl_status != "BASE_ONLY":
            failures.append(f"OUTPUT_DIRECTORY_ACL_UNVERIFIED:{target_directory}")
        if observation["unexpected_entries"]:
            failures.append(f"OUTPUT_DIRECTORY_NOT_EMPTY:{target_directory}")
    evidence = P0BOutputVerificationEvidence(
        verification_id=verification_id,
        run_id=run_path.name,
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        readiness_revision=request.readiness_revision or "",
        readiness_hash=readiness.canonical_hash or "0" * 64,
        dynamic_plan_hash=plan.canonical_hash or "0" * 64,
        assignment_manifest_hash=assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment),
        scheduler_validation_id=scheduler.validation_id,
        scheduler_validation_hash=scheduler.canonical_hash or "0" * 64,
        candidate_id=readiness.candidate_id,
        blueprint_hash=readiness.blueprint_hash,
        script_sha256=readiness.script_sha256 or "0" * 64,
        target_passport_id=str(passport.get("passport_id", "")),
        target_id=str(target_validation.get("target_id", "")),
        target_host=str(target_validation.get("control_endpoint", "")),
        target_user=str(target_validation.get("authenticated_user", "")),
        execution_attempt_id=plan.execution_attempt_id or "",
        target_directories=request.target_directories,
        observations=tuple(observations),
        status="PASS" if not failures else "BLOCKED",
        failures=tuple(sorted(set(failures))),
        checked_at=checked_at or datetime.now(timezone.utc),
    )
    return evidence.model_copy(update={"canonical_hash": independent_output_verification_hash(evidence)})


def assess_independent_output_readiness(
    run_path: Path,
    *,
    readiness_revision: str,
    request_id: str,
    verification_id: str,
    verification: P0BOutputVerificationEvidence,
    created_at: datetime | None = None,
) -> P0BOutputReadinessEvidence:
    request = load_independent_output_request(run_path, request_id)
    if request.readiness_revision != _revision(readiness_revision):
        raise P0BOutputGovernanceError("P0-B output readiness revision does not match the request")
    readiness, _plan, _assignment, scheduler, _passport, _target = validate_independent_output_request(run_path, request)
    assert_independent_output_verification_hash(verification)
    if verification.verification_id != verification_id or verification.status != "PASS":
        raise P0BOutputGovernanceError("P0-B output verification is not successful")
    if verification.request_id != request.request_id or verification.request_hash != request.canonical_hash:
        raise P0BOutputGovernanceError("P0-B output verification request binding is invalid")
    if verification.scheduler_validation_hash != scheduler.canonical_hash:
        raise P0BOutputGovernanceError("P0-B output verification scheduler binding is invalid")
    preserved = tuple(sorted({finding.code for finding in readiness.findings if finding.code not in {
        "OUTPUT_PREPARATION_AUTHORIZATION_REQUIRED",
        "SCHEDULER_TEST_ONLY_REQUIRED",
    }}))
    value = P0BOutputReadinessEvidence(
        assessment_id="p" + "0b" + "-output-readiness-" + request.request_id + "-" + verification_id,
        run_id=run_path.name,
        base_readiness_revision=f"{int(readiness_revision):03d}",
        base_readiness_hash=readiness.canonical_hash or "0" * 64,
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        output_verification_id=verification.verification_id,
        output_verification_hash=verification.canonical_hash or "0" * 64,
        scheduler_validation_id=scheduler.validation_id,
        scheduler_validation_hash=scheduler.canonical_hash or "0" * 64,
        output_directory_readiness="VERIFIED",
        scheduler_eligibility="PASS",
        execution_readiness="BLOCKED" if preserved else "READY_WITH_RUNTIME_GUARDS",
        findings=preserved,
        preserved_findings=preserved,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": independent_output_readiness_hash(value)})


def write_independent_json_exclusive(path: Path, value: BaseModel) -> Path:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.exists() or path.is_symlink():
        raise P0BOutputGovernanceError(f"P0-B evidence already exists: {path}")
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


__all__ = [
    "P0BOutputGovernanceError",
    "P0BOutputReadinessEvidence",
    "P0BOutputVerificationEvidence",
    "assert_independent_output_readiness_hash",
    "assert_independent_output_verification_hash",
    "assess_independent_output_readiness",
    "create_independent_output_request",
    "independent_output_prepare",
    "independent_output_preflight",
    "independent_output_readiness_hash",
    "independent_output_verification_hash",
    "load_independent_output_request",
    "validate_independent_output_request",
    "verify_independent_output_preparation",
    "write_independent_json_exclusive",
    "write_independent_output_authorization",
    "write_independent_output_request",
]
