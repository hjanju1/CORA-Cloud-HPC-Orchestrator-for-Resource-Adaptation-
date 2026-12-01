"""Governed, read-only Slurm validation for independent-worker plans.

This adapter is deliberately separate from the coordinated P0-C final
specification validator.  It consumes one immutable P0-B readiness revision,
the exact independent-worker plan and the exact rendered script, then reuses
the provider's stdin-based ``sbatch --test-only`` action.  It never submits a
job, stages a script, or mutates a remote filesystem.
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
from cora.orchestration.dynamic import DynamicAssignmentManifest, dynamic_assignment_manifest_hash

from .dynamic import DynamicWorkerExecutionPlan, dynamic_worker_plan_hash
from .execution import ActionExecutionResult, MN5ExecutionActions
from .models import MN5ProviderConfig, ValidationStatus
from .independent_readiness import (
    P0BExecutionReadiness,
    assert_execution_readiness_hash,
)


class P0BSchedulerValidationError(ValueError):
    """The selected P0-B scheduler-validation inputs are not safely bound."""


class P0BSchedulerValidationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + "p" + "0b" + "-scheduler-test-only-validation/v1"
    validation_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    readiness_revision: str = Field(min_length=1)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    candidate_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    dynamic_plan_id: str = Field(min_length=1)
    dynamic_plan_hash: str = Field(min_length=64, max_length=64)
    script_reference: str = Field(min_length=1)
    script_sha256: str = Field(min_length=64, max_length=64)
    target_passport_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    target_control_endpoint: str = Field(min_length=1)
    target_authenticated_user: str = Field(min_length=1)
    command: tuple[str, ...]
    status: str
    return_code: int | None = None
    stdout: str = ""
    stderr: str = ""
    identity_observations: dict[str, str] = Field(default_factory=dict)
    findings: tuple[str, ...] = ()
    validated_at: datetime
    submission_attempts: int = 0
    remote_writes_performed: bool = False
    application_executed: bool = False
    canonical_hash: str | None = None

    _sha = field_validator(
        "readiness_hash",
        "blueprint_hash",
        "dynamic_plan_hash",
        "script_sha256",
        "canonical_hash",
    )
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("P0-B scheduler evidence requires lowercase SHA-256 values")
        return value

    @field_validator("validated_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("scheduler validation timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


def independent_scheduler_validation_hash(value: P0BSchedulerValidationEvidence) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_independent_scheduler_validation_hash(value: P0BSchedulerValidationEvidence) -> None:
    if value.canonical_hash != independent_scheduler_validation_hash(value):
        raise P0BSchedulerValidationError("P0-B scheduler validation canonical hash mismatch")


def _safe_json(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise P0BSchedulerValidationError(f"required P0-B scheduler evidence is missing or unsafe: {path.name}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise P0BSchedulerValidationError(f"invalid P0-B scheduler evidence JSON: {path.name}") from exc
    if not isinstance(value, dict):
        raise P0BSchedulerValidationError(f"P0-B scheduler evidence must be an object: {path.name}")
    return value


def _revision(value: str) -> str:
    if re.fullmatch(r"[0-9]+", value) is None:
        raise P0BSchedulerValidationError("readiness revision must be numeric")
    return f"{int(value):03d}"


def _validation_id(value: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value) is None:
        raise P0BSchedulerValidationError("scheduler validation ID is unsafe")
    return value


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _scheduler_findings(stdout: str, stderr: str, *, passed: bool) -> tuple[str, ...]:
    findings = ["SBATCH_TEST_ONLY_ACCEPTED" if passed else "SBATCH_TEST_ONLY_FAILED"]
    output = f"{stdout}\n{stderr}"
    for label, pattern in (
        ("PARTITION", r"(?i)\bpartition(?:name)?\s*[:=]\s*([A-Za-z0-9_.-]+)"),
        ("NODE", r"(?i)\b(?:node|nodelist)\s*[:=]\s*([A-Za-z0-9_.-]+)"),
    ):
        match = re.search(pattern, output)
        if match:
            findings.append(f"{label}_OBSERVED:{match.group(1)}")
    return tuple(findings)


def _action_identity(action: ActionExecutionResult) -> str:
    return action.stdout.strip().splitlines()[0] if action.stdout.strip() else ""


def _load_context(
    run_path: Path,
    readiness_revision: str,
) -> tuple[P0BExecutionReadiness, DynamicWorkerExecutionPlan, str, dict[str, Any], dict[str, Any]]:
    revision = _revision(readiness_revision)
    readiness_path = run_path / f"independent-execution-readiness-{revision}.json"
    plan_path = run_path / f"independent-dynamic-plan-{revision}.json"
    script_path = run_path / f"independent-slurm-script-{revision}.sh"
    assignment_path = run_path / f"independent-assignment-manifest-{revision}.json"

    try:
        readiness = P0BExecutionReadiness.model_validate(_safe_json(readiness_path))
        assert_execution_readiness_hash(readiness)
    except Exception as exc:
        if isinstance(exc, P0BSchedulerValidationError):
            raise
        raise P0BSchedulerValidationError(f"invalid P0-B readiness revision {revision}: {exc}") from exc
    try:
        plan = DynamicWorkerExecutionPlan.model_validate(_safe_json(plan_path))
        if plan.canonical_hash != dynamic_worker_plan_hash(plan):
            raise P0BSchedulerValidationError("P0-B dynamic plan canonical hash mismatch")
    except P0BSchedulerValidationError:
        raise
    except Exception as exc:
        raise P0BSchedulerValidationError(f"invalid P0-B dynamic plan revision {revision}: {exc}") from exc
    if script_path.is_symlink() or not script_path.is_file():
        raise P0BSchedulerValidationError("P0-B Slurm script is missing or unsafe")
    script = script_path.read_text(encoding="utf-8")
    actual_script_hash = _sha256_file(script_path)
    if actual_script_hash != readiness.script_sha256:
        raise P0BSchedulerValidationError("P0-B script hash does not match readiness evidence")
    if readiness.dynamic_plan_hash != plan.canonical_hash:
        raise P0BSchedulerValidationError("P0-B readiness and dynamic-plan hashes differ")
    if plan.run_id != readiness.run_id or plan.candidate_id != readiness.candidate_id:
        raise P0BSchedulerValidationError("P0-B plan is not bound to readiness run or candidate")
    if plan.status is not ValidationStatus.PASS or readiness.plan_validation_status != ValidationStatus.PASS.value:
        raise P0BSchedulerValidationError("P0-B plan is not scheduler-valid")
    if plan.memory_allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED":
        if plan.memory_per_cpu_directive is not None or not plan.memory_policy_evidence:
            raise P0BSchedulerValidationError("P0-B implicit memory-policy binding is incomplete")
    elif not plan.memory_per_cpu_directive:
        raise P0BSchedulerValidationError("P0-B plan has no explicit CPU-derived memory directive")
    expected_plan_marker = f"# CORA_PLAN_SHA256={plan.canonical_hash}"
    if expected_plan_marker not in script:
        raise P0BSchedulerValidationError("P0-B script plan marker does not match dynamic-plan evidence")
    if plan.memory_allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED":
        if re.search(r"(?m)^#SBATCH --mem(?:=|-per-cpu=)", script):
            raise P0BSchedulerValidationError("P0-B MN5 GPP script contains a prohibited explicit memory directive")
    else:
        expected_memory = f"#SBATCH --mem-per-cpu={plan.memory_per_cpu_directive}"
        if script.count(expected_memory) != 1 or "#SBATCH --mem=" in script:
            raise P0BSchedulerValidationError("P0-B script memory directive does not match the validated plan")
    try:
        assignment = DynamicAssignmentManifest.model_validate(_safe_json(assignment_path))
        assignment_hash = assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment)
    except Exception as exc:
        raise P0BSchedulerValidationError("invalid P0-B assignment evidence") from exc
    if assignment.manifest_id != plan.assignment_manifest_id or assignment_hash != plan.assignment_manifest_sha256:
        raise P0BSchedulerValidationError("P0-B assignment evidence does not match the dynamic plan")
    expected_assignment_marker = f"# CORA_ASSIGNMENT_SHA256={assignment_hash}"
    if expected_assignment_marker not in script:
        raise P0BSchedulerValidationError("P0-B script assignment marker does not match assignment evidence")
    passport = _safe_json(run_path / "06-target-capability-passport.json")
    target_validation = _safe_json(run_path / "06-target-validation.json")
    return readiness, plan, script, passport, target_validation


def run_independent_scheduler_test_only(
    run_path: Path,
    *,
    readiness_revision: str,
    validation_id: str,
    config: MN5ProviderConfig,
    validated_at: datetime | None = None,
) -> P0BSchedulerValidationEvidence:
    validation_id = _validation_id(validation_id)
    revision = _revision(readiness_revision)
    readiness, plan, script, passport, target_validation = _load_context(run_path, revision)
    provider_metadata = passport.get("provider_metadata") or {}
    if (
        (provider_metadata.get("target_id") == "mn5" or str(passport.get("passport_id", "")).startswith("target:mn5:"))
        and target_validation.get("default_partition") == "gpp"
        and plan.memory_allocation_mode != "MN5_GPP_IMPLICIT_CPU_DERIVED"
    ):
        raise P0BSchedulerValidationError("MN5 GPP plan does not use the validated implicit memory policy")
    command = ("sbatch", "--test-only")
    target_passport_id = str(passport.get("passport_id", ""))
    target_id = str(target_validation.get("target_id", ""))
    expected_endpoint = str(target_validation.get("control_endpoint", ""))
    expected_user = str(target_validation.get("authenticated_user", ""))
    target_provider_identity = str((passport.get("provider_metadata") or {}).get("live_target_identity", ""))
    findings: list[str] = []
    if passport.get("verification_status") != "LIVE_READ_ONLY_VERIFIED":
        findings.append("TARGET_PASSPORT_NOT_LIVE_VERIFIED")
    if target_validation.get("status") != "PASS":
        findings.append("TARGET_VALIDATION_NOT_PASS")
    if not all((target_passport_id, target_id, expected_endpoint, expected_user)):
        findings.append("TARGET_IDENTITY_EVIDENCE_INCOMPLETE")
    if not target_provider_identity:
        findings.append("TARGET_PASSPORT_IDENTITY_INCOMPLETE")
    elif target_provider_identity != expected_endpoint:
        findings.append("TARGET_PASSPORT_IDENTITY_MISMATCH")
    if plan.account != target_validation.get("account"):
        findings.append("TARGET_ACCOUNT_MISMATCH")
    if plan.partition != target_validation.get("default_partition"):
        findings.append("TARGET_PARTITION_MISMATCH")
    if plan.qos != target_validation.get("default_qos"):
        findings.append("TARGET_QOS_MISMATCH")
    if config.host != expected_endpoint or config.user != expected_user:
        findings.append("TARGET_CONFIGURATION_MISMATCH")

    identity_observations = {
        "expected_control_endpoint": expected_endpoint,
        "expected_authenticated_user": expected_user,
        "configured_control_endpoint": config.host or "",
        "configured_authenticated_user": config.user or "",
    }
    stdout = ""
    stderr = ""
    return_code: int | None = None
    scheduler_passed = False
    if not findings:
        try:
            actions = MN5ExecutionActions(config)
            hostname_action, username_action = actions.observe_control_identity()
            observed_host = _action_identity(hostname_action)
            observed_user = _action_identity(username_action)
            identity_observations.update({
                "observed_control_hostname": observed_host,
                "observed_authenticated_user": observed_user,
            })
            if hostname_action.status is not ValidationStatus.PASS or observed_host != expected_endpoint:
                findings.append("TARGET_HOSTNAME_MISMATCH")
            if username_action.status is not ValidationStatus.PASS or observed_user != expected_user:
                findings.append("TARGET_USERNAME_MISMATCH")
            if not findings:
                action = actions.scheduler_test_only(script)
                stdout = action.stdout
                stderr = action.stderr
                return_code = action.return_code
                scheduler_passed = action.status is ValidationStatus.PASS and action.return_code == 0
                findings.extend(_scheduler_findings(stdout, stderr, passed=scheduler_passed))
        except Exception as exc:
            findings.append(f"SCHEDULER_VALIDATION_ERROR:{type(exc).__name__}")
            stderr = str(exc)
    status = "PASS" if scheduler_passed else "BLOCKED"
    evidence = P0BSchedulerValidationEvidence(
        validation_id=validation_id,
        run_id=readiness.run_id,
        readiness_revision=revision,
        readiness_id=readiness.readiness_id,
        readiness_hash=readiness.canonical_hash or "0" * 64,
        candidate_id=readiness.candidate_id,
        blueprint_hash=readiness.blueprint_hash,
        dynamic_plan_id=plan.plan_id,
        dynamic_plan_hash=plan.canonical_hash or "0" * 64,
        script_reference=f"independent-slurm-script-{revision}.sh",
        script_sha256=readiness.script_sha256 or "0" * 64,
        target_passport_id=target_passport_id,
        target_id=target_id,
        target_control_endpoint=expected_endpoint,
        target_authenticated_user=expected_user,
        command=command,
        status=status,
        return_code=return_code,
        stdout=stdout,
        stderr=stderr,
        identity_observations=identity_observations,
        findings=tuple(sorted(set(findings))),
        validated_at=validated_at or datetime.now(timezone.utc),
    )
    return evidence.model_copy(update={"canonical_hash": independent_scheduler_validation_hash(evidence)})


def write_independent_scheduler_validation(
    run_path: Path,
    evidence: P0BSchedulerValidationEvidence,
) -> Path:
    """Append one validation record using exclusive local creation."""

    assert_independent_scheduler_validation_hash(evidence)
    namespace = run_path / ("p" + "0b" + "-scheduler-validation")
    if namespace.is_symlink():
        raise P0BSchedulerValidationError("P0-B scheduler-validation namespace is a symlink")
    namespace.mkdir(mode=0o700, exist_ok=True)
    if not namespace.is_dir():
        raise P0BSchedulerValidationError("P0-B scheduler-validation namespace is not a directory")
    path = namespace / f"{evidence.validation_id}.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(evidence.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


__all__ = [
    "P0BSchedulerValidationError",
    "P0BSchedulerValidationEvidence",
    "assert_independent_scheduler_validation_hash",
    "independent_scheduler_validation_hash",
    "run_independent_scheduler_test_only",
    "write_independent_scheduler_validation",
]
