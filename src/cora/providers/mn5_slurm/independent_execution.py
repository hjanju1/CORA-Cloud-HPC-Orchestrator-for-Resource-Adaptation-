"""Governed execution adapter for deterministic independent-worker plans.

This module is intentionally a thin workload-family adapter.  It reuses the
existing MN5 action transport, the independent approval validator, the
dynamic assignment verifier, and the shared Slurm accounting helpers.  It
does not render a script or introduce a second submission protocol.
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
from cora.orchestration.dynamic import (
    DynamicAssignmentManifest,
    DynamicInputManifest,
    dynamic_assignment_manifest_hash,
    dynamic_input_manifest_hash,
    validate_dynamic_assignment_manifest,
    verify_dynamic_worker_results,
)

from .dynamic import DynamicWorkerExecutionPlan, dynamic_worker_plan_hash
from .execution import ActionExecutionResult, MN5ExecutionActions, SchedulerObservation, parse_job_id
from .independent_execution_governance import (
    IndependentExecutionGovernanceError,
    P0BExecutionApprovalRequest,
    P0BExecutionAuthorization,
    P0BExecutionAuthorizationResult,
    load_and_validate_independent_execution_authorization,
)
from .independent_output import (
    P0BOutputReadinessEvidence,
    P0BOutputVerificationEvidence,
    assert_independent_output_readiness_hash,
    assert_independent_output_verification_hash,
)
from .independent_readiness import (
    P0BFullExecutionReadiness,
    assert_full_execution_readiness_hash,
    P0BReadinessError,
)
from .independent_scheduler import (
    P0BSchedulerValidationEvidence,
    assert_independent_scheduler_validation_hash,
)
from .models import ValidationStatus
from .runtime_validation import (
    RuntimeValidationEvidence,
    RuntimeValidationRequest,
    _assert_canonical,
    _sacct_application_step_record,
    _sacct_job_record,
    _scontrol_job_fields,
    _runtime_script_directives,
    assert_runtime_request_hash,
)


_INDEPENDENT_NAMESPACE = "p" + "0b"
_SUBMIT_SCOPE = "SUBMIT_INDEPENDENT_EXECUTION"


class IndependentExecutionError(ValueError):
    """A governed independent execution action cannot proceed."""


class IndependentSubmissionEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + _INDEPENDENT_NAMESPACE + "-independent-submission/v1"
    attempt_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    approval_request_hash: str = Field(min_length=64, max_length=64)
    authorization_id: str = Field(min_length=1)
    assessment_id: str = Field(min_length=1)
    assessment_hash: str = Field(min_length=64, max_length=64)
    base_readiness_revision: str = Field(min_length=1)
    base_readiness_hash: str = Field(min_length=64, max_length=64)
    candidate_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    dynamic_plan_id: str = Field(min_length=1)
    dynamic_plan_hash: str = Field(min_length=64, max_length=64)
    assignment_manifest_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    target_passport_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    control_endpoint: str = Field(min_length=1)
    control_user: str = Field(min_length=1)
    command: tuple[str, ...] = ("sbatch",)
    status: str
    job_id: str | None = None
    target_identity_observed: str | None = None
    target_user_observed: str | None = None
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

    _sha = field_validator(
        "approval_request_hash",
        "assessment_hash",
        "base_readiness_hash",
        "blueprint_hash",
        "dynamic_plan_hash",
        "assignment_manifest_hash",
        "script_sha256",
        "canonical_hash",
    )
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("independent submission digests must be lowercase SHA-256 values")
        return value

    _utc = field_validator("started_at", "finished_at")
    @classmethod
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("independent submission timestamps must be timezone-aware")
        return value.astimezone(timezone.utc)


class IndependentSubmissionReconciliationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + _INDEPENDENT_NAMESPACE + "-submission-reconciliation/v1"
    reconciliation_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    original_attempt_id: str = Field(min_length=1)
    original_submission_hash: str = Field(min_length=64, max_length=64)
    original_submission_status: str
    candidate_job_ids: tuple[str, ...] = ()
    recovered_job_id: str | None = None
    status: str
    provenance_checks: dict[str, bool] = Field(default_factory=dict)
    scheduler_observation: dict[str, Any] = Field(default_factory=dict)
    limitations: tuple[str, ...] = ()
    created_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("request_hash", "original_submission_hash", "canonical_hash")
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("independent reconciliation digests must be lowercase SHA-256")
        return value

    _utc = field_validator("created_at")
    @classmethod
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("independent reconciliation timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


class IndependentCapacityVerification(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + _INDEPENDENT_NAMESPACE + "-allocation-capacity/v1"
    verification_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    authorization_id: str = Field(min_length=1)
    requested_nodes: int = Field(ge=1)
    requested_tasks: int = Field(ge=1)
    requested_tasks_per_node: int = Field(ge=1)
    requested_cpus_per_task: int = Field(ge=1)
    requested_cpus: int | None = None
    allocated_nodes: int | None = None
    allocated_tasks: int | None = None
    # Slurm job-level AllocCPUS is distinct from requested task CPUs and
    # application-step AllocCPUS, especially for full-node allocations.
    allocated_cpus: int | None = None
    application_allocated_cpus: int | None = None
    allocated_cpus_per_task: int | None = None
    node_list: str | None = None
    application_step_id: str | None = None
    application_step_tasks: int | None = None
    memory_policy: str
    requested_memory: str | None = None
    memory_observation: str
    worker_placement: dict[str, Any] = Field(default_factory=dict)
    status: str
    findings: tuple[str, ...] = ()
    scheduler_observation: dict[str, Any] = Field(default_factory=dict)
    observed_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("canonical_hash")
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("capacity evidence canonical hash must be lowercase SHA-256")
        return value

    _utc = field_validator("observed_at")
    @classmethod
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("capacity evidence timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


class IndependentExecutionStatusEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + _INDEPENDENT_NAMESPACE + "-execution-status/v1"
    status_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    authorization_id: str = Field(min_length=1)
    assessment_id: str = Field(min_length=1)
    assessment_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    scheduler_state: str = "UNKNOWN"
    exit_code: str | None = None
    node_list: str | None = None
    elapsed: str | None = None
    capacity: IndependentCapacityVerification
    scheduler_observation: dict[str, Any] = Field(default_factory=dict)
    findings: tuple[str, ...] = ()
    observed_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("assessment_hash", "script_sha256", "canonical_hash")
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("independent status digests must be lowercase SHA-256")
        return value

    _utc = field_validator("observed_at")
    @classmethod
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("independent status timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


class IndependentScientificResultEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + _INDEPENDENT_NAMESPACE + "-scientific-results/v1"
    verification_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    job_id: str = Field(min_length=1)
    approval_request_id: str = Field(min_length=1)
    authorization_id: str = Field(min_length=1)
    assessment_id: str = Field(min_length=1)
    assessment_hash: str = Field(min_length=64, max_length=64)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    dynamic_plan_hash: str = Field(min_length=64, max_length=64)
    assignment_manifest_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    capacity_verification_id: str = Field(min_length=1)
    capacity_verification_hash: str = Field(min_length=64, max_length=64)
    expected_item_count: int = Field(ge=1)
    observed_item_count: int = Field(ge=0)
    worker_count: int = Field(ge=1)
    successful_items: int = Field(ge=0)
    failed_items: int = Field(ge=0)
    model_id: str = Field(min_length=1)
    model_revision: str = Field(min_length=1)
    scientific_parameters: dict[str, Any] = Field(default_factory=dict)
    artifact_hashes: dict[str, str] = Field(default_factory=dict)
    worker_summaries: tuple[dict[str, Any], ...] = ()
    verification_status: str
    findings: tuple[str, ...] = ()
    observed_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator(
        "assessment_hash",
        "blueprint_hash",
        "dynamic_plan_hash",
        "assignment_manifest_hash",
        "script_sha256",
        "capacity_verification_hash",
        "canonical_hash",
    )
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("independent result digests must be lowercase SHA-256")
        return value

    _utc = field_validator("observed_at")
    @classmethod
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("independent result timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


def _hash(value: BaseModel) -> str:
    # JSON mode keeps nested scheduler timestamps canonical across an
    # append-only write/read cycle; Python mode would hash datetime objects
    # before persistence and strings after persistence.
    payload = value.model_dump(mode="json", exclude={"canonical_hash"})
    # These fields were added to allocation evidence after status revision
    # 001. Omit only absent values so historical records remain verifiable,
    # while populated values are bound in new revisions.
    compatibility_fields = {"requested_cpus", "application_allocated_cpus"}

    def strip_compatibility_none(item: Any) -> Any:
        if isinstance(item, dict):
            return {
                key: strip_compatibility_none(child)
                for key, child in item.items()
                if not (key in compatibility_fields and child is None)
            }
        if isinstance(item, list):
            return [strip_compatibility_none(child) for child in item]
        return item

    return sha256_digest(strip_compatibility_none(payload))


def _with_hash(value: BaseModel) -> Any:
    return value.model_copy(update={"canonical_hash": _hash(value)})


def _assert_hash(value: BaseModel, label: str) -> None:
    if getattr(value, "canonical_hash", None) != _hash(value):
        raise IndependentExecutionError(f"{label} canonical hash mismatch")


def independent_submission_hash(value: IndependentSubmissionEvidence) -> str:
    return _hash(value)


def independent_reconciliation_hash(value: IndependentSubmissionReconciliationEvidence) -> str:
    return _hash(value)


def independent_capacity_hash(value: IndependentCapacityVerification) -> str:
    return _hash(value)


def independent_status_hash(value: IndependentExecutionStatusEvidence) -> str:
    return _hash(value)


def independent_scientific_result_hash(value: IndependentScientificResultEvidence) -> str:
    return _hash(value)


def assert_independent_submission_hash(value: IndependentSubmissionEvidence) -> None:
    _assert_hash(value, "independent submission")


def assert_independent_reconciliation_hash(value: IndependentSubmissionReconciliationEvidence) -> None:
    _assert_hash(value, "independent submission reconciliation")


def assert_independent_capacity_hash(value: IndependentCapacityVerification) -> None:
    _assert_hash(value, "independent capacity")


def assert_independent_status_hash(value: IndependentExecutionStatusEvidence) -> None:
    _assert_hash(value, "independent execution status")


def assert_independent_scientific_result_hash(value: IndependentScientificResultEvidence) -> None:
    _assert_hash(value, "independent scientific result")


def _safe_id(value: str, label: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) is None:
        raise IndependentExecutionError(f"unsafe {label}")
    return value


def _scontrol_allocation_fields(stdout: str) -> dict[str, str]:
    """Parse ordinary and Slurm-specific allocation fields safely."""

    fields = _scontrol_job_fields(stdout)
    cpu_task = re.search(r"(?:CPUs/Task|CPUsPerTask)=([0-9]+)", stdout)
    if cpu_task:
        fields["CPUsPerTask"] = cpu_task.group(1)
    tasks_per_node = re.search(r"NtasksPerN:B:S:C=([^\s]+)", stdout)
    if tasks_per_node:
        fields["NtasksPerN:B:S:C"] = tasks_per_node.group(1)
    oversubscribe = re.search(r"OverSubscribe=([^\s]+)", stdout)
    if oversubscribe:
        fields["OverSubscribe"] = oversubscribe.group(1)
    return fields


def _tres_value(value: str | None, key: str) -> str | None:
    """Return one typed Slurm TRES component without relying on ordering.

    Slurm emits TRES values in more than one shape, for example
    ``cpu=140,mem=280000M,node=2`` and
    ``billing=140,cpu=140,mem=280000M,node=2``.  Some callers also pass the
    complete ``ReqTRES=...`` or ``AllocTRES=...`` token.  Ambiguous or
    malformed values are treated as unavailable so capacity verification
    remains fail-closed.
    """

    if not value:
        return None
    text = value.strip()
    for prefix in ("ReqTRES=", "AllocTRES="):
        if text.startswith(prefix):
            text = text[len(prefix):]
            break
    if not text:
        return None
    components: dict[str, str] = {}
    for component in text.split(","):
        name, separator, component_value = component.partition("=")
        if (
            not separator
            or re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name) is None
            or not component_value
            or "=" in component_value
        ):
            return None
        if name in components:
            return None
        components[name] = component_value
    return components.get(key)


def _safe_json(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise IndependentExecutionError(f"missing or unsafe evidence: {path}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise IndependentExecutionError(f"invalid evidence JSON: {path}") from exc
    if not isinstance(value, dict):
        raise IndependentExecutionError(f"evidence is not an object: {path}")
    return value


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_first(root: Path, pattern: str, model: type[BaseModel], identifier: str, value: str) -> BaseModel:
    matches: list[BaseModel] = []
    for path in sorted(root.glob(pattern)):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            candidate = model.model_validate(_safe_json(path))
        except Exception:
            continue
        if getattr(candidate, identifier, None) == value:
            matches.append(candidate)
    if len(matches) != 1:
        raise IndependentExecutionError(f"expected one {identifier} evidence record, found {len(matches)}")
    return matches[0]


def _load_runtime_evidence(root: Path, request_id: str, verification_id: str) -> tuple[RuntimeValidationRequest, RuntimeValidationEvidence]:
    runtime_root = root / "runtime-validation"
    request_path = None
    for path in sorted(runtime_root.glob("*/request.json")):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            candidate = RuntimeValidationRequest.model_validate(_safe_json(path))
            if candidate.request_id == request_id:
                request_path = path
                runtime_request = candidate
                break
        except Exception:
            continue
    if request_path is None:
        raise IndependentExecutionError("runtime validation request evidence is missing")
    assert_runtime_request_hash(runtime_request)
    candidates = []
    for path in sorted(request_path.parent.glob("*.json")):
        if path.name == "request.json" or path.is_symlink() or not path.is_file():
            continue
        try:
            candidate = RuntimeValidationEvidence.model_validate(_safe_json(path))
        except Exception:
            continue
        if candidate.verification_id == verification_id:
            candidates.append(candidate)
    if len(candidates) != 1:
        raise IndependentExecutionError("runtime validation verification evidence is missing or ambiguous")
    runtime = candidates[0]
    # Runtime-validation records predate this adapter and use the shared
    # runtime_validation canonicalizer (Python-mode serialization).  Validate
    # them with that producer's canonicalizer; using this adapter's JSON-mode
    # hash would incorrectly reject otherwise intact historical evidence.
    try:
        _assert_canonical(runtime, "runtime validation evidence")
    except Exception as exc:
        raise IndependentExecutionError(str(exc)) from exc
    if runtime.request_id != runtime_request.request_id or runtime.request_hash != runtime_request.canonical_hash:
        raise IndependentExecutionError("runtime validation evidence is not bound to its request")
    if runtime.overall_status != "PASS":
        raise IndependentExecutionError("runtime validation evidence is not PASS")
    return runtime_request, runtime


def load_independent_execution_context(
    run_path: Path,
    request_id: str,
) -> tuple[
    P0BExecutionApprovalRequest,
    P0BExecutionAuthorization,
    P0BExecutionAuthorizationResult,
    P0BFullExecutionReadiness,
    DynamicWorkerExecutionPlan,
    DynamicInputManifest,
    DynamicAssignmentManifest,
    P0BSchedulerValidationEvidence,
    P0BOutputReadinessEvidence,
    P0BOutputVerificationEvidence,
    str,
]:
    """Load and revalidate every immutable binding required for execution."""

    try:
        request, authorization, authorization_result = load_and_validate_independent_execution_authorization(
            run_path, request_id
        )
    except FileNotFoundError as exc:
        raise IndependentExecutionError("authorization evidence is missing") from exc
    except (IndependentExecutionGovernanceError, OSError, ValueError) as exc:
        raise IndependentExecutionError(str(exc)) from exc
    assessment_path = run_path / (_INDEPENDENT_NAMESPACE + "-full-execution-readiness") / f"{request.assessment_id}.json"
    assessment = P0BFullExecutionReadiness.model_validate(_safe_json(assessment_path))
    assert_full_execution_readiness_hash(assessment)
    if assessment.canonical_hash != request.assessment_hash or assessment.run_id != run_path.name:
        raise IndependentExecutionError("approval assessment binding is stale")
    base_path = run_path / f"independent-execution-readiness-{int(request.base_readiness_revision):03d}.json"
    base = _safe_json(base_path)
    from .independent_readiness import P0BExecutionReadiness, assert_execution_readiness_hash
    base_readiness = P0BExecutionReadiness.model_validate(base)
    assert_execution_readiness_hash(base_readiness)
    if base_readiness.canonical_hash != request.base_readiness_hash:
        raise IndependentExecutionError("base readiness binding is stale")
    plan = DynamicWorkerExecutionPlan.model_validate(_safe_json(run_path / f"independent-dynamic-plan-{int(request.base_readiness_revision):03d}.json"))
    if dynamic_worker_plan_hash(plan) != plan.canonical_hash:
        raise IndependentExecutionError("dynamic plan canonical hash mismatch")
    if plan.canonical_hash != request.dynamic_plan_hash or plan.plan_id != request.dynamic_plan_id:
        raise IndependentExecutionError("dynamic plan binding mismatch")
    input_manifest = DynamicInputManifest.model_validate(_safe_json(run_path / f"independent-input-manifest-{int(request.base_readiness_revision):03d}.json"))
    if dynamic_input_manifest_hash(input_manifest) != input_manifest.canonical_hash:
        raise IndependentExecutionError("input manifest canonical hash mismatch")
    assignment = DynamicAssignmentManifest.model_validate(_safe_json(run_path / f"independent-assignment-manifest-{int(request.base_readiness_revision):03d}.json"))
    validate_dynamic_assignment_manifest(input_manifest, assignment)
    assignment_hash = dynamic_assignment_manifest_hash(assignment)
    if assignment_hash != assignment.canonical_hash or assignment_hash != request.resources.get("assignment_manifest_hash", assignment_hash):
        # The approval request predates the optional resource field; the direct
        # request binding below remains authoritative in that case.
        if assignment_hash != assessment.assignment.get("manifest_hash"):
            raise IndependentExecutionError("assignment manifest binding mismatch")
    if assignment_hash != request.dynamic_plan_hash and assignment_hash != plan.assignment_manifest_sha256:
        raise IndependentExecutionError("assignment manifest does not match the dynamic plan")
    script_path = run_path / f"independent-slurm-script-{int(request.base_readiness_revision):03d}.sh"
    if script_path.is_symlink() or not script_path.is_file():
        raise IndependentExecutionError("independent Slurm script is missing or unsafe")
    script = script_path.read_text(encoding="utf-8")
    if _file_sha256(script_path) != request.script_sha256 or _file_sha256(script_path) != assessment.script_sha256:
        raise IndependentExecutionError("independent Slurm script hash mismatch")
    scheduler_path = run_path / (_INDEPENDENT_NAMESPACE + "-scheduler-validation") / f"{request.scheduler_validation_id}.json"
    scheduler = P0BSchedulerValidationEvidence.model_validate(_safe_json(scheduler_path))
    assert_independent_scheduler_validation_hash(scheduler)
    if (
        scheduler.status != "PASS"
        or scheduler.return_code != 0
        or scheduler.submission_attempts != 0
        or scheduler.remote_writes_performed
        or scheduler.application_executed
        or scheduler.canonical_hash != request.scheduler_validation_hash
        or scheduler.script_sha256 != request.script_sha256
    ):
        raise IndependentExecutionError("scheduler validation is stale or invalid")
    output_root = run_path / (_INDEPENDENT_NAMESPACE + "-output-preparation")
    output_readiness = _load_first(output_root, "*/readiness/*.json", P0BOutputReadinessEvidence, "assessment_id", request.output_readiness_id)
    assert_independent_output_readiness_hash(output_readiness)
    if output_readiness.canonical_hash != request.output_readiness_hash or output_readiness.output_directory_readiness != "VERIFIED" or output_readiness.scheduler_eligibility != "PASS":
        raise IndependentExecutionError("output readiness is stale or invalid")
    output_verification = _load_first(output_root, "*/attempts/*/verification.json", P0BOutputVerificationEvidence, "verification_id", output_readiness.output_verification_id)
    assert_independent_output_verification_hash(output_verification)
    if output_verification.status != "PASS" or output_verification.canonical_hash != output_readiness.output_verification_hash:
        raise IndependentExecutionError("output preparation verification is stale or invalid")
    runtime_request, runtime = _load_runtime_evidence(root=run_path, request_id=request.runtime_request_id, verification_id=request.runtime_verification_id)
    if runtime_request.canonical_hash != request.runtime_request_hash:
        raise IndependentExecutionError("runtime request binding mismatch")
    if runtime.canonical_hash != request.runtime_verification_hash:
        raise IndependentExecutionError("runtime verification binding mismatch")
    passport = _safe_json(run_path / "06-target-capability-passport.json")
    target = _safe_json(run_path / "06-target-validation.json")
    if (
        passport.get("passport_id") != request.target_passport_id
        or target.get("target_id") != request.target_id
        or target.get("control_endpoint") != request.target_endpoint
        or target.get("authenticated_user") != request.target_user
        or target.get("account") != request.account
        or target.get("default_partition") != request.partition
        or target.get("default_qos") != request.qos
    ):
        raise IndependentExecutionError("target identity or resource binding mismatch")
    return (
        request,
        authorization,
        authorization_result,
        assessment,
        plan,
        input_manifest,
        assignment,
        scheduler,
        output_readiness,
        output_verification,
        script,
    )


def _submission_value(
    context: tuple[Any, ...],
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
) -> IndependentSubmissionEvidence:
    request, authorization, _result, assessment, plan, _input, assignment, _scheduler, _output, _output_verification, _script = context
    return _with_hash(IndependentSubmissionEvidence(
        attempt_id=attempt_id,
        run_id=request.run_id,
        approval_request_id=request.request_id,
        approval_request_hash=request.canonical_hash or "0" * 64,
        authorization_id=authorization.authorization_id,
        assessment_id=assessment.assessment_id,
        assessment_hash=assessment.canonical_hash or "0" * 64,
        base_readiness_revision=request.base_readiness_revision,
        base_readiness_hash=request.base_readiness_hash,
        candidate_id=request.candidate_id,
        blueprint_hash=request.blueprint_hash,
        dynamic_plan_id=request.dynamic_plan_id,
        dynamic_plan_hash=request.dynamic_plan_hash,
        assignment_manifest_hash=assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment),
        script_sha256=request.script_sha256,
        target_passport_id=request.target_passport_id,
        target_id=request.target_id,
        control_endpoint=request.target_endpoint,
        control_user=request.target_user,
        status=status,
        job_id=job_id,
        target_identity_observed=target_identity_observed,
        target_user_observed=target_user_observed,
        return_code=return_code,
        stdout=stdout,
        stderr=stderr,
        failure_reasons=tuple(sorted(set(failures))),
        started_at=started_at,
        finished_at=finished_at,
        submission_attempts=submission_attempts,
        remote_mutation_performed=remote_mutation_performed,
    ))


def _submission_root(run_path: Path) -> Path:
    return run_path / (_INDEPENDENT_NAMESPACE + "-execution")


def load_independent_submission(path: Path) -> IndependentSubmissionEvidence:
    value = IndependentSubmissionEvidence.model_validate(_safe_json(path))
    assert_independent_submission_hash(value)
    if value.job_id is not None and re.fullmatch(r"[0-9]+", value.job_id) is None:
        raise IndependentExecutionError("invalid independent Slurm job ID")
    return value


def latest_independent_submission(run_path: Path) -> tuple[Path, IndependentSubmissionEvidence] | None:
    paths = sorted(_submission_root(run_path).glob("*/submission.json"))
    recovered_paths = sorted(_submission_root(run_path).glob("*/reconciliations/*/recovered-submission.json"))
    paths.extend(recovered_paths)
    if not paths:
        return None
    values = [(path, load_independent_submission(path)) for path in paths]
    # A recovered submission intentionally retains the original start time so
    # provenance remains visible.  Prefer the append-only recovered record on
    # an equal timestamp; otherwise status and verification would keep reading
    # the original UNKNOWN record after a successful reconciliation.
    return max(
        values,
        key=lambda item: (
            item[1].started_at,
            1 if item[0].name == "recovered-submission.json" else 0,
        ),
    )


def _reusable_historical_scontrol(
    run_path: Path,
    context: tuple[Any, ...],
    submission: IndependentSubmissionEvidence,
) -> dict[str, str] | None:
    """Find one authenticated prior allocation observation for this job.

    Completed Slurm jobs may disappear from ``scontrol`` while their immutable
    CORA observation remains available.  Reuse is deliberately narrow: every
    run, approval, assessment, script, submission attempt, job, and resource
    binding must match, the prior status and nested capacity hashes must be
    valid, and the captured ``scontrol`` record must independently contain the
    current contract.  Conflicting applicable records fail closed.
    """

    request, authorization, _result, assessment, plan, _input, _assignment, _scheduler, _output, _output_verification, _script = context
    if submission.job_id is None:
        return None
    candidates: list[dict[str, str]] = []
    status_paths = sorted(_submission_root(run_path).glob("*/status/*.json"))
    for path in status_paths:
        try:
            prior = IndependentExecutionStatusEvidence.model_validate(_safe_json(path))
            assert_independent_status_hash(prior)
            assert_independent_capacity_hash(prior.capacity)
        except Exception:
            continue
        if not (
            prior.run_id == request.run_id
            and prior.job_id == submission.job_id
            and prior.attempt_id == submission.attempt_id
            and prior.approval_request_id == request.request_id
            and prior.authorization_id == authorization.authorization_id
            and prior.assessment_id == assessment.assessment_id
            and prior.assessment_hash == assessment.canonical_hash
            and prior.script_sha256 == request.script_sha256
        ):
            continue
        capacity = prior.capacity
        if not (
            capacity.run_id == request.run_id
            and capacity.job_id == submission.job_id
            and capacity.approval_request_id == request.request_id
            and capacity.authorization_id == authorization.authorization_id
            and capacity.requested_nodes == int(plan.nodes or 0)
            and capacity.requested_tasks == int(plan.tasks or 0)
            and capacity.requested_tasks_per_node == int(plan.tasks_per_node or 0)
            and capacity.requested_cpus_per_task == int(plan.cpus_per_task or 0)
        ):
            continue
        raw = prior.scheduler_observation.get("scontrol")
        if not isinstance(raw, dict) or raw.get("status") != "PASS" or raw.get("return_code") != 0:
            continue
        stdout = raw.get("stdout")
        if not isinstance(stdout, str) or not stdout.strip():
            continue
        fields = _scontrol_allocation_fields(stdout)
        if fields.get("JobId") != submission.job_id:
            continue
        if fields.get("NumNodes") != str(plan.nodes or 0) or fields.get("NumTasks") != str(plan.tasks or 0):
            continue
        if fields.get("CPUsPerTask") != str(plan.cpus_per_task or 0):
            continue
        observed_tasks_per_node = fields.get("NtasksPerN:B:S:C", "").split(":", 1)[0]
        if observed_tasks_per_node != str(plan.tasks_per_node or 0):
            continue
        if _tres_value(fields.get("ReqTRES"), "cpu") != str(int(plan.tasks or 0) * int(plan.cpus_per_task or 0)):
            continue
        if _tres_value(fields.get("ReqTRES"), "node") != str(plan.nodes or 0):
            continue
        if capacity.allocated_nodes is not None and fields.get("NumNodes") != str(capacity.allocated_nodes):
            continue
        if capacity.allocated_cpus is not None and _tres_value(fields.get("AllocTRES"), "cpu") != str(capacity.allocated_cpus):
            continue
        candidates.append({
            "status_id": prior.status_id,
            "status_hash": prior.canonical_hash or "",
            "stdout": stdout,
        })
    if not candidates:
        return None
    unique_payloads = {(item["status_hash"], item["stdout"]) for item in candidates}
    if len(unique_payloads) != 1:
        raise IndependentExecutionError("conflicting applicable historical allocation observations")
    return candidates[0]


def _original_independent_submission(run_path: Path) -> tuple[Path, IndependentSubmissionEvidence] | None:
    paths = sorted(_submission_root(run_path).glob("*/submission.json"))
    if not paths:
        return None
    values = [(path, load_independent_submission(path)) for path in paths]
    return max(values, key=lambda item: item[1].started_at)


def write_independent_reconciliation(
    run_path: Path,
    reconciliation: IndependentSubmissionReconciliationEvidence,
    recovered: IndependentSubmissionEvidence | None = None,
) -> tuple[Path, Path | None]:
    assert_independent_reconciliation_hash(reconciliation)
    directory = _submission_root(run_path) / _safe_id(reconciliation.original_attempt_id, "submission attempt ID") / "reconciliations" / _safe_id(reconciliation.reconciliation_id, "reconciliation ID")
    if directory.exists() or directory.is_symlink():
        raise IndependentExecutionError("independent reconciliation already exists")
    directory.mkdir(mode=0o700, parents=True)
    reconciliation_path = directory / "reconciliation.json"
    with reconciliation_path.open("x", encoding="utf-8") as handle:
        json.dump(reconciliation.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    reconciliation_path.chmod(0o600)
    recovered_path = None
    if recovered is not None:
        assert_independent_submission_hash(recovered)
        recovered_path = directory / "recovered-submission.json"
        with recovered_path.open("x", encoding="utf-8") as handle:
            json.dump(recovered.model_dump(mode="json"), handle, indent=2, sort_keys=True)
            handle.write("\n")
        recovered_path.chmod(0o600)
    return reconciliation_path, recovered_path


def reconcile_independent_submission(
    run_path: Path,
    *,
    request_id: str,
    reconciliation_id: str,
    recovered_job_id: str | None = None,
    candidate_job_ids: tuple[str, ...] = (),
    config: Any,
    actions: MN5ExecutionActions | None = None,
    created_at: datetime | None = None,
) -> tuple[IndependentSubmissionReconciliationEvidence, IndependentSubmissionEvidence | None]:
    """Reconcile one UNKNOWN submission using read-only Slurm evidence."""

    context = load_independent_execution_context(run_path, request_id)
    request, authorization, _result, _assessment, plan, _input, _assignment, _scheduler, _output, _output_verification, script = context
    original_item = _original_independent_submission(run_path)
    if original_item is None:
        raise IndependentExecutionError("independent submission evidence is missing")
    _original_path, original = original_item
    if original.status != "UNKNOWN":
        raise IndependentExecutionError("independent reconciliation is only allowed for UNKNOWN submissions")
    values = list(candidate_job_ids)
    if recovered_job_id is not None:
        values.append(recovered_job_id)
    candidates = tuple(dict.fromkeys(values))
    if any(re.fullmatch(r"[0-9]+", value) is None for value in candidates):
        raise IndependentExecutionError("invalid candidate Slurm job ID")
    observations: dict[str, Any] = {}
    if len(candidates) != 1:
        status = "NOT_FOUND" if not candidates else "AMBIGUOUS"
        limitations = ("one operator-selected Slurm job is required for provenance reconciliation",)
        value = IndependentSubmissionReconciliationEvidence(
            reconciliation_id=_safe_id(reconciliation_id, "reconciliation ID"), run_id=request.run_id,
            approval_request_id=request.request_id, request_hash=request.canonical_hash or "0" * 64,
            original_attempt_id=original.attempt_id, original_submission_hash=original.canonical_hash or "0" * 64,
            original_submission_status=original.status, candidate_job_ids=candidates, status=status,
            limitations=limitations, created_at=created_at or datetime.now(timezone.utc),
        )
        return value.model_copy(update={"canonical_hash": independent_reconciliation_hash(value)}), None
    runner = actions or MN5ExecutionActions(config)
    job_id = candidates[0]
    observation = runner.observe_job(job_id)
    historical_action, step_action = runner.historical_accounting(job_id) if hasattr(runner, "historical_accounting") else (None, None)
    historical = _sacct_job_record(historical_action.stdout, job_id) if historical_action and historical_action.return_code == 0 else None
    application_step = _sacct_application_step_record(step_action.stdout, job_id) if step_action and step_action.return_code == 0 else None
    observations["scheduler"] = observation.model_dump(mode="json")
    if historical_action:
        observations["historical_accounting"] = historical_action.model_dump(mode="json")
    if step_action:
        observations["application_steps"] = step_action.model_dump(mode="json")
    directives = _runtime_script_directives(script)
    checks = {
        "exact_job_record": historical is not None,
        "job_name": bool(historical) and historical.get("job_name") == directives.get("job-name", ""),
        "authenticated_user": bool(historical) and historical.get("user") == request.target_user,
        "account": bool(historical) and historical.get("account") == request.account,
        "partition": bool(historical) and historical.get("partition") == request.partition,
        "qos": bool(historical) and historical.get("qos") == request.qos,
        "node_allocation_present": bool((historical or {}).get("node_list")),
        "application_step_present": application_step is not None,
        "application_tasks": bool(application_step) and application_step.get("tasks") == str(plan.tasks),
        "script_memory_policy": plan.memory_allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED" and not any(key in directives for key in ("mem", "mem-per-cpu", "mem-per-gpu")),
    }
    state = (historical or {}).get("state", "")
    exit_code = (historical or {}).get("exit_code", "")
    checks["completed_zero_exit"] = state.startswith("COMPLETED") and exit_code in {"0", "0:0"}
    status = "RECONCILED" if all(checks.values()) else "PROVENANCE_MISMATCH"
    limitations = ("Slurm accounting cannot independently reconstruct the submitted stdin script bytes",)
    value = IndependentSubmissionReconciliationEvidence(
        reconciliation_id=_safe_id(reconciliation_id, "reconciliation ID"), run_id=request.run_id,
        approval_request_id=request.request_id, request_hash=request.canonical_hash or "0" * 64,
        original_attempt_id=original.attempt_id, original_submission_hash=original.canonical_hash or "0" * 64,
        original_submission_status=original.status, candidate_job_ids=candidates, recovered_job_id=job_id,
        status=status, provenance_checks=checks, scheduler_observation=observations,
        limitations=limitations, created_at=created_at or datetime.now(timezone.utc),
    )
    value = value.model_copy(update={"canonical_hash": independent_reconciliation_hash(value)})
    if status != "RECONCILED":
        return value, None
    recovered = original.model_copy(update={
        "status": "RECONCILED", "job_id": job_id, "return_code": 0,
        "failure_reasons": (), "finished_at": created_at or datetime.now(timezone.utc),
        "canonical_hash": None,
    })
    recovered = recovered.model_copy(update={"canonical_hash": independent_submission_hash(recovered)})
    return value, recovered


def independent_submission_allows_new_attempt(value: IndependentSubmissionEvidence) -> bool:
    return (
        value.status == "BLOCKED"
        and value.job_id is None
        and value.submission_attempts == 0
        and not value.remote_mutation_performed
        and not value.application_executed
        and value.kubernetes_mutations == 0
    )


def write_independent_submission(run_path: Path, evidence: IndependentSubmissionEvidence) -> Path:
    assert_independent_submission_hash(evidence)
    directory = _submission_root(run_path) / _safe_id(evidence.attempt_id, "submission attempt ID")
    if directory.exists() or directory.is_symlink():
        raise IndependentExecutionError("independent submission attempt already exists")
    directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory.mkdir(mode=0o700)
    path = directory / "submission.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(evidence.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def submit_independent_execution(
    run_path: Path,
    *,
    request_id: str,
    attempt_id: str,
    config: Any,
    actions: MN5ExecutionActions | None = None,
    started_at: datetime | None = None,
) -> IndependentSubmissionEvidence:
    """Submit exactly the bound independent script after all gates revalidate."""

    attempt_id = _safe_id(attempt_id, "submission attempt ID")
    started = started_at or datetime.now(timezone.utc)
    existing = latest_independent_submission(run_path)
    if existing is not None and not independent_submission_allows_new_attempt(existing[1]):
        raise IndependentExecutionError("existing independent submission requires reconciliation")
    context = load_independent_execution_context(run_path, request_id)
    request, authorization, authorization_result, _assessment, _plan, _input, _assignment, _scheduler, _output, _output_verification, script = context
    if authorization_result.status != "AUTHORIZED" or authorization.action_scope != (_SUBMIT_SCOPE,):
        raise IndependentExecutionError("independent execution authorization is not effective")
    if config.host != request.target_endpoint or config.user != request.target_user:
        return _submission_value(context, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=("TARGET_CONFIGURATION_MISMATCH",))
    runner = actions or MN5ExecutionActions(config)
    try:
        hostname, username = runner.observe_control_identity()
    except Exception as exc:
        # Identity verification is a pre-submission gate.  A failure here is
        # known not to have invoked sbatch, so it must not be recorded as an
        # UNKNOWN remote mutation or force reconciliation.
        return _submission_value(
            context,
            attempt_id=attempt_id,
            status="BLOCKED",
            started_at=started,
            finished_at=datetime.now(timezone.utc),
            stderr=str(exc),
            failures=("TARGET_IDENTITY_OBSERVATION_FAILED", type(exc).__name__),
            submission_attempts=0,
            remote_mutation_performed=False,
        )
    try:
        observed_host = hostname.stdout.strip()
        observed_user = username.stdout.strip()
        if hostname.return_code != 0 or username.return_code != 0:
            return _submission_value(context, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=("TARGET_IDENTITY_OBSERVATION_FAILED",), target_identity_observed=hostname.stdout.strip(), target_user_observed=username.stdout.strip())
        if observed_host != request.target_endpoint or observed_user != request.target_user:
            finding = "TARGET_HOSTNAME_MISMATCH" if observed_host != request.target_endpoint else "TARGET_USERNAME_MISMATCH"
            return _submission_value(context, attempt_id=attempt_id, status="BLOCKED", started_at=started, finished_at=datetime.now(timezone.utc), failures=(finding,), target_identity_observed=observed_host, target_user_observed=observed_user)
        action = runner.submit_script(script)
        if action.return_code != 0:
            return _submission_value(context, attempt_id=attempt_id, status="REJECTED", started_at=started, finished_at=action.finished_at, return_code=action.return_code, stdout=action.stdout, stderr=action.stderr, failures=("SBATCH_REJECTED",), target_identity_observed=observed_host, target_user_observed=observed_user, submission_attempts=1, remote_mutation_performed=True)
        try:
            job_id = parse_job_id(action.stdout)
        except ValueError:
            return _submission_value(context, attempt_id=attempt_id, status="UNKNOWN", started_at=started, finished_at=action.finished_at, return_code=action.return_code, stdout=action.stdout, stderr=action.stderr, failures=("SUBMISSION_OUTCOME_UNCERTAIN", "JOB_ID_NOT_PARSED"), target_identity_observed=observed_host, target_user_observed=observed_user, submission_attempts=1, remote_mutation_performed=True)
        return _submission_value(context, attempt_id=attempt_id, status="SUBMITTED", started_at=started, finished_at=action.finished_at, job_id=job_id, return_code=action.return_code, stdout=action.stdout, stderr=action.stderr, target_identity_observed=observed_host, target_user_observed=observed_user, submission_attempts=1, remote_mutation_performed=True)
    except Exception as exc:
        # Once submission dispatch has started, the transport cannot prove
        # whether Slurm accepted the job.  Preserve UNKNOWN and require
        # read-only reconciliation rather than attempting a duplicate.
        return _submission_value(context, attempt_id=attempt_id, status="UNKNOWN", started_at=started, finished_at=datetime.now(timezone.utc), stderr=str(exc), failures=("SUBMISSION_OUTCOME_UNCERTAIN", type(exc).__name__), submission_attempts=1, remote_mutation_performed=True)


def _capacity_from_observation(
    context: tuple[Any, ...],
    submission: IndependentSubmissionEvidence,
    observation: SchedulerObservation,
    *,
    verification_id: str,
    observed_at: datetime | None = None,
    scontrol_stdout: str | None = None,
    scontrol_source: str = "live",
    historical_scontrol: dict[str, str] | None = None,
) -> IndependentCapacityVerification:
    request, authorization, _result, _assessment, plan, _input, _assignment, _scheduler, _output, _output_verification, _script = context
    findings: list[str] = []
    historical_action = None
    step_action = None
    historical: dict[str, str] | None = None
    application_step: dict[str, str] | None = None
    runner = None
    # The caller attaches the read-only accounting records to the observation
    # when the provider supports them.  This keeps test doubles and older
    # providers compatible without inventing allocation facts.
    extra = getattr(observation, "__dict__", {})
    historical = extra.get("_historical")
    application_step = extra.get("_application_step")
    scheduler_dump = observation.model_dump(mode="json")
    scontrol = _scontrol_allocation_fields(
        observation.scontrol.stdout if scontrol_stdout is None else scontrol_stdout
    )
    if historical is None:
        for line in observation.sacct.stdout.splitlines():
            if line.strip().startswith(submission.job_id or ""):
                fields = line.strip().split("|")
                if len(fields) >= 15:
                    historical = _sacct_job_record(observation.sacct.stdout, submission.job_id or "")
                    break
    allocated_nodes_text = (historical or {}).get("nodes") or scontrol.get("NumNodes")
    allocated_tasks_text = (application_step or {}).get("tasks") or (historical or {}).get("tasks") or scontrol.get("NumTasks")
    requested_cpus_text = (historical or {}).get("requested_cpus")
    allocated_cpus_text = (historical or {}).get("allocated_cpus") or scontrol.get("NumCPUs")
    application_allocated_cpus_text = (application_step or {}).get("allocated_cpus")
    allocated_cpus_per_task_text = scontrol.get("CPUsPerTask")
    node_list = (historical or {}).get("node_list") or scontrol.get("NodeList")
    if not allocated_nodes_text:
        findings.append("ALLOCATED_NODE_COUNT_UNAVAILABLE")
    if not allocated_tasks_text:
        findings.append("APPLICATION_TASK_COUNT_UNAVAILABLE")
    if not allocated_cpus_text:
        findings.append("ALLOCATED_CPU_COUNT_UNAVAILABLE")
    if not requested_cpus_text:
        findings.append("REQUESTED_CPU_COUNT_UNAVAILABLE")
    if not application_allocated_cpus_text:
        findings.append("APPLICATION_STEP_CPU_COUNT_UNAVAILABLE")
    allocated_nodes = int(allocated_nodes_text) if allocated_nodes_text and str(allocated_nodes_text).isdigit() else None
    allocated_tasks = int(allocated_tasks_text) if allocated_tasks_text and str(allocated_tasks_text).isdigit() else None
    requested_cpus = int(requested_cpus_text) if requested_cpus_text and str(requested_cpus_text).isdigit() else None
    allocated_cpus = int(allocated_cpus_text) if allocated_cpus_text and str(allocated_cpus_text).isdigit() else None
    application_allocated_cpus = int(application_allocated_cpus_text) if application_allocated_cpus_text and str(application_allocated_cpus_text).isdigit() else None
    allocated_cpus_per_task = int(allocated_cpus_per_task_text) if allocated_cpus_per_task_text and str(allocated_cpus_per_task_text).isdigit() else None
    if allocated_cpus_per_task is None and requested_cpus is not None and allocated_tasks:
        if requested_cpus % allocated_tasks == 0:
            allocated_cpus_per_task = requested_cpus // allocated_tasks
    if allocated_nodes is not None and allocated_nodes != int(plan.nodes or 0):
        findings.append("ALLOCATED_NODE_COUNT_MISMATCH")
    if allocated_tasks is not None and allocated_tasks != int(plan.tasks or 0):
        findings.append("APPLICATION_TASK_COUNT_MISMATCH")
    expected_requested_cpus = int(plan.tasks or 0) * int(plan.cpus_per_task or 0)
    if requested_cpus is not None and requested_cpus != expected_requested_cpus:
        findings.append("REQUESTED_CPU_COUNT_MISMATCH")
    if allocated_cpus is not None and allocated_cpus < expected_requested_cpus:
        findings.append("ALLOCATED_CPU_COUNT_INSUFFICIENT")
    if application_allocated_cpus is not None and application_allocated_cpus < expected_requested_cpus:
        findings.append("APPLICATION_STEP_CPU_COUNT_INSUFFICIENT")
    requested_tres = scontrol.get("ReqTRES") or (historical or {}).get("requested_tres")
    allocated_tres = scontrol.get("AllocTRES") or (historical or {}).get("allocated_tres")
    if allocated_cpus is not None and allocated_cpus > expected_requested_cpus:
        if _tres_value(requested_tres, "cpu") != str(expected_requested_cpus):
            findings.append("REQUESTED_TRES_CPU_MISMATCH")
        if _tres_value(requested_tres, "node") != str(plan.nodes or 0):
            findings.append("REQUESTED_TRES_NODE_MISMATCH")
        if _tres_value(allocated_tres, "cpu") != str(allocated_cpus):
            findings.append("ALLOCATED_TRES_CPU_MISMATCH")
        if _tres_value(allocated_tres, "node") != str(allocated_nodes or 0):
            findings.append("ALLOCATED_TRES_NODE_MISMATCH")
        if scontrol.get("NtasksPerN:B:S:C"):
            observed_tasks_per_node = scontrol["NtasksPerN:B:S:C"].split(":", 1)[0]
            if observed_tasks_per_node.isdigit() and int(observed_tasks_per_node) != int(plan.tasks_per_node or 0):
                findings.append("TASKS_PER_NODE_MISMATCH")
        else:
            findings.append("TASKS_PER_NODE_ALLOCATION_UNAVAILABLE")
    if allocated_cpus_per_task is not None and allocated_cpus_per_task != int(plan.cpus_per_task or 0):
        findings.append("ALLOCATED_CPUS_PER_TASK_MISMATCH")
    if not node_list:
        findings.append("ALLOCATED_NODE_LIST_UNAVAILABLE")
    if application_step is None:
        findings.append("APPLICATION_STEP_EVIDENCE_UNAVAILABLE")
    elif application_step.get("state", "").startswith("COMPLETED") is False or application_step.get("exit_code") not in {"0", "0:0"}:
        findings.append("APPLICATION_STEP_NOT_COMPLETED")
    memory_policy = str(plan.memory_allocation_mode or "UNKNOWN")
    if memory_policy != "MN5_GPP_IMPLICIT_CPU_DERIVED" or plan.partition != "gpp":
        findings.append("MEMORY_POLICY_BINDING_MISMATCH")
    capacity = IndependentCapacityVerification(
        verification_id=_safe_id(verification_id, "capacity verification ID"),
        run_id=request.run_id,
        job_id=submission.job_id or "UNKNOWN",
        approval_request_id=request.request_id,
        authorization_id=authorization.authorization_id,
        requested_nodes=int(plan.nodes or 0),
        requested_tasks=int(plan.tasks or 0),
        requested_tasks_per_node=int(plan.tasks_per_node or 0),
        requested_cpus_per_task=int(plan.cpus_per_task or 0),
        requested_cpus=requested_cpus,
        allocated_nodes=allocated_nodes,
        allocated_tasks=allocated_tasks,
        allocated_cpus=allocated_cpus,
        application_allocated_cpus=application_allocated_cpus,
        allocated_cpus_per_task=allocated_cpus_per_task,
        node_list=node_list,
        application_step_id=(application_step or {}).get("job_id"),
        application_step_tasks=int((application_step or {}).get("tasks")) if (application_step or {}).get("tasks", "").isdigit() else None,
        memory_policy=memory_policy,
        requested_memory=(historical or {}).get("requested_memory"),
        memory_observation="MN5_GPP_IMPLICIT_POLICY; EFFECTIVE_MEMORY_NOT_DIRECTLY_MEASURED",
        worker_placement={
            "requested_tasks_per_node": int(plan.tasks_per_node or 0),
            "expected_distribution": [int(plan.tasks_per_node or 0), int(plan.tasks or 0) - int(plan.tasks_per_node or 0)],
            "node_list": node_list,
            "placement_source": "Slurm NtasksPerN:B:S:C and approved --ntasks-per-node contract",
            "observed_tasks_per_node": scontrol.get("NtasksPerN:B:S:C"),
            "placement_evidence": {
                "requested_distribution": [
                    int(plan.tasks_per_node or 0),
                    int(plan.tasks or 0) - int(plan.tasks_per_node or 0),
                ],
                "scheduler_maximum_tasks_per_node": (
                    scontrol.get("NtasksPerN:B:S:C", "").split(":", 1)[0] or None
                ),
                "application_step_tasks": allocated_tasks,
                "application_step_nodes": (application_step or {}).get("nodes"),
                "scheduler_constrained_distribution": [
                    int(plan.tasks_per_node or 0),
                    int(plan.tasks or 0) - int(plan.tasks_per_node or 0),
                ],
                "worker_to_node_placement_observed": False,
                "worker_to_node_placement_status": "NOT_OBSERVED",
            },
            "allocation_semantics": {
                "contract_requires_exclusive_full_node": False,
                "over_subscribe": scontrol.get("OverSubscribe"),
                "job_allocated_cpu_interpretation": "scheduler_allocation_not_requested_physical_cores",
                "physical_topology": "UNVERIFIED",
            },
            "cpu_accounting": {
                "requested_cpus": requested_cpus,
                "job_allocated_cpus": allocated_cpus,
                "application_step_allocated_cpus": application_allocated_cpus,
                "requested_cpus_per_task": int(plan.cpus_per_task or 0),
                "observed_cpus_per_task": allocated_cpus_per_task,
                "hardware_thread_multiplier": "UNKNOWN",
                "physical_core_equivalence": "NOT_INFERRED",
            },
            "tres_accounting": {
                "source": (
                    "scontrol"
                    if scontrol.get("ReqTRES") or scontrol.get("AllocTRES")
                    else "historical_sacct"
                    if (historical or {}).get("requested_tres") or (historical or {}).get("allocated_tres")
                    else "UNAVAILABLE"
                ),
                "requested_tres": requested_tres,
                "allocated_tres": allocated_tres,
                "requested_cpu": _tres_value(requested_tres, "cpu"),
                "requested_nodes": _tres_value(requested_tres, "node"),
                "allocated_cpu": _tres_value(allocated_tres, "cpu"),
                "allocated_nodes": _tres_value(allocated_tres, "node"),
            },
            "allocation_evidence_source": scontrol_source,
            "historical_scontrol_status_id": (historical_scontrol or {}).get("status_id"),
        },
        status="VERIFIED" if not findings else "BLOCKED",
        findings=tuple(sorted(set(findings))),
        scheduler_observation=scheduler_dump,
        observed_at=observed_at or datetime.now(timezone.utc),
    )
    return capacity.model_copy(update={"canonical_hash": independent_capacity_hash(capacity)})


def observe_independent_execution(
    run_path: Path,
    *,
    request_id: str,
    status_id: str,
    capacity_verification_id: str,
    config: Any,
    actions: MN5ExecutionActions | None = None,
    job_id: str | None = None,
    observed_at: datetime | None = None,
) -> IndependentExecutionStatusEvidence:
    context = load_independent_execution_context(run_path, request_id)
    request, authorization, _result, assessment, plan, _input, _assignment, _scheduler, _output, _output_verification, _script = context
    submission_item = latest_independent_submission(run_path)
    if submission_item is None:
        raise IndependentExecutionError("independent submission evidence is missing")
    submission = submission_item[1]
    selected_job = job_id or submission.job_id
    if submission.status not in {"SUBMITTED", "UNKNOWN"} or selected_job is None:
        raise IndependentExecutionError("status requires a submitted or reconciled job")
    if not re.fullmatch(r"[0-9]+", selected_job):
        raise IndependentExecutionError("invalid independent Slurm job ID")
    if submission.job_id is not None and selected_job != submission.job_id:
        raise IndependentExecutionError("status job ID does not match submission evidence")
    if config.host != request.target_endpoint or config.user != request.target_user:
        raise IndependentExecutionError("target configuration mismatch")
    runner = actions or MN5ExecutionActions(config)
    hostname, username = runner.observe_control_identity()
    if hostname.return_code != 0 or username.return_code != 0 or hostname.stdout.strip() != request.target_endpoint or username.stdout.strip() != request.target_user:
        raise IndependentExecutionError("target identity verification failed")
    observation = runner.observe_job(selected_job)
    if hasattr(runner, "historical_accounting"):
        historical_action, step_action = runner.historical_accounting(selected_job)
        # SchedulerObservation is immutable; preserve the read-only accounting
        # records in the evidence payload without changing the shared model.
        historical = _sacct_job_record(historical_action.stdout, selected_job) if historical_action.return_code == 0 else None
        application_step = _sacct_application_step_record(step_action.stdout, selected_job) if step_action.return_code == 0 else None
        observation_payload = observation.model_dump(mode="python")
        observation_payload["historical_accounting"] = historical_action.model_dump(mode="python")
        observation_payload["application_steps"] = step_action.model_dump(mode="python")
        observation = observation.model_copy()  # preserve the shared observation type
        historical_scontrol = None
        effective_scontrol_stdout = observation.scontrol.stdout
        scontrol_source = "live"
        if observation.scontrol.return_code != 0 or not observation.scontrol.stdout.strip():
            historical_scontrol = _reusable_historical_scontrol(run_path, context, submission)
            if historical_scontrol is not None:
                effective_scontrol_stdout = historical_scontrol["stdout"]
                scontrol_source = "immutable_historical_status"
                observation_payload["historical_scontrol_reuse"] = {
                    "status_id": historical_scontrol["status_id"],
                    "status_hash": historical_scontrol["status_hash"],
                    "reason": "current scontrol record unavailable",
                }
        capacity = _capacity_from_accounting(
            context,
            submission,
            observation,
            historical,
            application_step,
            observation_payload,
            capacity_verification_id,
            observed_at,
            scontrol_stdout=effective_scontrol_stdout,
            scontrol_source=scontrol_source,
            historical_scontrol=historical_scontrol,
        )
        scheduler_payload = observation_payload
    else:
        historical_scontrol = None
        effective_scontrol_stdout = observation.scontrol.stdout
        scontrol_source = "live"
        if observation.scontrol.return_code != 0 or not observation.scontrol.stdout.strip():
            historical_scontrol = _reusable_historical_scontrol(run_path, context, submission)
            if historical_scontrol is not None:
                effective_scontrol_stdout = historical_scontrol["stdout"]
                scontrol_source = "immutable_historical_status"
        capacity = _capacity_from_observation(
            context,
            submission,
            observation,
            verification_id=capacity_verification_id,
            observed_at=observed_at,
            scontrol_stdout=effective_scontrol_stdout,
            scontrol_source=scontrol_source,
            historical_scontrol=historical_scontrol,
        )
        scheduler_payload = observation.model_dump(mode="python")
    sacct = next((line.strip() for line in observation.sacct.stdout.splitlines() if line.strip()), "")
    parts = sacct.split("|")
    scheduler_state = (parts[2] if len(parts) > 2 else "UNKNOWN")
    exit_code = parts[3] if len(parts) > 3 else None
    elapsed = parts[4] if len(parts) > 4 else None
    findings = list(capacity.findings)
    if scheduler_state not in {"COMPLETED", "COMPLETED+", "CD"}:
        findings.append("SLURM_JOB_NOT_COMPLETED")
    if exit_code not in {"0", "0:0", None}:
        findings.append("SLURM_EXIT_CODE_NOT_ZERO")
    value = IndependentExecutionStatusEvidence(
        status_id=_safe_id(status_id, "status ID"),
        run_id=request.run_id,
        attempt_id=submission.attempt_id,
        job_id=selected_job,
        approval_request_id=request.request_id,
        authorization_id=authorization.authorization_id,
        assessment_id=assessment.assessment_id,
        assessment_hash=assessment.canonical_hash or "0" * 64,
        script_sha256=request.script_sha256,
        scheduler_state=scheduler_state,
        exit_code=exit_code,
        node_list=capacity.node_list,
        elapsed=elapsed,
        capacity=capacity,
        scheduler_observation=scheduler_payload,
        findings=tuple(sorted(set(findings))),
        observed_at=observed_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": independent_status_hash(value)})


def _capacity_from_accounting(
    context: tuple[Any, ...],
    submission: IndependentSubmissionEvidence,
    observation: SchedulerObservation,
    historical: dict[str, str] | None,
    application_step: dict[str, str] | None,
    scheduler_payload: dict[str, Any],
    verification_id: str,
    observed_at: datetime | None,
    *,
    scontrol_stdout: str | None = None,
    scontrol_source: str = "live",
    historical_scontrol: dict[str, str] | None = None,
) -> IndependentCapacityVerification:
    # Attach the authoritative records only for the shared internal parser.
    object.__setattr__(observation, "_historical", historical) if False else None
    request, authorization, _result, _assessment, plan, _input, _assignment, _scheduler, _output, _output_verification, _script = context
    findings: list[str] = []
    nodes = (historical or {}).get("nodes")
    tasks = (application_step or {}).get("tasks") or (historical or {}).get("tasks")
    scontrol = _scontrol_allocation_fields(
        observation.scontrol.stdout if scontrol_stdout is None else scontrol_stdout
    )
    requested_cpus_text = (historical or {}).get("requested_cpus")
    cpus = (historical or {}).get("allocated_cpus")
    application_cpus = (application_step or {}).get("allocated_cpus")
    cpt = scontrol.get("CPUsPerTask")
    node_list = (historical or {}).get("node_list") or scontrol.get("NodeList")
    if not nodes or not str(nodes).isdigit(): findings.append("ALLOCATED_NODE_COUNT_UNAVAILABLE")
    if not tasks or not str(tasks).isdigit(): findings.append("APPLICATION_TASK_COUNT_UNAVAILABLE")
    if not cpus or not str(cpus).isdigit(): findings.append("ALLOCATED_CPU_COUNT_UNAVAILABLE")
    if not requested_cpus_text or not str(requested_cpus_text).isdigit(): findings.append("REQUESTED_CPU_COUNT_UNAVAILABLE")
    if not application_cpus or not str(application_cpus).isdigit(): findings.append("APPLICATION_STEP_CPU_COUNT_UNAVAILABLE")
    if application_step is None: findings.append("APPLICATION_STEP_EVIDENCE_UNAVAILABLE")
    elif not application_step.get("state", "").startswith("COMPLETED") or application_step.get("exit_code") not in {"0", "0:0"}:
        findings.append("APPLICATION_STEP_NOT_COMPLETED")
    allocated_nodes = int(nodes) if nodes and str(nodes).isdigit() else None
    allocated_tasks = int(tasks) if tasks and str(tasks).isdigit() else None
    requested_cpus = int(requested_cpus_text) if requested_cpus_text and str(requested_cpus_text).isdigit() else None
    allocated_cpus = int(cpus) if cpus and str(cpus).isdigit() else None
    application_allocated_cpus = int(application_cpus) if application_cpus and str(application_cpus).isdigit() else None
    allocated_cpt = int(cpt) if cpt and str(cpt).isdigit() else None
    if allocated_cpt is None and requested_cpus is not None and allocated_tasks:
        if requested_cpus % allocated_tasks == 0:
            allocated_cpt = requested_cpus // allocated_tasks
    if allocated_nodes is not None and allocated_nodes != int(plan.nodes or 0): findings.append("ALLOCATED_NODE_COUNT_MISMATCH")
    if allocated_tasks is not None and allocated_tasks != int(plan.tasks or 0): findings.append("APPLICATION_TASK_COUNT_MISMATCH")
    expected_requested_cpus = int(plan.tasks or 0) * int(plan.cpus_per_task or 0)
    if requested_cpus is not None and requested_cpus != expected_requested_cpus: findings.append("REQUESTED_CPU_COUNT_MISMATCH")
    if allocated_cpus is not None and allocated_cpus < expected_requested_cpus: findings.append("ALLOCATED_CPU_COUNT_INSUFFICIENT")
    if application_allocated_cpus is not None and application_allocated_cpus < expected_requested_cpus: findings.append("APPLICATION_STEP_CPU_COUNT_INSUFFICIENT")
    requested_tres = scontrol.get("ReqTRES") or (historical or {}).get("requested_tres")
    allocated_tres = scontrol.get("AllocTRES") or (historical or {}).get("allocated_tres")
    if allocated_cpus is not None and allocated_cpus > expected_requested_cpus:
        if _tres_value(requested_tres, "cpu") != str(expected_requested_cpus): findings.append("REQUESTED_TRES_CPU_MISMATCH")
        if _tres_value(requested_tres, "node") != str(plan.nodes or 0): findings.append("REQUESTED_TRES_NODE_MISMATCH")
        if _tres_value(allocated_tres, "cpu") != str(allocated_cpus): findings.append("ALLOCATED_TRES_CPU_MISMATCH")
        if _tres_value(allocated_tres, "node") != str(allocated_nodes or 0): findings.append("ALLOCATED_TRES_NODE_MISMATCH")
        if scontrol.get("NtasksPerN:B:S:C"):
            observed_tasks_per_node = scontrol["NtasksPerN:B:S:C"].split(":", 1)[0]
            if observed_tasks_per_node.isdigit() and int(observed_tasks_per_node) != int(plan.tasks_per_node or 0): findings.append("TASKS_PER_NODE_MISMATCH")
        else:
            findings.append("TASKS_PER_NODE_ALLOCATION_UNAVAILABLE")
    if allocated_cpt is not None and allocated_cpt != int(plan.cpus_per_task or 0): findings.append("ALLOCATED_CPUS_PER_TASK_MISMATCH")
    if not node_list: findings.append("ALLOCATED_NODE_LIST_UNAVAILABLE")
    if plan.memory_allocation_mode != "MN5_GPP_IMPLICIT_CPU_DERIVED" or plan.partition != "gpp": findings.append("MEMORY_POLICY_BINDING_MISMATCH")
    capacity = IndependentCapacityVerification(
        verification_id=_safe_id(verification_id, "capacity verification ID"), run_id=request.run_id,
        job_id=submission.job_id or "UNKNOWN", approval_request_id=request.request_id,
        authorization_id=authorization.authorization_id, requested_nodes=int(plan.nodes or 0),
        requested_tasks=int(plan.tasks or 0), requested_tasks_per_node=int(plan.tasks_per_node or 0),
        requested_cpus_per_task=int(plan.cpus_per_task or 0), requested_cpus=requested_cpus,
        allocated_nodes=allocated_nodes, allocated_tasks=allocated_tasks, allocated_cpus=allocated_cpus,
        application_allocated_cpus=application_allocated_cpus,
        allocated_cpus_per_task=allocated_cpt, node_list=node_list,
        application_step_id=(application_step or {}).get("job_id"),
        application_step_tasks=int((application_step or {}).get("tasks")) if (application_step or {}).get("tasks", "").isdigit() else None,
        memory_policy=str(plan.memory_allocation_mode or "UNKNOWN"),
        requested_memory=(historical or {}).get("requested_memory"),
        memory_observation="MN5_GPP_IMPLICIT_POLICY; EFFECTIVE_MEMORY_NOT_DIRECTLY_MEASURED",
        worker_placement={
            "requested_tasks_per_node": int(plan.tasks_per_node or 0),
            "expected_distribution": [int(plan.tasks_per_node or 0), int(plan.tasks or 0) - int(plan.tasks_per_node or 0)],
            "node_list": node_list,
            "placement_source": "Slurm NtasksPerN:B:S:C and approved --ntasks-per-node contract",
            "observed_tasks_per_node": scontrol.get("NtasksPerN:B:S:C"),
            "placement_evidence": {
                "requested_distribution": [
                    int(plan.tasks_per_node or 0),
                    int(plan.tasks or 0) - int(plan.tasks_per_node or 0),
                ],
                "scheduler_maximum_tasks_per_node": (
                    scontrol.get("NtasksPerN:B:S:C", "").split(":", 1)[0] or None
                ),
                "application_step_tasks": allocated_tasks,
                "application_step_nodes": (application_step or {}).get("nodes"),
                "scheduler_constrained_distribution": [
                    int(plan.tasks_per_node or 0),
                    int(plan.tasks or 0) - int(plan.tasks_per_node or 0),
                ],
                "worker_to_node_placement_observed": False,
                "worker_to_node_placement_status": "NOT_OBSERVED",
            },
            "allocation_semantics": {
                "contract_requires_exclusive_full_node": False,
                "over_subscribe": scontrol.get("OverSubscribe"),
                "job_allocated_cpu_interpretation": "scheduler_allocation_not_requested_physical_cores",
                "physical_topology": "UNVERIFIED",
            },
            "cpu_accounting": {
                "requested_cpus": requested_cpus,
                "job_allocated_cpus": allocated_cpus,
                "application_step_allocated_cpus": application_allocated_cpus,
                "requested_cpus_per_task": int(plan.cpus_per_task or 0),
                "observed_cpus_per_task": allocated_cpt,
                "hardware_thread_multiplier": "UNKNOWN",
                "physical_core_equivalence": "NOT_INFERRED",
            },
            "tres_accounting": {
                "source": (
                    "scontrol"
                    if scontrol.get("ReqTRES") or scontrol.get("AllocTRES")
                    else "historical_sacct"
                    if (historical or {}).get("requested_tres") or (historical or {}).get("allocated_tres")
                    else "UNAVAILABLE"
                ),
                "requested_tres": requested_tres,
                "allocated_tres": allocated_tres,
                "requested_cpu": _tres_value(requested_tres, "cpu"),
                "requested_nodes": _tres_value(requested_tres, "node"),
                "allocated_cpu": _tres_value(allocated_tres, "cpu"),
                "allocated_nodes": _tres_value(allocated_tres, "node"),
            },
            "allocation_evidence_source": scontrol_source,
            "historical_scontrol_status_id": (historical_scontrol or {}).get("status_id"),
        },
        status="VERIFIED" if not findings else "BLOCKED", findings=tuple(sorted(set(findings))),
        scheduler_observation=scheduler_payload, observed_at=observed_at or datetime.now(timezone.utc),
    )
    return capacity.model_copy(update={"canonical_hash": independent_capacity_hash(capacity)})


def write_independent_status(run_path: Path, evidence: IndependentExecutionStatusEvidence) -> Path:
    assert_independent_status_hash(evidence)
    directory = _submission_root(run_path) / evidence.attempt_id / "status"
    if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
        raise IndependentExecutionError("independent status evidence directory is unsafe")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / f"{_safe_id(evidence.status_id, 'status ID')}.json"
    if path.exists() or path.is_symlink():
        raise IndependentExecutionError("independent status evidence already exists")
    with path.open("x", encoding="utf-8") as handle:
        json.dump(evidence.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def _read_result_file(
    actions: MN5ExecutionActions,
    path: str,
    *,
    parse_json: bool = True,
) -> tuple[ActionExecutionResult, Any | None, str | None]:
    action = actions.read_remote_file(path)
    if action.return_code != 0:
        return action, None, None
    if not parse_json:
        value = None
    else:
        try:
            value = json.loads(action.stdout) if path.endswith(".json") else [json.loads(line) for line in action.stdout.splitlines() if line.strip()]
        except Exception:
            return action, None, None
    digest, stat = actions.remote_sha256(path)
    return action, value, json.dumps({"sha256": digest, "stat": stat.model_dump(mode="json")}, sort_keys=True)


def verify_independent_execution_results(
    run_path: Path,
    *,
    request_id: str,
    status_id: str,
    verification_id: str,
    config: Any,
    actions: MN5ExecutionActions | None = None,
    observed_at: datetime | None = None,
) -> IndependentScientificResultEvidence:
    context = load_independent_execution_context(run_path, request_id)
    request, authorization, _auth_result, assessment, plan, input_manifest, assignment, _scheduler, _output, _output_verification, _script = context
    status_path = _submission_root(run_path) / (latest_independent_submission(run_path)[1].attempt_id if latest_independent_submission(run_path) else "") / "status" / f"{_safe_id(status_id, 'status ID')}.json"
    status = IndependentExecutionStatusEvidence.model_validate(_safe_json(status_path))
    assert_independent_status_hash(status)
    if status.run_id != request.run_id or status.assessment_hash != assessment.canonical_hash or status.capacity.status != "VERIFIED":
        raise IndependentExecutionError("independent allocation status is not valid for scientific verification")
    if status.scheduler_state not in {"COMPLETED", "COMPLETED+", "CD"} or status.exit_code not in {"0", "0:0"}:
        raise IndependentExecutionError("independent Slurm job did not complete successfully")
    runner = actions or MN5ExecutionActions(config)
    worker_manifests: list[dict[str, Any]] = []
    artifact_hashes: dict[str, str] = {}
    worker_summaries: list[dict[str, Any]] = []
    findings: list[str] = []
    launch = plan.application_contract
    expected_model = launch.model_identity or input_manifest.model_identity
    expected_revision = launch.model_revision or input_manifest.model_revision
    def valid_result(value: dict[str, Any]) -> bool:
        return (
            isinstance(value.get("id"), str)
            and value.get("status") == "completed"
            and isinstance(value.get("generated_text"), str)
            and isinstance(value.get("input_tokens"), int)
            and isinstance(value.get("generated_tokens"), int)
        )
    for worker in assignment.workers:
        prefix = f"{plan.output_reference.rstrip('/')}/worker-{worker.worker_index}"
        result_path = f"{prefix}/results.jsonl"
        summary_path = f"{prefix}/run_summary.json"
        result_action, results, result_meta = _read_result_file(runner, result_path)
        summary_action, summary, summary_meta = _read_result_file(runner, summary_path)
        if result_action.return_code != 0 or not isinstance(results, list):
            findings.append(f"WORKER_RESULT_MISSING:{worker.worker_index}")
        if summary_action.return_code != 0 or not isinstance(summary, dict):
            findings.append(f"WORKER_SUMMARY_MISSING:{worker.worker_index}")
        if result_meta:
            artifact_hashes[result_path] = json.loads(result_meta)["sha256"]
        if summary_meta:
            artifact_hashes[summary_path] = json.loads(summary_meta)["sha256"]
        if isinstance(summary, dict):
            worker_summaries.append({"worker_index": worker.worker_index, **{key: summary.get(key) for key in ("model", "model_revision", "input_count", "output_count", "batch_size", "max_new_tokens", "seed", "threads", "successful_items", "failed_items")}})
            expected_summary = {
                "model": expected_model, "model_revision": expected_revision,
                "input_count": len(worker.item_ids), "output_count": len(worker.item_ids),
                "batch_size": launch.batch_size, "max_new_tokens": launch.max_new_tokens,
                "seed": launch.seed, "threads": launch.threads, "successful_items": len(worker.item_ids), "failed_items": 0,
            }
            for key, expected in expected_summary.items():
                if expected is not None and summary.get(key) != expected:
                    findings.append(f"WORKER_SUMMARY_MISMATCH:{worker.worker_index}:{key}")
        worker_manifests.append({"assignment": worker.model_dump(mode="python"), "results": results if isinstance(results, list) else []})
    union = verify_dynamic_worker_results(
        input_manifest, assignment, worker_manifests, record_validator=valid_result
    )
    if union.status != "PASS":
        findings.extend(f"ASSIGNMENT_OR_RESULT:{error}" for error in union.errors)
    aggregate_path = f"{plan.output_reference.rstrip('/')}/results.jsonl"
    aggregate_action, aggregate, aggregate_meta = _read_result_file(runner, aggregate_path)
    if aggregate_action.return_code != 0 or not isinstance(aggregate, list):
        findings.append("AGGREGATE_RESULT_MISSING")
    else:
        expected_order = [item_id for worker in assignment.workers for item_id in worker.item_ids]
        if [row.get("id") for row in aggregate if isinstance(row, dict)] != expected_order:
            findings.append("AGGREGATE_ORDER_MISMATCH")
        if aggregate != [row for manifest in worker_manifests for row in manifest["results"]]:
            findings.append("AGGREGATE_CONTENT_MISMATCH")
    if aggregate_meta:
        artifact_hashes[aggregate_path] = json.loads(aggregate_meta)["sha256"]
    for suffix in ("out", "err"):
        log_path = f"{plan.log_reference.rstrip('/')}/slurm-{status.job_id}.{suffix}"
        action, _value, meta = _read_result_file(runner, log_path, parse_json=False)
        if action.return_code != 0 or not meta:
            findings.append(f"SLURM_LOG_MISSING:{suffix}")
        else:
            artifact_hashes[log_path] = json.loads(meta)["sha256"]
    successful = sum(int(summary.get("successful_items", 0)) for summary in worker_summaries)
    failed = sum(int(summary.get("failed_items", 0)) for summary in worker_summaries)
    value = IndependentScientificResultEvidence(
        verification_id=_safe_id(verification_id, "scientific verification ID"), run_id=request.run_id,
        attempt_id=status.attempt_id, job_id=status.job_id, approval_request_id=request.request_id,
        authorization_id=authorization.authorization_id, assessment_id=assessment.assessment_id,
        assessment_hash=assessment.canonical_hash or "0" * 64, blueprint_hash=request.blueprint_hash,
        dynamic_plan_hash=plan.canonical_hash or "0" * 64,
        assignment_manifest_hash=assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment),
        script_sha256=request.script_sha256, capacity_verification_id=status.capacity.verification_id,
        capacity_verification_hash=status.capacity.canonical_hash or "0" * 64,
        expected_item_count=len(input_manifest.items), observed_item_count=len(aggregate) if isinstance(aggregate, list) else 0,
        worker_count=assignment.worker_count, successful_items=successful, failed_items=failed,
        model_id=str(expected_model or "UNKNOWN"), model_revision=str(expected_revision or "UNKNOWN"),
        scientific_parameters={"batch_size": launch.batch_size, "max_new_tokens": launch.max_new_tokens, "seed": launch.seed, "threads": launch.threads},
        artifact_hashes=artifact_hashes, worker_summaries=tuple(worker_summaries),
        verification_status="PASS" if not findings else "BLOCKED", findings=tuple(sorted(set(findings))),
        observed_at=observed_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": independent_scientific_result_hash(value)})


def write_independent_result(run_path: Path, evidence: IndependentScientificResultEvidence) -> Path:
    assert_independent_scientific_result_hash(evidence)
    directory = _submission_root(run_path) / evidence.attempt_id / "results"
    if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
        raise IndependentExecutionError("independent result evidence directory is unsafe")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / f"{_safe_id(evidence.verification_id, 'scientific verification ID')}.json"
    if path.exists() or path.is_symlink():
        raise IndependentExecutionError("independent result evidence already exists")
    with path.open("x", encoding="utf-8") as handle:
        json.dump(evidence.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


__all__ = [
    "IndependentCapacityVerification",
    "IndependentExecutionError",
    "IndependentSubmissionReconciliationEvidence",
    "IndependentExecutionStatusEvidence",
    "IndependentScientificResultEvidence",
    "IndependentSubmissionEvidence",
    "assert_independent_capacity_hash",
    "assert_independent_scientific_result_hash",
    "assert_independent_status_hash",
    "assert_independent_submission_hash",
    "assert_independent_reconciliation_hash",
    "independent_capacity_hash",
    "independent_scientific_result_hash",
    "independent_status_hash",
    "independent_submission_allows_new_attempt",
    "independent_submission_hash",
    "independent_reconciliation_hash",
    "latest_independent_submission",
    "load_independent_execution_context",
    "load_independent_submission",
    "observe_independent_execution",
    "reconcile_independent_submission",
    "submit_independent_execution",
    "verify_independent_execution_results",
    "write_independent_result",
    "write_independent_reconciliation",
    "write_independent_status",
    "write_independent_submission",
]
