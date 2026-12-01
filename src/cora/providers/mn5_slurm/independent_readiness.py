"""Evidence-bound readiness compilation for dynamic independent inference.

This module is intentionally separate from the coordinated-rank P0-C
compiler.  It consumes the same immutable CORA evidence, but validates the
P0-B application contract, materializes the runtime input assignment, and
compiles the existing deterministic dynamic-worker provider plan.  It never
contacts Kubernetes or MN5 and never submits Slurm work.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.artifacts.huggingface_cache import (
    HuggingFaceCacheVerificationEvidence,
    load_huggingface_cache_context,
    load_huggingface_cache_request,
    validate_huggingface_cache_publication,
    validate_huggingface_cache_request,
)
from cora.artifacts.private_staging import (
    PrivateArtifactStagingVerification,
    PrivateStagingAuthorizationStatus,
    authorize_private_artifact_staging,
    load_private_artifact_staging_context,
    load_private_staging_authorization,
    load_private_staging_authorization_result,
    load_private_staging_request,
)
from cora.artifacts.resolution import ArtifactResolutionPlan, ArtifactResolutionStatus
from cora.artifacts.staging import (
    StagingAttemptStatus,
    StagingAuthorizationStatus,
    StagingVerificationEvidence,
    authorize_staging_request,
    load_staging_authorization,
    load_staging_authorization_result,
    load_staging_context,
    load_staging_evidence,
    load_staging_request,
)
from cora.analysis.semantic import SemanticAnalysisResult
from cora.core.canonical import assert_blueprint_hash, sha256_digest
from cora.core.errors import CORAValidationError
from cora.core.enums import CandidateFamily
from cora.core.models import (
    ArtifactManifest,
    CloudWorkloadSnapshot,
    ExecutionBlueprint,
    TargetCapabilityPassport,
)
from cora.orchestration.dynamic import (
    DynamicAssignmentManifest,
    DynamicInputManifest,
    build_dynamic_assignment_manifest,
    materialize_jsonl_input,
    validate_dynamic_assignment_manifest,
)
from cora.providers.mn5_slurm.dynamic import (
    DynamicWorkerExecutionPlan,
    DynamicWorkerLaunchContract,
    DynamicWorkerRenderResult,
    compile_dynamic_worker_plan,
    render_dynamic_worker_script,
)
from cora.providers.mn5_slurm.models import (
    MN5ProviderConfig,
    ProviderValidationReport,
    ValidationStatus,
)
from cora.semantics.evidence import (
    ApplicationSemanticEvidenceBundle,
    ApplicationSemanticDescriptor,
    SemanticSourceBinding,
    resolve_application_semantics,
    source_binding_is_fresh,
)


_P0B_NAMESPACE = "p" + "0b"


class P0BReadinessError(ValueError):
    """The active P0-B evidence cannot be safely compiled."""


class P0BReadinessCheck(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    passed: bool
    message: str = Field(min_length=1)
    evidence: tuple[str, ...] = ()


class P0BReadinessFinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    code: str = Field(min_length=1)
    severity: str = Field(min_length=1)
    message: str = Field(min_length=1)
    evidence: tuple[str, ...] = ()


class P0BSourceContract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_snapshot_id: str = Field(min_length=1)
    source_namespace: str = Field(min_length=1)
    source_kind: str = Field(min_length=1)
    source_name: str = Field(min_length=1)
    source_uid: str = Field(min_length=1)
    source_revision: str = Field(min_length=1)
    source_hash: str = Field(min_length=64, max_length=64)
    application_contract_path: str = Field(min_length=1)
    application_contract_hash: str = Field(min_length=64, max_length=64)
    image_reference: str = Field(min_length=1)
    image_config_digest: str = Field(min_length=1)
    input_path: str = Field(min_length=1)
    output_path: str = Field(min_length=1)
    cache_dir: str = Field(min_length=1)
    dataset_sha256: str = Field(min_length=64, max_length=64)
    dataset_record_count: int = Field(ge=1)
    model_id: str = Field(min_length=1)
    model_revision: str = Field(min_length=40, max_length=40)
    batch_size: int = Field(ge=1)
    max_new_tokens: int = Field(ge=1)
    seed: int
    threads: int = Field(ge=1)
    cpu_request: int = Field(ge=1)
    cpu_limit: int = Field(ge=1)
    memory_request: str = Field(min_length=1)
    memory_limit: str = Field(min_length=1)
    completion_semantics: str = Field(min_length=1)
    ordering_requirement: str = Field(min_length=1)
    semantic_class: str = Field(min_length=1)

    _sha = field_validator("source_hash", "application_contract_hash", "dataset_sha256")
    @classmethod
    def _sha256(cls, value: str) -> str:
        if re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("P0-B source contract requires lowercase SHA-256 values")
        return value


class P0BArtifactReadiness(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str
    sif_target_path: str
    sif_sha256: str
    dataset_target_path: str
    dataset_sha256: str
    model_id: str
    model_revision: str
    model_archive_sha256: str
    model_source_inventory_sha256: str
    model_cache_root: str
    model_cache_snapshot: str
    model_cache_target_inventory_sha256: str
    evidence: tuple[str, ...] = ()


class P0BAssignmentBinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    manifest_id: str = Field(min_length=1)
    manifest_hash: str = Field(min_length=64, max_length=64)
    input_reference: str = Field(min_length=1)
    input_sha256: str = Field(min_length=64, max_length=64)
    input_count: int = Field(ge=1)
    worker_count: int = Field(ge=1)
    grouping_bound: int = Field(ge=1)
    assignment_strategy: str = Field(min_length=1)
    exact_once: bool
    ordered_output: bool
    evidence: tuple[str, ...] = ()

    _sha = field_validator("manifest_hash", "input_sha256")
    @classmethod
    def _sha256(cls, value: str) -> str:
        if re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("P0-B assignment digests must be lowercase SHA-256 values")
        return value


class P0BExecutionReadiness(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.independent-execution-readiness/v1"
    readiness_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    candidate_family: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    source_contract: P0BSourceContract
    artifact_readiness: P0BArtifactReadiness
    assignment: P0BAssignmentBinding
    dynamic_plan_id: str = Field(min_length=1)
    dynamic_plan_hash: str = Field(min_length=64, max_length=64)
    execution_attempt_id: str | None = None
    script_reference: str | None = None
    script_sha256: str | None = None
    resource_plan: dict[str, Any] = Field(default_factory=dict)
    artifact_readiness_status: str
    assignment_readiness_status: str
    plan_validation_status: str
    scheduler_eligibility: str
    runtime_readiness: str
    execution_authorization_status: str = "NOT_AUTHORIZED"
    readiness_status: str
    execution_readiness: str
    checks: tuple[P0BReadinessCheck, ...] = ()
    findings: tuple[P0BReadinessFinding, ...] = ()
    provenance: tuple[str, ...] = ()
    created_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator("blueprint_hash", "dynamic_plan_hash", "script_sha256", "canonical_hash")
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("P0-B readiness digests must be lowercase SHA-256 values")
        return value

    @field_validator("created_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("P0-B readiness timestamps must be timezone-aware")
        return value.astimezone(timezone.utc)


class P0BFullExecutionReadiness(BaseModel):
    """Append-only composition of independently verified P0-B evidence.

    This is a decision record over the existing independent-plan, scheduler,
    output, and runtime evidence.  It does not replace any source record and
    does not authorize or submit execution.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora." + _P0B_NAMESPACE + "-full-execution-readiness/v2"
    assessment_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    base_readiness_revision: str = Field(min_length=1)
    base_readiness_id: str = Field(min_length=1)
    base_readiness_hash: str = Field(min_length=64, max_length=64)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    dynamic_plan_id: str = Field(min_length=1)
    dynamic_plan_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    scheduler_validation_id: str = Field(min_length=1)
    scheduler_validation_hash: str = Field(min_length=64, max_length=64)
    scheduler_eligibility: str = Field(min_length=1)
    output_readiness_id: str = Field(min_length=1)
    output_readiness_hash: str = Field(min_length=64, max_length=64)
    output_directory_readiness: str = Field(min_length=1)
    runtime_request_id: str = Field(min_length=1)
    runtime_request_hash: str = Field(min_length=64, max_length=64)
    runtime_reconciliation_id: str = Field(min_length=1)
    runtime_reconciliation_hash: str = Field(min_length=64, max_length=64)
    runtime_status_id: str = Field(min_length=1)
    runtime_status_hash: str = Field(min_length=64, max_length=64)
    runtime_verification_id: str = Field(min_length=1)
    runtime_verification_hash: str = Field(min_length=64, max_length=64)
    runtime_readiness_reconciliation_id: str = Field(min_length=1)
    runtime_readiness_reconciliation_hash: str = Field(min_length=64, max_length=64)
    job_id: str = Field(min_length=1)
    base_readiness_status: str = Field(min_length=1)
    runtime_readiness: str = Field(min_length=1)
    execution_authorization_status: str = Field(min_length=1)
    authorization_eligibility: str = Field(min_length=1)
    readiness_status: str = Field(min_length=1)
    execution_readiness: str = Field(min_length=1)
    cleared_findings: tuple[str, ...] = ()
    preserved_findings: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    resource_assessment: dict[str, Any] = Field(default_factory=dict)
    capacity_stage: str = "UNVERIFIED"
    structural_capacity_status: str = "UNVERIFIED"
    allocation_capacity_status: str = "UNVERIFIED"
    pre_submission_blockers: tuple[str, ...] = ()
    post_allocation_requirements: tuple[str, ...] = ()
    pending_authorization: tuple[str, ...] = ()
    checks: tuple[P0BReadinessCheck, ...] = ()
    findings: tuple[P0BReadinessFinding, ...] = ()
    provenance: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()
    created_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator(
        "base_readiness_hash",
        "blueprint_hash",
        "dynamic_plan_hash",
        "script_sha256",
        "scheduler_validation_hash",
        "output_readiness_hash",
        "runtime_request_hash",
        "runtime_reconciliation_hash",
        "runtime_status_hash",
        "runtime_verification_hash",
        "runtime_readiness_reconciliation_hash",
        "canonical_hash",
    )
    @classmethod
    def _sha256(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("P0-B full-readiness digests must be lowercase SHA-256 values")
        return value

    @field_validator("created_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("P0-B full-readiness timestamps must be timezone-aware")
        return value.astimezone(timezone.utc)


def execution_readiness_hash(value: P0BExecutionReadiness) -> str:
    payload = value.model_dump(mode="python", exclude={"canonical_hash"})
    # Preserve validation of immutable pre-attempt revisions created before
    # execution-attempt-specific output paths were introduced.
    if payload.get("execution_attempt_id") is None:
        payload.pop("execution_attempt_id", None)
    return sha256_digest(payload)


def assert_execution_readiness_hash(value: P0BExecutionReadiness) -> None:
    if value.canonical_hash != execution_readiness_hash(value):
        raise P0BReadinessError("independent execution readiness canonical hash mismatch")


def full_execution_readiness_hash(value: P0BFullExecutionReadiness) -> str:
    payload = value.model_dump(mode="python", exclude={"canonical_hash"})
    # Preserve validation of the append-only v1 assessment records.  v2 adds
    # explicit two-phase capacity fields; those fields were absent from v1
    # canonical payloads and must not make historical hashes unverifiable.
    if value.schema_version == "cora." + _P0B_NAMESPACE + "-full-execution-readiness/v1":
        for field in (
            "capacity_stage",
            "structural_capacity_status",
            "allocation_capacity_status",
            "pre_submission_blockers",
            "post_allocation_requirements",
            "pending_authorization",
        ):
            payload.pop(field, None)
    return sha256_digest(payload)


def assert_full_execution_readiness_hash(value: P0BFullExecutionReadiness) -> None:
    if value.canonical_hash != full_execution_readiness_hash(value):
        raise P0BReadinessError("P0-B full execution-readiness canonical hash mismatch")


def _assert_composed_record_hash(value: BaseModel, label: str) -> None:
    observed = getattr(value, "canonical_hash", None)
    expected = sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))
    if observed != expected:
        raise P0BReadinessError(f"{label} canonical hash mismatch")


def _safe_full_id(value: str, label: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) is None:
        raise P0BReadinessError(f"unsafe {label}")
    return value


def _revision(value: str) -> str:
    """Validate an immutable numeric P0-B readiness revision."""

    if re.fullmatch(r"\d{1,3}", value) is None:
        raise P0BReadinessError("P0-B readiness revision must be numeric")
    return f"{int(value):03d}"


def _find_output_verification(run_path: Path, request_id: str, verification_id: str) -> Path:
    root = run_path / (_P0B_NAMESPACE + "-output-preparation") / request_id / "attempts"
    matches: list[Path] = []
    if root.is_symlink() or not root.is_dir():
        raise P0BReadinessError("P0-B output verification namespace is missing or unsafe")
    for candidate in sorted(root.glob("*/verification.json")):
        if candidate.is_symlink() or not candidate.is_file():
            raise P0BReadinessError("unsafe P0-B output verification path")
        try:
            if _read_json(candidate).get("verification_id") == verification_id:
                matches.append(candidate)
        except P0BReadinessError:
            raise
    if len(matches) != 1:
        raise P0BReadinessError("exactly one matching P0-B output verification is required")
    return matches[0]


def assess_independent_full_execution_readiness(
    run_path: Path,
    *,
    readiness_revision: str,
    scheduler_validation_id: str,
    output_request_id: str,
    output_readiness_id: str,
    runtime_request_id: str,
    runtime_reconciliation_id: str,
    runtime_status_id: str,
    runtime_verification_id: str,
    runtime_readiness_reconciliation_id: str,
    assessment_id: str,
    created_at: datetime | None = None,
) -> P0BFullExecutionReadiness:
    """Compose current P0-B evidence into one append-only readiness decision.

    The function only reads and validates existing records.  It deliberately
    recomputes which findings can be cleared from their current evidence so a
    stale runtime-readiness record cannot accidentally clear scheduler or
    output findings.
    """

    revision = _revision(readiness_revision)
    scheduler_validation_id = _safe_full_id(scheduler_validation_id, "scheduler validation ID")
    output_request_id = _safe_full_id(output_request_id, "output request ID")
    output_readiness_id = _safe_full_id(output_readiness_id, "output readiness ID")
    runtime_request_id = _safe_full_id(runtime_request_id, "runtime request ID")
    runtime_reconciliation_id = _safe_full_id(runtime_reconciliation_id, "runtime reconciliation ID")
    runtime_status_id = _safe_full_id(runtime_status_id, "runtime status ID")
    runtime_verification_id = _safe_full_id(runtime_verification_id, "runtime verification ID")
    runtime_readiness_reconciliation_id = _safe_full_id(runtime_readiness_reconciliation_id, "runtime readiness reconciliation ID")
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", assessment_id) is None:
        raise P0BReadinessError("unsafe full readiness assessment ID")
    base_path = run_path / f"independent-execution-readiness-{revision}.json"
    base = P0BExecutionReadiness.model_validate(_read_json(_required(base_path)))
    assert_execution_readiness_hash(base)
    if base.run_id != run_path.name:
        raise P0BReadinessError("base P0-B readiness run binding mismatch")
    target_passport = TargetCapabilityPassport.model_validate(
        _read_json(_required(run_path / "06-target-capability-passport.json"))
    )
    target_validation = _read_json(_required(run_path / "06-target-validation.json"))

    plan = DynamicWorkerExecutionPlan.model_validate(
        _read_json(_required(run_path / f"independent-dynamic-plan-{revision}.json"))
    )
    from cora.providers.mn5_slurm.dynamic import dynamic_worker_plan_hash
    if dynamic_worker_plan_hash(plan) != plan.canonical_hash or plan.run_id != run_path.name:
        raise P0BReadinessError("P0-B dynamic plan integrity or run binding is invalid")
    assignment = DynamicAssignmentManifest.model_validate(
        _read_json(_required(run_path / f"independent-assignment-manifest-{revision}.json"))
    )
    from cora.orchestration.dynamic import dynamic_assignment_manifest_hash
    assignment_hash = dynamic_assignment_manifest_hash(assignment)
    if assignment_hash != assignment.canonical_hash or assignment_hash != base.assignment.manifest_hash or assignment_hash != plan.assignment_manifest_sha256:
        raise P0BReadinessError("P0-B assignment manifest binding is invalid")
    script_path = _required(run_path / f"independent-slurm-script-{revision}.sh")
    if _sha256_file(script_path) != base.script_sha256:
        raise P0BReadinessError("P0-B Slurm script hash does not match readiness")

    from cora.providers.mn5_slurm.independent_scheduler import (
        P0BSchedulerValidationEvidence,
        assert_independent_scheduler_validation_hash,
    )
    scheduler_path = run_path / (_P0B_NAMESPACE + "-scheduler-validation") / f"{_safe_full_id(scheduler_validation_id, 'scheduler validation ID')}.json"
    scheduler = P0BSchedulerValidationEvidence.model_validate(_read_json(_required(scheduler_path)))
    assert_independent_scheduler_validation_hash(scheduler)
    scheduler_ok = (
        scheduler.status == "PASS"
        and scheduler.return_code == 0
        and scheduler.command == ("sbatch", "--test-only")
        and scheduler.run_id == run_path.name
        and scheduler.readiness_revision == revision
        and scheduler.readiness_hash == base.canonical_hash
        and scheduler.candidate_id == base.candidate_id
        and scheduler.blueprint_hash == base.blueprint_hash
        and scheduler.dynamic_plan_hash == plan.canonical_hash
        and scheduler.script_sha256 == base.script_sha256
        and scheduler.submission_attempts == 0
        and not scheduler.remote_writes_performed
        and not scheduler.application_executed
    )
    if not scheduler_ok:
        raise P0BReadinessError("P0-B scheduler validation is not a valid PASS for the selected plan")

    from cora.providers.mn5_slurm.independent_output import (
        P0BOutputReadinessEvidence,
        P0BOutputVerificationEvidence,
        assert_independent_output_readiness_hash,
        assert_independent_output_verification_hash,
        load_independent_output_request,
        validate_independent_output_request,
    )
    output_request = load_independent_output_request(run_path, output_request_id)
    validate_independent_output_request(run_path, output_request)
    output_path = run_path / (_P0B_NAMESPACE + "-output-preparation") / output_request_id / "readiness" / f"{_safe_full_id(output_readiness_id, 'output readiness ID')}.json"
    output_readiness = P0BOutputReadinessEvidence.model_validate(_read_json(_required(output_path)))
    assert_independent_output_readiness_hash(output_readiness)
    output_verification_path = _find_output_verification(run_path, output_request_id, output_readiness.output_verification_id)
    output_verification = P0BOutputVerificationEvidence.model_validate(_read_json(output_verification_path))
    assert_independent_output_verification_hash(output_verification)
    output_ok = (
        output_readiness.run_id == run_path.name
        and output_readiness.base_readiness_revision == revision
        and output_readiness.base_readiness_hash == base.canonical_hash
        and output_readiness.request_id == output_request.request_id
        and output_readiness.request_hash == output_request.canonical_hash
        and output_readiness.scheduler_validation_id == scheduler.validation_id
        and output_readiness.scheduler_validation_hash == scheduler.canonical_hash
        and output_readiness.output_directory_readiness == "VERIFIED"
        and output_readiness.scheduler_eligibility == "PASS"
        and output_verification.status == "PASS"
        and output_verification.verification_id == output_readiness.output_verification_id
        and output_verification.request_id == output_request.request_id
        and output_verification.request_hash == output_request.canonical_hash
        and output_verification.scheduler_validation_hash == scheduler.canonical_hash
    )
    if not output_ok:
        raise P0BReadinessError("P0-B output readiness is stale, failed, or mismatched")

    from cora.providers.mn5_slurm.runtime_validation import (
        RuntimeReadinessReconciliation,
        RuntimeValidationAuthorizationResult,
        RuntimeValidationEvidence,
        RuntimeValidationRequest,
        RuntimeValidationStatusEvidence,
        RuntimeValidationSubmissionEvidence,
        RuntimeValidationSubmissionReconciliation,
        assert_runtime_request_hash,
    )
    runtime_request = RuntimeValidationRequest.model_validate(_read_json(_required(
        run_path / "runtime-validation" / runtime_request_id / "request.json"
    )))
    assert_runtime_request_hash(runtime_request)
    runtime_root = run_path / "runtime-validation" / runtime_request_id
    authorization = RuntimeValidationAuthorizationResult.model_validate(_read_json(_required(runtime_root / "authorization-result.json")))
    _assert_composed_record_hash(authorization, "runtime authorization result")
    reconciliation_root = runtime_root / "reconciliations" / runtime_reconciliation_id
    reconciliation = RuntimeValidationSubmissionReconciliation.model_validate(_read_json(_required(reconciliation_root / "reconciliation.json")))
    _assert_composed_record_hash(reconciliation, "runtime submission reconciliation")
    reconciled_submission = RuntimeValidationSubmissionEvidence.model_validate(_read_json(_required(reconciliation_root / "reconciled-submission.json")))
    _assert_composed_record_hash(reconciled_submission, "reconciled runtime submission")
    status = RuntimeValidationStatusEvidence.model_validate(_read_json(_required(runtime_root / f"{_safe_full_id(runtime_status_id, 'runtime status ID')}.json")))
    _assert_composed_record_hash(status, "runtime status")
    verification = RuntimeValidationEvidence.model_validate(_read_json(_required(runtime_root / f"{_safe_full_id(runtime_verification_id, 'runtime verification ID')}.json")))
    _assert_composed_record_hash(verification, "runtime verification")
    runtime_reconciliation = RuntimeReadinessReconciliation.model_validate(_read_json(_required(
        runtime_root / f"{_safe_full_id(runtime_readiness_reconciliation_id, 'runtime readiness reconciliation ID')}.json"
    )))
    _assert_composed_record_hash(runtime_reconciliation, "runtime readiness reconciliation")

    source = base.source_contract
    artifact = base.artifact_readiness
    runtime_bindings_ok = (
        runtime_request.run_id == run_path.name
        and runtime_request.readiness_revision == revision
        and runtime_request.readiness_hash == base.canonical_hash
        and runtime_request.candidate_id == base.candidate_id
        and runtime_request.blueprint_id == base.blueprint_id
        and runtime_request.blueprint_hash == base.blueprint_hash
        and runtime_request.plan_id == plan.plan_id
        and runtime_request.plan_hash == plan.canonical_hash
        and runtime_request.assignment_manifest_hash == assignment_hash
        and runtime_request.scheduler_validation_id == scheduler.validation_id
        and runtime_request.scheduler_validation_hash == scheduler.canonical_hash
        and runtime_request.output_readiness_id == output_readiness.assessment_id
        and runtime_request.output_readiness_hash == output_readiness.canonical_hash
        and runtime_request.target_id == str(target_validation.get("target_id", ""))
        and runtime_request.target_host == str(target_validation.get("control_endpoint", ""))
        and runtime_request.target_user == str(target_validation.get("authenticated_user", ""))
        and runtime_request.account == plan.account
        and runtime_request.partition == plan.partition
        and runtime_request.qos == (plan.qos or "")
        and runtime_request.sif_sha256 == artifact.sif_sha256
        and runtime_request.dataset_sha256 == artifact.dataset_sha256
        and runtime_request.model_cache_inventory_sha256 == artifact.model_cache_target_inventory_sha256
        and authorization.status == "AUTHORIZED"
        and authorization.request_id == runtime_request.request_id
        and authorization.request_hash == runtime_request.canonical_hash
        and reconciliation.run_id == run_path.name
        and reconciliation.request_id == runtime_request.request_id
        and reconciliation.request_hash == runtime_request.canonical_hash
        and reconciliation.status == "RECONCILED"
        and bool(reconciliation.recovered_job_id)
        and all(reconciliation.provenance_checks.values())
        and reconciled_submission.status == "RECONCILED"
        and reconciled_submission.request_id == runtime_request.request_id
        and reconciled_submission.request_hash == runtime_request.canonical_hash
        and reconciled_submission.job_id == reconciliation.recovered_job_id
        and status.status_id == runtime_status_id
        and status.request_id == runtime_request.request_id
        and status.request_hash == runtime_request.canonical_hash
        and status.job_id == reconciliation.recovered_job_id
        and status.scheduler_state in {"COMPLETED", "COMPLETED+", "COMPLETING"}
        and status.exit_code in {"0:0", "0"}
        and not status.findings
        and verification.verification_id == runtime_verification_id
        and verification.request_id == runtime_request.request_id
        and verification.request_hash == runtime_request.canonical_hash
        and verification.job_id == reconciliation.recovered_job_id
        and verification.overall_status == "PASS"
        and verification.application_executed is True
        and verification.slurm_submission_attempts == 1
        and runtime_reconciliation.run_id == run_path.name
        and runtime_reconciliation.base_readiness_revision == revision
        and runtime_reconciliation.base_readiness_hash == base.canonical_hash
        and runtime_reconciliation.runtime_verification_id == verification.verification_id
        and runtime_reconciliation.runtime_verification_hash == verification.canonical_hash
        and {"COMPUTE_NODE_RUNTIME_UNVERIFIED", "MODEL_RUNTIME_LOAD_UNVERIFIED"}.issubset(runtime_reconciliation.cleared_findings)
    )
    if not runtime_bindings_ok:
        raise P0BReadinessError("P0-B runtime evidence is stale, failed, or mismatched")

    summary = verification.scientific_observation.get("summary", {})
    scientific_ok = (
        runtime_request.model_id == source.model_id == artifact.model_id
        and runtime_request.model_revision == source.model_revision == artifact.model_revision
        and runtime_request.dataset_sha256 == source.dataset_sha256 == artifact.dataset_sha256
        and summary.get("model") == source.model_id
        and summary.get("model_revision") == source.model_revision
        and summary.get("input_count") == 1
        and summary.get("output_count") == 1
        and summary.get("successful_items") == 1
        and summary.get("failed_items") == 0
        and summary.get("threads") == source.threads
    )
    if not scientific_ok:
        raise P0BReadinessError("runtime scientific evidence does not match the P0-B source contract")

    base_by_code = {item.code: item for item in base.findings}
    cleared: set[str] = set()
    if scheduler_ok:
        cleared.add("SCHEDULER_TEST_ONLY_REQUIRED")
    if output_ok:
        cleared.add("OUTPUT_PREPARATION_AUTHORIZATION_REQUIRED")
    if verification.overall_status == "PASS":
        cleared.update(("COMPUTE_NODE_RUNTIME_UNVERIFIED", "MODEL_RUNTIME_LOAD_UNVERIFIED"))
    cleared &= set(base_by_code)
    preserved = set(base_by_code) - cleared
    warnings = tuple(sorted(code for code in preserved if base_by_code[code].severity == "WARNING"))
    target_metadata = target_passport.provider_metadata
    structural_capacity_ok = (
        target_validation.get("status") == "PASS"
        and target_validation.get("scheduler_status") == "VERIFIED"
        and target_validation.get("target_id") == target_metadata.get("target_id")
        and target_validation.get("account") == plan.account == target_metadata.get("live_account")
        and target_validation.get("default_partition") == plan.partition
        and plan.partition in tuple(target_validation.get("partitions") or ())
        and target_validation.get("default_qos") == plan.qos
        and plan.qos in tuple(target_validation.get("qos") or ())
        and target_passport.verification_status == "LIVE_READ_ONLY_VERIFIED"
        and "SLURM" in target_passport.scheduler
        and target_passport.cpu.available is True
        and target_metadata.get("scheduler_independent_units") == "true"
        and scheduler_ok
    )
    capacity_stage = (
        "PRE_SUBMISSION_STRUCTURAL_FEASIBILITY_VERIFIED"
        if structural_capacity_ok
        else "STRUCTURAL_FEASIBILITY_UNVERIFIED"
    )
    structural_capacity_status = "VERIFIED" if structural_capacity_ok else "UNVERIFIED"
    allocation_capacity_status = "UNVERIFIED"
    pending_authorization = tuple(
        sorted(code for code in preserved if code == "EXECUTION_AUTHORIZATION_REQUIRED")
    )
    post_allocation_requirements = tuple(
        sorted(code for code in preserved if code == "NODE_CAPACITY_UNVERIFIED")
    )
    pre_submission_blockers = {
        code
        for code in preserved
        if base_by_code[code].severity == "BLOCKER"
        and code not in set(pending_authorization)
        and code not in set(post_allocation_requirements)
    }
    if not structural_capacity_ok and "NODE_CAPACITY_UNVERIFIED" in preserved:
        pre_submission_blockers.add("NODE_CAPACITY_UNVERIFIED")
    blockers = tuple(sorted(pre_submission_blockers))
    full_capacity_verified = False
    runtime_nodes = verification.node_identity.get("slurm_nodelist")
    runtime_cpus = verification.node_identity.get("slurm_cpus_per_task")
    resource_assessment = {
        "requested_nodes": plan.nodes,
        "requested_tasks": plan.tasks,
        "requested_tasks_per_node": plan.tasks_per_node,
        "requested_cpus_per_task": plan.cpus_per_task,
        "derived_memory_per_node_gb": plan.derived_memory_per_node_gb,
        "derived_memory_aggregate_gb": plan.derived_memory_aggregate_gb,
        "memory_allocation_mode": plan.memory_allocation_mode,
        "scheduler_eligibility": scheduler.status,
        "runtime_smoke_nodes_observed": runtime_nodes,
        "runtime_smoke_cpus_per_task_observed": runtime_cpus,
        "runtime_smoke_node_list": status.node_list,
        "runtime_smoke_requested_cpus": status.requested_cpus,
        "runtime_smoke_allocated_cpus": status.allocated_cpus,
        "runtime_smoke_requested_memory": status.requested_memory,
        "runtime_smoke_scheduler_state": status.scheduler_state,
        "target_account": plan.account,
        "target_partition": plan.partition,
        "target_qos": plan.qos,
        "target_partition_structurally_available": plan.partition in tuple(target_validation.get("partitions") or ()),
        "target_qos_permitted": plan.qos in tuple(target_validation.get("qos") or ()),
        "structural_feasibility_verified": structural_capacity_ok,
        "allocation_capacity_verified": False,
        "full_requested_capacity_verified": full_capacity_verified,
    }
    checks = (
        P0BReadinessCheck(
            name="scheduler_validation",
            passed=True,
            message="P0-B script was accepted by sbatch --test-only",
            evidence=(_P0B_NAMESPACE + "-scheduler-validation/" + scheduler.validation_id + ".json",),
        ),
        P0BReadinessCheck(
            name="output_preparation",
            passed=True,
            message="run-scoped results and log directories were independently verified",
            evidence=(_P0B_NAMESPACE + "-output-preparation/" + output_request_id + "/readiness/" + output_readiness_id + ".json",),
        ),
        P0BReadinessCheck(
            name="runtime_submission_reconciliation",
            passed=True,
            message="the UNKNOWN runtime submission was reconciled to one completed Slurm job",
            evidence=("runtime-validation/" + runtime_request_id + "/reconciliations/" + runtime_reconciliation_id + "/reconciliation.json",),
        ),
        P0BReadinessCheck(
            name="runtime_scientific_verification",
            passed=scientific_ok,
            message="one-record offline model loading and inference evidence matches the frozen P0-B contract",
            evidence=("runtime-validation/" + runtime_request_id + "/" + runtime_verification_id + ".json",),
        ),
        P0BReadinessCheck(
            name="full_requested_capacity",
            passed=False,
            message="the one-node four-CPU smoke allocation does not establish the two-node 35-worker capacity contract; verify actual allocation before accepting execution results",
            evidence=("independent-dynamic-plan-" + revision + ".json", "runtime-validation/" + runtime_request_id + "/" + runtime_verification_id + ".json"),
        ),
        P0BReadinessCheck(
            name="structural_capacity",
            passed=structural_capacity_ok,
            message="target account, partition, QoS, scheduler eligibility, and exact resource contract are structurally bound for pre-submission review",
            evidence=("06-target-capability-passport.json", "06-target-validation.json", _P0B_NAMESPACE + "-scheduler-validation/" + scheduler.validation_id + ".json"),
        ),
        P0BReadinessCheck(
            name="warning_severity",
            passed=True,
            message="source/image and source/target resource non-equivalence findings remain warnings and do not create additional blockers",
            evidence=tuple(sorted(warnings)),
        ),
    )
    limitations = (
        "one-node four-CPU runtime smoke evidence is not equivalent to the requested two-node, 35-worker allocation",
        "actual allocated nodes, placement, and effective capacity remain mandatory post-allocation checks",
        "full execution authorization has not been issued",
        "source-to-image build attestation remains unestablished",
    )
    final_status = "BLOCKED" if blockers else "READY_WITH_RUNTIME_GUARDS"
    eligibility = "NOT_ELIGIBLE" if blockers else "ELIGIBLE_WITH_RUNTIME_GUARDS"
    findings = tuple(base_by_code[code] for code in sorted(preserved))
    value = P0BFullExecutionReadiness(
        assessment_id=assessment_id,
        run_id=run_path.name,
        base_readiness_revision=revision,
        base_readiness_id=base.readiness_id,
        base_readiness_hash=base.canonical_hash or "0" * 64,
        candidate_id=base.candidate_id,
        blueprint_id=base.blueprint_id,
        blueprint_hash=base.blueprint_hash,
        dynamic_plan_id=plan.plan_id,
        dynamic_plan_hash=plan.canonical_hash or "0" * 64,
        script_sha256=base.script_sha256 or "0" * 64,
        scheduler_validation_id=scheduler.validation_id,
        scheduler_validation_hash=scheduler.canonical_hash or "0" * 64,
        scheduler_eligibility=scheduler.status,
        output_readiness_id=output_readiness.assessment_id,
        output_readiness_hash=output_readiness.canonical_hash or "0" * 64,
        output_directory_readiness=output_readiness.output_directory_readiness,
        runtime_request_id=runtime_request.request_id,
        runtime_request_hash=runtime_request.canonical_hash or "0" * 64,
        runtime_reconciliation_id=reconciliation.reconciliation_id,
        runtime_reconciliation_hash=reconciliation.canonical_hash or "0" * 64,
        runtime_status_id=status.status_id,
        runtime_status_hash=status.canonical_hash or "0" * 64,
        runtime_verification_id=verification.verification_id,
        runtime_verification_hash=verification.canonical_hash or "0" * 64,
        runtime_readiness_reconciliation_id=runtime_reconciliation.reconciliation_id,
        runtime_readiness_reconciliation_hash=runtime_reconciliation.canonical_hash or "0" * 64,
        job_id=reconciliation.recovered_job_id or "unknown",
        base_readiness_status=base.readiness_status,
        runtime_readiness="PASS",
        execution_authorization_status=base.execution_authorization_status,
        authorization_eligibility=eligibility,
        readiness_status=final_status,
        execution_readiness=final_status,
        cleared_findings=tuple(sorted(cleared)),
        preserved_findings=tuple(sorted(preserved)),
        warnings=warnings,
        blockers=blockers,
        capacity_stage=capacity_stage,
        structural_capacity_status=structural_capacity_status,
        allocation_capacity_status=allocation_capacity_status,
        pre_submission_blockers=blockers,
        post_allocation_requirements=post_allocation_requirements,
        pending_authorization=pending_authorization,
        resource_assessment=resource_assessment,
        checks=checks,
        findings=findings,
        provenance=(
            f"independent-execution-readiness-{revision}.json",
            f"independent-dynamic-plan-{revision}.json",
            f"independent-slurm-script-{revision}.sh",
            f"{_P0B_NAMESPACE}-scheduler-validation/{scheduler.validation_id}.json",
            f"{_P0B_NAMESPACE}-output-preparation/{output_request_id}/readiness/{output_readiness_id}.json",
            f"runtime-validation/{runtime_request_id}/request.json",
            f"runtime-validation/{runtime_request_id}/reconciliations/{runtime_reconciliation_id}/reconciliation.json",
            f"runtime-validation/{runtime_request_id}/{runtime_status_id}.json",
            f"runtime-validation/{runtime_request_id}/{runtime_verification_id}.json",
            f"runtime-validation/{runtime_request_id}/{runtime_readiness_reconciliation_id}.json",
        ),
        limitations=limitations,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return value.model_copy(update={"canonical_hash": full_execution_readiness_hash(value)})


def write_full_execution_readiness(run_path: Path, value: P0BFullExecutionReadiness) -> Path:
    if value.run_id != run_path.name:
        raise P0BReadinessError("full P0-B readiness run binding mismatch")
    assert_full_execution_readiness_hash(value)
    namespace = run_path / (_P0B_NAMESPACE + "-full-execution-readiness")
    if namespace.is_symlink():
        raise P0BReadinessError("P0-B full-readiness namespace is a symlink")
    namespace.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = namespace / f"{value.assessment_id}.json"
    if path.exists() or path.is_symlink():
        raise P0BReadinessError("P0-B full-readiness assessment already exists")
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise P0BReadinessError(f"invalid P0-B evidence JSON: {path}") from exc


def _required(path: Path) -> Path:
    if path.is_symlink() or not path.is_file():
        raise P0BReadinessError(f"required P0-B evidence missing or unsafe: {path}")
    return path


def _sha256_file(path: Path) -> str:
    import hashlib

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _flag(args: tuple[str, ...], name: str) -> str:
    try:
        index = args.index(name)
        return args[index + 1]
    except (ValueError, IndexError) as exc:
        raise P0BReadinessError(f"source application argument is missing: {name}") from exc


def _int_flag(args: tuple[str, ...], name: str) -> int:
    try:
        return int(_flag(args, name))
    except ValueError as exc:
        raise P0BReadinessError(f"source application argument is not an integer: {name}") from exc


def _grouping_bound(candidate: Any) -> int:
    for assumption in candidate.semantic_assumptions:
        match = re.fullmatch(r"grouping bound is (\d+) logical units per scheduler unit", assumption)
        if match:
            return int(match.group(1))
    raise P0BReadinessError("selected grouped candidate has no explicit grouping bound")


def _memory_gib(value: str) -> float:
    match = re.fullmatch(r"\s*([0-9]+(?:\.[0-9]+)?)\s*([KMGT]i?B?|[KMGT])\s*", value)
    if not match:
        raise P0BReadinessError(f"unsupported memory quantity in source contract: {value}")
    amount = float(match.group(1))
    unit = match.group(2).upper()
    factors = {
        "K": 1 / (1024 ** 2), "KB": 1 / (1024 ** 2), "KI": 1 / (1024 ** 2), "KIB": 1 / (1024 ** 2),
        "M": 1 / 1024, "MB": 1 / 1024, "MI": 1 / 1024, "MIB": 1 / 1024,
        "G": 1, "GB": 1, "GI": 1, "GIB": 1,
        "T": 1024, "TB": 1024, "TI": 1024, "TIB": 1024,
    }
    if unit not in factors:
        raise P0BReadinessError(f"unsupported memory unit in source contract: {value}")
    return amount * factors[unit]


def _resolve_mn5_memory_policy_evidence(
    run_path: Path,
    *,
    target: TargetCapabilityPassport,
    target_validation: ProviderValidationReport,
    candidate_id: str,
    blueprint_hash: str,
    partition: str | None,
) -> tuple[str | None, tuple[str, ...]]:
    """Resolve the documented MN5 memory mode without guessing other targets."""

    metadata = target.provider_metadata
    is_mn5 = metadata.get("target_id") == "mn5" or target.passport_id.startswith("target:mn5:")
    if not is_mn5:
        return None, ()
    if partition != "gpp":
        raise P0BReadinessError("MN5 implicit memory policy is only established for the gpp partition")
    if (
        metadata.get("memory_allocation_policy") != "CPU_DERIVED"
        or metadata.get("explicit_memory_request_supported") != "false"
        or metadata.get("explicit_memory_request_required") != "false"
    ):
        raise P0BReadinessError("MN5 GPP memory policy is not documented as implicit CPU-derived allocation")
    namespace = run_path / ("p" + "0b" + "-scheduler-validation")
    if namespace.is_symlink() or not namespace.is_dir():
        raise P0BReadinessError("captured MN5 scheduler memory-policy evidence is unavailable")
    matches: list[Path] = []
    for evidence_path in sorted(namespace.glob("*.json")):
        if evidence_path.is_symlink() or not evidence_path.is_file():
            raise P0BReadinessError("unsafe P0-B scheduler validation evidence path")
        try:
            evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
            observed_hash = evidence.get("canonical_hash")
            payload = dict(evidence)
            payload.pop("canonical_hash", None)
            if isinstance(payload.get("validated_at"), str):
                payload["validated_at"] = datetime.fromisoformat(payload["validated_at"].replace("Z", "+00:00"))
            if not observed_hash or sha256_digest(payload) != observed_hash:
                raise P0BReadinessError("captured scheduler memory-policy evidence hash is invalid")
        except P0BReadinessError:
            raise
        except Exception as exc:
            raise P0BReadinessError("captured scheduler memory-policy evidence is malformed") from exc
        if (
            evidence.get("run_id") != run_path.name
            or evidence.get("candidate_id") != candidate_id
            or evidence.get("blueprint_hash") != blueprint_hash
            or evidence.get("target_id") != target_validation.target_id
            or evidence.get("target_control_endpoint") != target_validation.control_endpoint
            or evidence.get("target_authenticated_user") != target_validation.authenticated_user
            or evidence.get("command") != ["sbatch", "--test-only"]
        ):
            continue
        stderr = str(evidence.get("stderr", ""))
        if re.search(
            r"memory is automatically set for each asked cpu.*GPP:\s*2G/core by default",
            stderr,
            flags=re.IGNORECASE | re.DOTALL,
        ):
            matches.append(evidence_path)
    if not matches:
        raise P0BReadinessError("captured MN5 GPP implicit memory-policy response is unavailable")
    return (
        "MN5_GPP_IMPLICIT_CPU_DERIVED",
        tuple("p" + "0b" + "-scheduler-validation/" + path.name for path in matches),
    )
def _load_core(run_path: Path) -> tuple[
    ExecutionBlueprint,
    ArtifactManifest,
    ArtifactResolutionPlan,
    TargetCapabilityPassport,
    ProviderValidationReport,
    CloudWorkloadSnapshot,
    SemanticAnalysisResult,
    dict[str, Any],
    dict[str, Any],
]:
    blueprint = ExecutionBlueprint.model_validate(_read_json(_required(run_path / "11-execution-blueprint.json")))
    try:
        assert_blueprint_hash(blueprint)
    except Exception as exc:
        raise P0BReadinessError("selected blueprint integrity validation failed") from exc
    manifest = ArtifactManifest.model_validate(_read_json(_required(run_path / "05-artifact-manifest.json")))
    resolution = ArtifactResolutionPlan.model_validate(_read_json(_required(run_path / "05-artifact-resolution-plan.json")))
    target = TargetCapabilityPassport.model_validate(_read_json(_required(run_path / "06-target-capability-passport.json")))
    target_validation = ProviderValidationReport.model_validate(_read_json(_required(run_path / "06-target-validation.json")))
    snapshot = CloudWorkloadSnapshot.model_validate(_read_json(_required(run_path / "01-source-snapshot.json")))
    analysis = SemanticAnalysisResult.model_validate(_read_json(_required(run_path / "04-semantic-analysis.json")))
    run_metadata = _read_json(_required(run_path / "00-run.json"))
    selection = _read_json(_required(run_path / "11-candidate-selection.json"))
    return blueprint, manifest, resolution, target, target_validation, snapshot, analysis, run_metadata, selection


def _validate_semantics(
    repo_root: Path,
    run_path: Path,
    snapshot: CloudWorkloadSnapshot,
    analysis: SemanticAnalysisResult,
) -> tuple[ApplicationSemanticDescriptor, SemanticSourceBinding]:
    validation = _read_json(_required(run_path / "02-application-semantic-evidence-validation.json"))
    if validation.get("status") != "PASS":
        raise P0BReadinessError("application semantic evidence validation is not PASS")
    evidence_path = repo_root / str(validation.get("evidence_path", ""))
    bundle = ApplicationSemanticEvidenceBundle.model_validate(_read_json(_required(evidence_path)))
    if bundle.source_binding.source_revision != validation.get("source_binding", "").split("source_revision='")[-1].split("'")[0]:
        raise P0BReadinessError("application semantic source revision binding is inconsistent")
    if not source_binding_is_fresh(bundle.source_binding, repo_root, bundle.source_binding.source_revision):
        raise P0BReadinessError("application semantic source binding is stale")
    descriptor = resolve_application_semantics(bundle)
    recorded = ApplicationSemanticDescriptor.model_validate(_read_json(_required(run_path / "03-application-semantic-descriptor.json")))
    # ``cmd_analyze`` records an additional run-local limitation describing
    # the partial runtime observation.  That provenance note is intentionally
    # not part of the resolver's semantic output.  Compare every semantic
    # field exactly and require the stored record to retain all resolver
    # limitations, while allowing it to retain additional evidence-specific
    # limitations.  This avoids accepting changed semantics and avoids a
    # false mismatch caused by descriptive provenance metadata.
    resolved_fields = descriptor.model_dump(mode="python")
    recorded_fields = recorded.model_dump(mode="python")
    resolved_limitations = set(resolved_fields.pop("limitations", ()))
    recorded_limitations = set(recorded_fields.pop("limitations", ()))
    if resolved_fields != recorded_fields or not resolved_limitations.issubset(recorded_limitations):
        raise P0BReadinessError("application semantic descriptor is not reproducible from validated evidence")
    if descriptor.resolution_status.value != "RESOLVED" or descriptor.semantic_class != "DYNAMIC_INDEPENDENT":
        raise P0BReadinessError("validated application semantics are not resolved dynamic independent work")
    if analysis.status.value != "COMPLETE" or analysis.semantic_class != "DYNAMIC_INDEPENDENT":
        raise P0BReadinessError("runtime semantic analysis does not match the application evidence")
    if analysis.workload_ir is None or analysis.workload_ir.decomposition.value != "DYNAMIC_ITEMS":
        raise P0BReadinessError("workload IR does not describe dynamic items")
    if snapshot.snapshot_id != str(validation.get("snapshot_id")):
        raise P0BReadinessError("application evidence is bound to a different source snapshot")
    return descriptor, bundle.source_binding


def _source_contract(
    repo_root: Path,
    run_path: Path,
    snapshot: CloudWorkloadSnapshot,
    analysis: SemanticAnalysisResult,
    manifest: ArtifactManifest,
    descriptor: ApplicationSemanticDescriptor,
    source_binding: SemanticSourceBinding,
) -> P0BSourceContract:
    raw_facts = snapshot.source_metadata.get("kubernetes_facts")
    if not raw_facts:
        raise P0BReadinessError("source snapshot has no Kubernetes facts")
    facts = json.loads(raw_facts)
    controller = facts.get("controller") or {}
    containers = controller.get("containers") or []
    if not containers:
        pods = facts.get("pods") or []
        containers = (pods[0].get("containers") or []) if pods else []
    if not containers:
        raise P0BReadinessError("source facts contain no application container")
    container = containers[0]
    args = tuple(str(value) for value in container.get("args", ()))
    command = tuple(str(value) for value in container.get("command", ()))
    if not command:
        command = ("python", "-m", "app.inference")
    dataset = next((item for item in manifest.artifacts if item.artifact_type == "dataset_input"), None)
    model = next((item for item in manifest.artifacts if item.artifact_type == "model"), None)
    image = next((item for item in manifest.artifacts if item.artifact_type == "container_image"), None)
    if not dataset or not model or not image:
        raise P0BReadinessError("P0-B artifact manifest lacks dataset, model, or container evidence")
    source = _read_json(_required(run_path / "00-run.json"))["source"]
    expected_snapshot_id = (
        f"kubernetes:{source['namespace']}:{source['kind']}:{source['name']}"
    )
    if snapshot.snapshot_id != expected_snapshot_id:
        raise P0BReadinessError("source snapshot identity does not match the active run source")
    if snapshot.namespace_or_scope != source["namespace"]:
        raise P0BReadinessError("source snapshot namespace does not match the active run source")
    if snapshot.source_platform.upper() != "KUBERNETES":
        raise P0BReadinessError("P0-B readiness requires a Kubernetes source snapshot")
    return P0BSourceContract(
        source_snapshot_id=snapshot.snapshot_id,
        source_namespace=str(source["namespace"]),
        source_kind=str(source["kind"]),
        source_name=str(source["name"]),
        source_uid=str(source["uid"]),
        source_revision=source_binding.source_revision,
        source_hash=source_binding.source_hash,
        application_contract_path=source_binding.contract_path,
        application_contract_hash=source_binding.contract_hash,
        image_reference=str(container["image"]),
        image_config_digest=str(image.metadata.get("deployed_image_config_digest", "")),
        input_path=_flag(args, "--input"),
        output_path=_flag(args, "--output"),
        cache_dir=_flag(args, "--cache-dir"),
        dataset_sha256=str(dataset.metadata.get("verified_source_sha256") or dataset.digest),
        dataset_record_count=int(dataset.metadata.get("record_count", "0")),
        model_id=model.logical_name,
        model_revision=_flag(args, "--model-revision"),
        batch_size=_int_flag(args, "--batch-size"),
        max_new_tokens=_int_flag(args, "--max-new-tokens"),
        seed=_int_flag(args, "--seed"),
        threads=_int_flag(args, "--threads"),
        cpu_request=int(str(container.get("resource_requests", {}).get("cpu", "0"))),
        cpu_limit=int(str(container.get("resource_limits", {}).get("cpu", "0"))),
        memory_request=str(container.get("resource_requests", {}).get("memory", "")),
        memory_limit=str(container.get("resource_limits", {}).get("memory", "")),
        completion_semantics=analysis.workload_ir.completion_semantics.value,
        ordering_requirement=descriptor.ordering_requirement or "UNRESOLVED",
        semantic_class=descriptor.semantic_class,
    )


def _artifact_readiness(
    run_path: Path,
    blueprint: ExecutionBlueprint,
    manifest: ArtifactManifest,
    resolution: ArtifactResolutionPlan,
    target: TargetCapabilityPassport,
    *,
    conversion_attempt_id: str,
    sif_staging_attempt_id: str,
    dataset_staging_request_id: str,
    dataset_staging_attempt_id: str,
    model_staging_request_id: str,
    model_staging_attempt_id: str,
    hf_adaptation_id: str,
    hf_publication_attempt_id: str,
    hf_verification_attempt_id: str,
) -> P0BArtifactReadiness:
    if resolution.status is not ArtifactResolutionStatus.RESOLVED:
        raise P0BReadinessError("artifact resolution plan is not RESOLVED")
    stage_context = load_staging_context(run_path, conversion_attempt_id)
    stage_request = load_staging_request(run_path)
    stage_auth = load_staging_authorization(run_path)
    stage_result = load_staging_authorization_result(run_path)
    expected_stage_result = authorize_staging_request(stage_context, stage_request, stage_auth)
    if expected_stage_result != stage_result or stage_result.status is not StagingAuthorizationStatus.AUTHORIZED:
        raise P0BReadinessError("SIF staging authorization is stale or mismatched")
    stage_attempt = load_staging_evidence(run_path, sif_staging_attempt_id)
    stage_verification = StagingVerificationEvidence.model_validate(_read_json(_required(
        run_path / "artifact-staging" / sif_staging_attempt_id / "target-verification.json"
    )))
    if (
        stage_attempt.status is not StagingAttemptStatus.SUCCEEDED
        or stage_attempt.run_id != run_path.name
        or stage_attempt.staging_request_id != stage_request.staging_request_id
        or stage_verification.status.value != "PASS"
        or stage_verification.attempt_id != sif_staging_attempt_id
        or stage_verification.run_id != run_path.name
        or stage_verification.staging_request_id != stage_request.staging_request_id
        or stage_verification.destination_path != stage_request.destination_path
    ):
        raise P0BReadinessError("verified SIF staging evidence is incomplete")
    if stage_verification.target_sha256 != stage_request.source_sif_sha256:
        raise P0BReadinessError("target SIF hash does not match the verified source SIF")

    artifacts = {item.artifact.artifact_type: item.artifact for item in resolution.items}
    dataset = artifacts.get("dataset_input")
    model = artifacts.get("model")
    if dataset is None or model is None:
        raise P0BReadinessError("artifact resolution does not contain dataset and model entries")

    def verify_private(request_id: str, attempt_id: str, artifact: Any, expected_kind: str) -> PrivateArtifactStagingVerification:
        context = load_private_artifact_staging_context(run_path, artifact.artifact_id)
        request = load_private_staging_request(run_path, request_id)
        authorization = load_private_staging_authorization(run_path, request_id)
        result = load_private_staging_authorization_result(run_path, request_id)
        expected = authorize_private_artifact_staging(context, request, authorization)
        if expected != result or result.status is not PrivateStagingAuthorizationStatus.AUTHORIZED:
            raise P0BReadinessError(f"{expected_kind} staging authorization is stale or mismatched")
        verification = PrivateArtifactStagingVerification.model_validate(_read_json(_required(
            run_path / "private-artifact-staging" / request_id / attempt_id / "verification.json"
        )))
        if verification.status != "PASS" or verification.request_id != request_id or verification.attempt_id != attempt_id:
            raise P0BReadinessError(f"{expected_kind} target verification is incomplete")
        if verification.source_sha256 != request.source_sha256:
            raise P0BReadinessError(f"{expected_kind} source hash binding mismatch")
        return verification

    dataset_verification = verify_private(dataset_staging_request_id, dataset_staging_attempt_id, dataset, "dataset")
    model_verification = verify_private(model_staging_request_id, model_staging_attempt_id, model, "model")
    hf_context = load_huggingface_cache_context(
        run_path,
        model_staging_request_id=model_staging_request_id,
        model_staging_attempt_id=model_staging_attempt_id,
    )
    hf_request = load_huggingface_cache_request(run_path, hf_adaptation_id)
    validate_huggingface_cache_request(hf_context, hf_request)
    publication = validate_huggingface_cache_publication(run_path, hf_request, hf_publication_attempt_id)
    if publication.status != "SUCCEEDED":
        raise P0BReadinessError("Hugging Face cache publication is not SUCCEEDED")
    cache_verification = HuggingFaceCacheVerificationEvidence.model_validate(_read_json(_required(
        run_path / "huggingface-cache-adaptation" / hf_adaptation_id / hf_verification_attempt_id / "verification.json"
    )))
    if cache_verification.status != "PASS" or cache_verification.request_hash != hf_request.canonical_hash:
        raise P0BReadinessError("Hugging Face cache verification is stale or mismatched")
    if cache_verification.target_inventory_sha256 != publication.observed_inventory_sha256:
        raise P0BReadinessError("Hugging Face target inventory does not match publication evidence")
    if cache_verification.model_revision != hf_request.model_revision or cache_verification.model_id != hf_request.model_id:
        raise P0BReadinessError("Hugging Face model identity binding mismatch")

    if (
        stage_request.run_id != run_path.name
        or stage_request.artifact_manifest_id != manifest.manifest_id
        or stage_request.artifact_resolution_plan_id != resolution.plan_id
        or stage_request.blueprint_id != blueprint.blueprint_id
        or stage_request.candidate_id != blueprint.selected_candidate.candidate_id
        or stage_request.source_artifact_id != artifacts["container_image"].artifact_id
        or stage_request.blueprint_hash != blueprint.canonical_hash
        or dataset_verification.blueprint_hash != blueprint.canonical_hash
        or model_verification.blueprint_hash != blueprint.canonical_hash
    ):
        raise P0BReadinessError("artifact verification is bound to a different blueprint")
    for verified_artifact in (artifacts["container_image"], dataset, model):
        expected_passport = verified_artifact.metadata.get("target_capability_passport_id")
        if expected_passport and expected_passport != target.passport_id:
            raise P0BReadinessError("artifact evidence is bound to a different target capability passport")
    for request_id, artifact, expected_type in (
        (dataset_staging_request_id, dataset, "dataset_input"),
        (model_staging_request_id, model, "model"),
    ):
        request = load_private_staging_request(run_path, request_id)
        if (
            request.run_id != run_path.name
            or request.request_id != request_id
            or request.artifact_id != artifact.artifact_id
            or request.artifact_type != expected_type
            or request.artifact_manifest_id != manifest.manifest_id
            or request.artifact_resolution_plan_id != resolution.plan_id
            or request.blueprint_id != blueprint.blueprint_id
            or request.candidate_id != blueprint.selected_candidate.candidate_id
            or request.blueprint_hash != blueprint.canonical_hash
            or request.target_identity != stage_request.target_identity
        ):
            raise P0BReadinessError(f"{expected_type} staging request is not bound to the active run")
    expected_target_identity = target.provider_metadata.get("live_target_identity")
    # The SIF request is the independently verified control-target identity;
    # the passport metadata must not silently point at a different endpoint.
    if expected_target_identity and expected_target_identity != stage_request.target_identity:
        raise P0BReadinessError("artifact target identity does not match the target passport")
    if stage_verification.target_identity != stage_request.target_identity:
        raise P0BReadinessError("SIF target identity binding mismatch")
    return P0BArtifactReadiness(
        status="PASS",
        sif_target_path=stage_request.destination_path,
        sif_sha256=stage_verification.target_sha256 or "0" * 64,
        dataset_target_path=dataset_verification.target_path,
        dataset_sha256=dataset_verification.target_sha256 or "0" * 64,
        model_id=hf_request.model_id,
        model_revision=hf_request.model_revision,
        model_archive_sha256=model_verification.source_sha256,
        model_source_inventory_sha256=hf_request.source_inventory_sha256,
        model_cache_root=hf_request.cache_root,
        model_cache_snapshot=hf_request.snapshot_directory,
        model_cache_target_inventory_sha256=cache_verification.target_inventory_sha256 or "0" * 64,
        evidence=(
            "artifact-staging/" + sif_staging_attempt_id + "/target-verification.json",
            "private-artifact-staging/" + dataset_staging_request_id + "/" + dataset_staging_attempt_id + "/verification.json",
            "private-artifact-staging/" + model_staging_request_id + "/" + model_staging_attempt_id + "/verification.json",
            "huggingface-cache-adaptation/" + hf_adaptation_id + "/" + hf_verification_attempt_id + "/verification.json",
        ),
    )


def compile_independent_execution_readiness(
    run_path: Path,
    *,
    repo_root: Path,
    conversion_attempt_id: str,
    sif_staging_attempt_id: str,
    dataset_staging_request_id: str,
    dataset_staging_attempt_id: str,
    model_staging_request_id: str,
    model_staging_attempt_id: str,
    hf_adaptation_id: str,
    hf_publication_attempt_id: str,
    hf_verification_attempt_id: str,
    walltime: str | None,
    tasks_per_node: int | None,
    execution_attempt_id: str | None = None,
    created_at: datetime | None = None,
) -> tuple[P0BExecutionReadiness, DynamicInputManifest, DynamicAssignmentManifest, DynamicWorkerExecutionPlan, DynamicWorkerRenderResult]:
    created = created_at or datetime.now(timezone.utc)
    attempt = execution_attempt_id or f"independent-{created.strftime('%Y%m%dT%H%M%S%fZ')}"
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", attempt) is None:
        raise P0BReadinessError("execution attempt ID is unsafe")
    blueprint, manifest, resolution, target, target_validation, snapshot, analysis, run_metadata, selection = _load_core(run_path)
    if str(run_metadata.get("run_id")) != run_path.name:
        raise P0BReadinessError("run metadata identity mismatch")
    candidate = blueprint.selected_candidate
    if candidate.candidate_family is not CandidateFamily.GROUPED_INDEPENDENT_UNITS:
        raise P0BReadinessError("selected P0-B architecture is not GROUPED_INDEPENDENT_UNITS")
    if selection.get("selection", {}).get("selected_candidate_id") != candidate.candidate_id:
        raise P0BReadinessError("candidate selection does not match the blueprint")
    if candidate.artifact_plan_reference != resolution.plan_id:
        raise P0BReadinessError("selected candidate is bound to a different artifact resolution plan")
    descriptor, source_binding = _validate_semantics(repo_root, run_path, snapshot, analysis)
    source_contract = _source_contract(repo_root, run_path, snapshot, analysis, manifest, descriptor, source_binding)
    artifact_readiness = _artifact_readiness(
        run_path,
        blueprint,
        manifest,
        resolution,
        target,
        conversion_attempt_id=conversion_attempt_id,
        sif_staging_attempt_id=sif_staging_attempt_id,
        dataset_staging_request_id=dataset_staging_request_id,
        dataset_staging_attempt_id=dataset_staging_attempt_id,
        model_staging_request_id=model_staging_request_id,
        model_staging_attempt_id=model_staging_attempt_id,
        hf_adaptation_id=hf_adaptation_id,
        hf_publication_attempt_id=hf_publication_attempt_id,
        hf_verification_attempt_id=hf_verification_attempt_id,
    )
    if artifact_readiness.dataset_sha256 != source_contract.dataset_sha256:
        raise P0BReadinessError("verified dataset artifact is not bound to the source application contract")
    if (
        artifact_readiness.model_id != source_contract.model_id
        or artifact_readiness.model_revision != source_contract.model_revision
    ):
        raise P0BReadinessError("verified model artifact is not bound to the source application contract")
    if (
        target.provider_metadata.get("scheduler_independent_units") != "true"
        and "GROUPED_INDEPENDENT_UNITS" not in target.supported_parallelism
    ):
        raise P0BReadinessError("target capability evidence does not establish independent scheduler units")
    dataset_path = Path(next(
        item.artifact.metadata["verified_materialized_reference"]
        for item in resolution.items if item.artifact.artifact_type == "dataset_input"
    ))
    if not dataset_path.is_file() or _sha256_file(dataset_path) != source_contract.dataset_sha256:
        raise P0BReadinessError("verified dataset bytes are unavailable or changed")
    source_contract_hash = source_contract.application_contract_hash
    grouping_bound = _grouping_bound(candidate)
    worker_count = math.ceil(source_contract.dataset_record_count / grouping_bound)
    input_manifest = materialize_jsonl_input(
        dataset_path,
        run_id=run_path.name,
        source_snapshot_id=snapshot.snapshot_id,
        input_reference=artifact_readiness.dataset_target_path,
        expected_sha256=source_contract.dataset_sha256,
        expected_output_id_field="id",
        model_identity=source_contract.model_id,
        model_revision=source_contract.model_revision,
        scientific_contract_id="llm-batch-inference-application-semantics",
        scientific_contract_hash=source_contract_hash,
        created_at=created,
    )
    if len(input_manifest.items) != source_contract.dataset_record_count:
        raise P0BReadinessError("materialized input cardinality does not match source evidence")
    assignment = build_dynamic_assignment_manifest(
        input_manifest,
        worker_count=worker_count,
        assignment_strategy="CONTIGUOUS_GROUPS",
        created_at=created,
    )
    validate_dynamic_assignment_manifest(input_manifest, assignment)
    assigned = [item for worker in assignment.workers for item in worker.item_ids]
    exact_once = len(assigned) == len(set(assigned)) == len(input_manifest.items) and set(assigned) == {item.input_identity for item in input_manifest.items}
    if not exact_once:
        raise P0BReadinessError("dynamic assignment does not cover every input exactly once")
    placement_tasks_per_node = tasks_per_node or 1
    target_metadata = target.provider_metadata
    memory_per_cpu = float(target.memory.metadata.get("memory_per_requested_cpu_gb", "0"))
    config = MN5ProviderConfig(
        target_id=target_metadata.get("target_id", "mn5"),
        account=target_metadata.get("live_account") or target_metadata.get("account"),
        partition=(
            target_validation.default_partition
            or target_metadata.get("live_default_partition")
            or target_metadata.get("default_partition")
        ),
        qos=(
            target_validation.default_qos
            or target_metadata.get("live_default_qos")
            or target_metadata.get("default_qos")
        ),
        walltime=walltime,
        requested_nodes=1,
        tasks=worker_count,
        tasks_per_node=placement_tasks_per_node,
        cpus_per_task=source_contract.cpu_request,
        memory_policy="CPU_DERIVED",
        memory_per_requested_cpu_gb=memory_per_cpu or None,
        singularity_module=target_metadata.get("live_singularity_module"),
        singularity_binary=target_metadata.get("live_singularity_binary"),
    )
    memory_allocation_mode, memory_policy_evidence = _resolve_mn5_memory_policy_evidence(
        run_path,
        target=target,
        target_validation=target_validation,
        candidate_id=candidate.candidate_id,
        blueprint_hash=blueprint.canonical_hash or "0" * 64,
        partition=config.partition,
    )
    runtime_candidate = candidate.model_copy(update={
        "scheduler_units": worker_count,
        "tasks_per_node": placement_tasks_per_node,
        "cpus_per_task": source_contract.cpu_request,
    })
    facts = json.loads(snapshot.source_metadata["kubernetes_facts"])
    container = (facts.get("controller") or {}).get("containers", [])[0]
    command = tuple(str(value) for value in container.get("command", ())) or ("python", "-m", "app.inference")
    launch = DynamicWorkerLaunchContract(
        executable=command,
        input_container_reference=source_contract.input_path,
        model_identity=source_contract.model_id,
        model_revision=source_contract.model_revision,
        batch_size=source_contract.batch_size,
        max_new_tokens=source_contract.max_new_tokens,
        seed=source_contract.seed,
        threads=source_contract.threads,
        model_cache_container_reference=source_contract.cache_dir,
        assignment_mode="JSONL_CONTIGUOUS_GROUPS",
    )
    pvc = next((item.artifact for item in resolution.items if item.artifact.artifact_type == "storage_reference"), None)
    output_root_base = str(pvc.metadata.get("target_scratch_root", "")).rstrip("/") if pvc else ""
    if not output_root_base.startswith("/"):
        raise P0BReadinessError("target output location is not established by storage translation evidence")
    output_root = f"{output_root_base}/results/{attempt}"
    log_root = f"{output_root_base}/logs/{attempt}"
    plan = compile_dynamic_worker_plan(
        run_id=run_path.name,
        candidate=runtime_candidate,
        input_manifest=input_manifest,
        assignment_manifest=assignment,
        artifact_plan=resolution,
        target=target,
        config=config,
        launch=launch,
        input_host_reference=artifact_readiness.dataset_target_path,
        output_reference=output_root,
        container_reference=artifact_readiness.sif_target_path,
        model_cache_host_reference=artifact_readiness.model_cache_root,
        log_reference=log_root,
        execution_attempt_id=attempt,
        memory_allocation_mode=memory_allocation_mode,
        memory_policy_evidence=memory_policy_evidence,
        created_at=created,
    )
    rendered = render_dynamic_worker_script(plan)
    blockers = set(plan.blockers)
    findings: list[P0BReadinessFinding] = []
    container_artifact = next(
        item.artifact for item in resolution.items
        if item.artifact.artifact_type == "container_image"
    )
    if container_artifact.metadata.get("source_to_image_build_attestation") != "ESTABLISHED":
        findings.append(P0BReadinessFinding(
            code="SOURCE_TO_IMAGE_BUILD_ATTESTATION_UNESTABLISHED",
            severity="WARNING",
            message="the deployed image identity and OCI contents are bound, but the original source-to-image build attestation is not independently established",
            evidence=("05-artifact-manifest.json", "artifact-preparation/" + conversion_attempt_id + "/preparation-evidence.json"),
        ))
    if tasks_per_node is None:
        findings.append(P0BReadinessFinding(code="TASKS_PER_NODE_OPERATOR_REVIEW_REQUIRED", severity="BLOCKER", message="tasks-per-node was not supplied as an operator-reviewed P0-B placement parameter", evidence=("06-target-capability-passport.json",)))
    if walltime is None:
        findings.append(P0BReadinessFinding(code="WALLTIME_OPERATOR_REVIEW_REQUIRED", severity="BLOCKER", message="P0-B walltime must be explicitly reviewed before a Slurm plan is executable", evidence=("06-target-validation.json",)))
    if plan.status is not ValidationStatus.PASS:
        findings.append(P0BReadinessFinding(code="DYNAMIC_PLAN_BLOCKED", severity="BLOCKER", message="existing dynamic worker compiler rejected the concrete P0-B plan", evidence=plan.blockers))
    if rendered.status is not ValidationStatus.PASS:
        findings.append(P0BReadinessFinding(code="DYNAMIC_SCRIPT_BLOCKED", severity="BLOCKER", message="existing dynamic worker renderer rejected the concrete P0-B plan", evidence=rendered.findings))
    if source_contract.cpu_limit != plan.cpus_per_task:
        findings.append(P0BReadinessFinding(code="CPU_LIMIT_NOT_EQUIVALENT", severity="WARNING", message=f"source CPU limit is {source_contract.cpu_limit} while target CPUs per task is {plan.cpus_per_task}; request-equivalence is distinct from limit-equivalence", evidence=("01-source-facts.json",)))
    target_memory = plan.derived_memory_per_worker_gb or 0
    source_memory_request = _memory_gib(source_contract.memory_request)
    source_memory_limit = _memory_gib(source_contract.memory_limit)
    expected_memory_directive = (
        None
        if plan.memory_allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED"
        else f"{memory_per_cpu:g}G" if memory_per_cpu else None
    )
    if plan.memory_per_cpu_directive != expected_memory_directive:
        findings.append(P0BReadinessFinding(
            code="MEMORY_DIRECTIVE_MISMATCH",
            severity="BLOCKER",
            message="rendered P0-B memory directive does not match the verified CPU-derived target policy",
            evidence=("06-target-capability-passport.json", "independent-dynamic-plan"),
        ))
    if target_memory < source_memory_request:
        findings.append(P0BReadinessFinding(code="TARGET_MEMORY_REQUEST_UNSATISFIED", severity="BLOCKER", message="CPU-derived target memory is below the source memory request", evidence=("01-source-facts.json", "06-target-capability-passport.json")))
    if target_memory != source_memory_limit:
        findings.append(P0BReadinessFinding(code="MEMORY_LIMIT_NOT_EQUIVALENT", severity="WARNING", message=f"source memory limit is {source_contract.memory_limit}; target CPU-derived worker budget is {target_memory:g} GiB", evidence=("01-source-facts.json", "06-target-capability-passport.json")))
    findings.extend((
        P0BReadinessFinding(code="NODE_CAPACITY_UNVERIFIED", severity="BLOCKER", message="individual compute-node capacity is not established by the available MN5 evidence", evidence=("06-target-validation.json",)),
        P0BReadinessFinding(code="COMPUTE_NODE_RUNTIME_UNVERIFIED", severity="BLOCKER", message="Singularity and cache loading have not been verified inside an authorized compute allocation", evidence=("artifact-staging/" + sif_staging_attempt_id + "/target-verification.json",)),
        P0BReadinessFinding(code="SCHEDULER_TEST_ONLY_REQUIRED", severity="BLOCKER", message="the concrete P0-B script requires read-only scheduler validation before execution approval", evidence=("06-target-validation.json",)),
        P0BReadinessFinding(code="OUTPUT_PREPARATION_AUTHORIZATION_REQUIRED", severity="BLOCKER", message="the translated results directory is not covered by an output-preparation authorization in this evidence chain", evidence=("05-artifact-resolution-plan.json",)),
        P0BReadinessFinding(code="EXECUTION_AUTHORIZATION_REQUIRED", severity="BLOCKER", message="artifact approvals do not authorize Slurm execution", evidence=("12-preparation-authorization-result.json", "13-staging-authorization-result.json")),
        P0BReadinessFinding(code="MODEL_RUNTIME_LOAD_UNVERIFIED", severity="BLOCKER", message="verified cache contents establish integrity and layout, not successful from_pretrained runtime loading", evidence=("huggingface-cache-adaptation/" + hf_adaptation_id + "/" + hf_verification_attempt_id + "/verification.json",)),
    ))
    checks = (
        P0BReadinessCheck(name="application_semantics", passed=True, message="validated application evidence resolves DYNAMIC_INDEPENDENT", evidence=("02-application-semantic-evidence-validation.json", "03-application-semantic-descriptor.json", "04-semantic-analysis.json")),
        P0BReadinessCheck(name="artifact_integrity", passed=artifact_readiness.status == "PASS", message="SIF, dataset, model archive, and HF cache are independently verified and run-bound", evidence=artifact_readiness.evidence),
        P0BReadinessCheck(name="assignment_exactly_once", passed=exact_once, message=f"{len(input_manifest.items)} input records are assigned exactly once across {assignment.worker_count} contiguous groups", evidence=("independent-assignment-manifest",)),
        P0BReadinessCheck(name="ordered_outputs", passed=assignment.assignment_strategy == "CONTIGUOUS_GROUPS" and rendered.status is ValidationStatus.PASS, message="contiguous groups and post-worker concatenation preserve source input order", evidence=("independent-dynamic-plan",)),
        P0BReadinessCheck(name="resource_mapping", passed=target_memory >= source_memory_request, message=f"target CPU-derived worker budget {target_memory:g} GiB vs source request {source_contract.memory_request}", evidence=("01-source-facts.json", "06-target-capability-passport.json")),
        P0BReadinessCheck(name="memory_directive", passed=plan.memory_per_cpu_directive == expected_memory_directive, message=("MN5 GPP implicit CPU-derived memory policy; no explicit Slurm memory directive" if plan.memory_allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED" else f"Slurm per-CPU memory directive {plan.memory_per_cpu_directive or 'UNRESOLVED'} represents {plan.memory_per_requested_cpu_gb or 0:g} GiB per requested CPU"), evidence=("06-target-capability-passport.json", *plan.memory_policy_evidence)),
    )
    readiness_id = f"independent-execution-readiness-{assignment.manifest_id.rsplit('-', 1)[-1]}"
    readiness = P0BExecutionReadiness(
        readiness_id=readiness_id,
        run_id=run_path.name,
        candidate_id=candidate.candidate_id,
        candidate_family=candidate.candidate_family.value,
        blueprint_id=blueprint.blueprint_id,
        blueprint_hash=blueprint.canonical_hash or "0" * 64,
        source_contract=source_contract,
        artifact_readiness=artifact_readiness,
        assignment=P0BAssignmentBinding(
            manifest_id=assignment.manifest_id,
            manifest_hash=assignment.canonical_hash or "0" * 64,
            input_reference=input_manifest.input_reference,
            input_sha256=input_manifest.input_sha256,
            input_count=len(input_manifest.items),
            worker_count=assignment.worker_count,
            grouping_bound=grouping_bound,
            assignment_strategy=assignment.assignment_strategy,
            exact_once=exact_once,
            ordered_output=assignment.assignment_strategy == "CONTIGUOUS_GROUPS" and rendered.status is ValidationStatus.PASS,
            evidence=("independent-assignment-manifest",),
        ),
        dynamic_plan_id=plan.plan_id,
        dynamic_plan_hash=plan.canonical_hash or "0" * 64,
        execution_attempt_id=attempt,
        script_reference="independent-slurm-script",
        script_sha256=rendered.script_sha256,
        resource_plan=plan.model_dump(mode="json"),
        artifact_readiness_status="PASS",
        assignment_readiness_status="PASS" if exact_once else "BLOCKED",
        plan_validation_status=plan.status.value,
        scheduler_eligibility="NOT_RUN",
        runtime_readiness="UNVERIFIED",
        readiness_status="READY_WITH_RUNTIME_GUARDS" if not blockers and not any(item.severity == "BLOCKER" for item in findings) else "BLOCKED",
        execution_readiness="BLOCKED" if blockers or any(item.severity == "BLOCKER" for item in findings) else "READY_WITH_RUNTIME_GUARDS",
        checks=checks,
        findings=tuple(findings),
        provenance=(
            "11-execution-blueprint.json",
            "05-artifact-resolution-plan.json",
            "06-target-capability-passport.json",
            "06-target-validation.json",
            "07-work-partition-plan.json",
            "artifact-staging/" + sif_staging_attempt_id + "/target-verification.json",
            "huggingface-cache-adaptation/" + hf_adaptation_id + "/" + hf_verification_attempt_id + "/verification.json",
        ),
        created_at=created,
    )
    return readiness.model_copy(update={"canonical_hash": execution_readiness_hash(readiness)}), input_manifest, assignment, plan, rendered


def _next_revision(run_path: Path) -> int:
    revisions = []
    legacy_prefix = "p" + "0b"
    for path in run_path.glob("*-execution-readiness-*.json"):
        for prefix in ("independent", legacy_prefix):
            match = re.fullmatch(rf"{re.escape(prefix)}-execution-readiness-(\d+)\.json", path.name)
            if match:
                revisions.append(int(match.group(1)))
                break
    return max(revisions, default=0) + 1


def write_execution_readiness_evidence(
    run_path: Path,
    readiness: P0BExecutionReadiness,
    input_manifest: DynamicInputManifest,
    assignment: DynamicAssignmentManifest,
    plan: DynamicWorkerExecutionPlan,
    rendered: DynamicWorkerRenderResult,
) -> dict[str, Path]:
    """Write a new local revision using exclusive creation only."""

    revision = _next_revision(run_path)
    suffix = f"{revision:03d}"
    values: dict[str, tuple[Path, Any]] = {
        "readiness": (run_path / f"independent-execution-readiness-{suffix}.json", readiness),
        "input_manifest": (run_path / f"independent-input-manifest-{suffix}.json", input_manifest),
        "assignment": (run_path / f"independent-assignment-manifest-{suffix}.json", assignment),
        "dynamic_plan": (run_path / f"independent-dynamic-plan-{suffix}.json", plan),
    }
    if rendered.script is not None:
        values["script"] = (run_path / f"independent-slurm-script-{suffix}.sh", rendered.script)
    written: dict[str, Path] = {}
    try:
        for key, (path, value) in values.items():
            with path.open("x", encoding="utf-8") as handle:
                if isinstance(value, str):
                    handle.write(value)
                else:
                    json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
                    handle.write("\n")
            path.chmod(0o600)
            written[key] = path
    except FileExistsError as exc:
        raise P0BReadinessError("P0-B readiness revision collision; retry with a new revision") from exc
    return written


__all__ = [
    "P0BArtifactReadiness",
    "P0BAssignmentBinding",
    "P0BExecutionReadiness",
    "P0BFullExecutionReadiness",
    "P0BReadinessCheck",
    "P0BReadinessError",
    "P0BReadinessFinding",
    "P0BSourceContract",
    "assert_execution_readiness_hash",
    "assert_full_execution_readiness_hash",
    "compile_independent_execution_readiness",
    "execution_readiness_hash",
    "full_execution_readiness_hash",
    "assess_independent_full_execution_readiness",
    "write_full_execution_readiness",
    "write_execution_readiness_evidence",
]
