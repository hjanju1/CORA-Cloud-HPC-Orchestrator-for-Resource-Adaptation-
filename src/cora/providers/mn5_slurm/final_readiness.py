"""Governed final Slurm readiness and review artifacts.

This module consumes the immutable post-staging specification and produces a
new, versioned execution specification.  It never creates target directories,
transfers artifacts, starts an allocation, submits a job, or runs the
application.
"""

from __future__ import annotations

import json
import hashlib
import re
import stat as posix_stat
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.models import require_sha256, require_utc
from cora.governance.output import (
    OutputPreparationAction,
    OutputPreparationAttemptEvidence,
    OutputPreparationAttemptStatus,
    OutputPreparationAuthorization,
    OutputPreparationAuthorizationCorrection,
    OutputPreparationAuthorizationCorrectionResult,
    OutputPreparationAuthorizationResult,
    OutputPreparationRequest,
    OutputPreflightEvidence,
    OutputModePolicy,
    OutputPreparationStatus,
    OutputRecoveryAction,
    OutputRecoveryAttemptStatus,
    OutputRecoveryAuthorization,
    OutputRecoveryAuthorizationResult,
    OutputRecoveryAuthorizationStatus,
    OutputRecoveryEvidence,
    OutputRecoveryRequest,
    assert_request_hash,
    assert_recovery_request_hash,
    authorization_result,
    authorization_result_record_hash,
    assert_correction_hash,
    assert_correction_result_hash,
    correction_authorization_result,
    recovery_authorization_result,
    recovery_request_hash,
    request_hash,
)
from cora.providers.mn5_slurm.execution import MN5ExecutionActions, sha256_file
from cora.providers.mn5_slurm.models import (
    MN5ProviderConfig,
    ProviderExecutionPlan,
    ProviderValidationReport,
    ValidationStatus,
)
from cora.providers.mn5_slurm.readiness import (
    ArtifactBinding,
    ExecutionSpecification,
    ReadinessCheck,
    ReadinessFinding,
    SourceTrainingContract,
    _load_target_report,
    compile_post_staging,
    load_specification,
)
from cora.providers.mn5_slurm.validation import validate_provider_execution_plan, validate_rendered_script
from cora.providers.mn5_slurm.renderer import render_slurm_script
from cora.providers.mn5_slurm.commands import (
    build_acl_command,
    build_empty_directory_inventory_command,
    build_path_access_commands,
    build_remote_stat_command,
    build_filesystem_type_command,
    build_realpath_command,
    validate_read_only_command,
)


class FinalReadinessValidationError(ValueError):
    """Immutable evidence or operator inputs cannot safely form a final plan."""


_FINAL_READINESS_FILENAME = re.compile(r"^(?P<revision>[0-9]+)-final-execution-readiness\.json$")
_SCHEDULER_VALIDATION_FILENAME = re.compile(r"^(?P<revision>[0-9]+)-scheduler-test-only-validation\.json$")
_OUTPUT_CORRECTIONS_DIRNAME = "output-authorization-corrections"
_OUTPUT_CORRECTION_AUTH_NAME = "authorization-correction.json"
_OUTPUT_CORRECTION_RESULT_NAME = "authorization-correction-result.json"
_OUTPUT_CORRECTION_PREFLIGHT_NAME = "preflight.json"
_OUTPUT_CORRECTION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]*")


class HoldPolicy(str, Enum):
    PRESERVE_OBSERVED = "PRESERVE_OBSERVED"
    DEMO_NO_HOLD = "DEMO_NO_HOLD"


class WalltimeReview(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    walltime: str = Field(min_length=1)
    reviewed_by: str = Field(min_length=1)
    source: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    reviewed_at: datetime

    _utc_reviewed_at = field_validator("reviewed_at")(require_utc)

    @field_validator("walltime")
    @classmethod
    def _validate_walltime(cls, value: str) -> str:
        if re.fullmatch(r"(?:\d+-)?\d{1,3}:[0-5]\d:[0-5]\d", value) is None:
            raise ValueError("walltime must be Slurm D-HH:MM:SS or HH:MM:SS")
        if value.endswith(":00:00") and value.replace("-", ":").split(":")[-3:] == ["00", "00", "00"]:
            raise ValueError("walltime must be greater than zero")
        return value


class HoldPolicySelection(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    policy: str
    observed_hold_seconds: int = Field(ge=0)
    execution_hold_seconds: int = Field(ge=0)
    selected_by: str = Field(min_length=1)
    selected_at: datetime
    reason: str = Field(min_length=1)
    deviation_requires_approval: bool
    approved_by: str | None = None
    approved_at: datetime | None = None
    approval_reason: str | None = None

    _utc_selected_at = field_validator("selected_at")(require_utc)
    _utc_approved_at = field_validator("approved_at")(require_utc)

    @model_validator(mode="after")
    def _validate_policy(self) -> "HoldPolicySelection":
        if self.policy not in {HoldPolicy.PRESERVE_OBSERVED, HoldPolicy.DEMO_NO_HOLD}:
            raise ValueError("unsupported hold policy")
        if self.policy == HoldPolicy.PRESERVE_OBSERVED:
            if self.execution_hold_seconds != self.observed_hold_seconds or self.deviation_requires_approval:
                raise ValueError("PRESERVE_OBSERVED must retain the observed hold")
        else:
            if self.execution_hold_seconds != 0 or not self.deviation_requires_approval:
                raise ValueError("DEMO_NO_HOLD must be an explicit operational deviation")
            if not self.approved_by or not self.approved_at or not self.approval_reason:
                raise ValueError("DEMO_NO_HOLD requires explicit approval")
        return self


class CapacityAssessment(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    requested_nodes: int = Field(ge=1)
    requested_tasks: int = Field(ge=1)
    requested_tasks_per_node: int = Field(ge=1)
    requested_cpus_per_task: int = Field(ge=1)
    partition: str = Field(min_length=1)
    static_hardware_feasibility: str
    individual_node_capacity: str
    live_scheduling_eligibility: str
    findings: tuple[str, ...] = ()
    evidence: tuple[str, ...] = ()


class SchedulerValidationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.scheduler-test-only-validation/v1"
    validation_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    script_reference: str = Field(min_length=1)
    script_sha256: str = Field(min_length=64, max_length=64)
    command: tuple[str, ...]
    status: str
    return_code: int | None = None
    stdout: str = ""
    stderr: str = ""
    findings: tuple[str, ...] = ()
    validated_at: datetime
    submission_attempts: int = 0
    remote_writes_performed: bool = False
    application_executed: bool = False
    canonical_hash: str | None = None

    _utc_validated_at = field_validator("validated_at")(require_utc)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class FinalExecutionSpecification(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.final-execution-specification/v1"
    specification_id: str = Field(min_length=1)
    revision: int = Field(ge=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    candidate_family: str = Field(min_length=1)
    original_blueprint_id: str = Field(min_length=1)
    original_blueprint_hash: str = Field(min_length=64, max_length=64)
    prior_specification_id: str = Field(min_length=1)
    prior_specification_hash: str = Field(min_length=64, max_length=64)
    source_contract: SourceTrainingContract
    artifact_binding: ArtifactBinding
    provider_validation_report: ProviderValidationReport
    provider_execution_plan: ProviderExecutionPlan
    walltime_review: WalltimeReview
    hold_policy: HoldPolicySelection
    capacity_assessment: CapacityAssessment
    output_locations: dict[str, str]
    output_preparation_status: str = "NOT_REQUESTED"
    scheduler_validation_status: str = "NOT_RUN"
    scientific_invariant_checks: tuple[ReadinessCheck, ...] = ()
    readiness_findings: tuple[ReadinessFinding, ...] = ()
    execution_readiness: str
    plan_review_status: str
    execution_authorization_status: str = "NOT_AUTHORIZED"
    rendered_script_sha256: str = Field(min_length=64, max_length=64)
    script_reference: str = Field(min_length=1)
    no_remote_writes: bool = True
    no_slurm_submission: bool = True
    no_kubernetes_mutation: bool = True
    created_at: datetime
    canonical_hash: str | None = None

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha_blueprint = field_validator("original_blueprint_hash")(require_sha256)
    _sha_prior = field_validator("prior_specification_hash")(require_sha256)
    _sha_script = field_validator("rendered_script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class ExecutionApprovalPacket(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-approval-packet/v1"
    packet_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    script_reference: str = Field(min_length=1)
    script_sha256: str = Field(min_length=64, max_length=64)
    candidate_id: str = Field(min_length=1)
    candidate_family: str = Field(min_length=1)
    original_blueprint_id: str = Field(min_length=1)
    original_blueprint_hash: str = Field(min_length=64, max_length=64)
    source_artifact_reference: str = Field(min_length=1)
    target_sif_path: str = Field(min_length=1)
    target_sif_sha256: str = Field(min_length=64, max_length=64)
    resources: dict[str, Any]
    scheduler: dict[str, Any]
    hold_policy: dict[str, Any]
    output_location: str = Field(min_length=1)
    scientific_configuration: dict[str, Any]
    unverified_runtime_assumptions: tuple[str, ...] = ()
    human_action_required: str = "EXPLICIT_EXECUTION_AUTHORIZATION_REQUIRED"
    execution_authorization_status: str = "NOT_REQUESTED"
    created_at: datetime
    canonical_hash: str | None = None

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)
    _sha_blueprint = field_validator("original_blueprint_hash")(require_sha256)
    _sha_sif = field_validator("target_sif_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class FinalExecutionReadiness(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.final-execution-readiness/v1"
    readiness_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    original_blueprint_id: str = Field(min_length=1)
    original_blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_readiness: str
    execution_plan_validity: str
    output_directory_readiness: str
    scheduler_eligibility: str
    compute_node_runtime_prerequisites: str
    scientific_invariants: tuple[ReadinessCheck, ...] = ()
    findings: tuple[ReadinessFinding, ...] = ()
    execution_readiness: str
    execution_authorization_status: str = "NOT_AUTHORIZED"
    created_at: datetime
    canonical_hash: str | None = None

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_blueprint = field_validator("original_blueprint_hash")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class FinalExecutionAuthorization(BaseModel):
    """Separate final decision; preparation/staging approvals cannot satisfy it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_type: str = "FINAL_SLURM_EXECUTION"
    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    decision: str
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_script = field_validator("script_sha256")(require_sha256)


class FinalExecutionAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    specification_id: str = Field(min_length=1)
    specification_hash: str = Field(min_length=64, max_length=64)
    readiness_hash: str = Field(min_length=64, max_length=64)
    status: str
    reasons: tuple[str, ...] = ()

    _sha_spec = field_validator("specification_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)


def canonical_hash(value: BaseModel) -> str:
    payload = value.model_dump(mode="python", exclude={"canonical_hash"})
    # Optional multi-directory and P0-B binding fields were added after the
    # original output records.  Empty values remain outside the hash so old
    # immutable P0-C records continue to validate; populated values are bound.
    for field_name in (
        "target_directories",
        "directory_observations",
        "remote_commands",
        "normalization_commands",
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
    # Keep v1 output evidence verifiable after the v2 filesystem-observation
    # fields were added.  New records include those fields in their hash.
    legacy_fields = {
        "parent_mode_observed",
        "parent_setgid_observed",
        "mode_policy",
        "permission_normalization_authorized",
        "filesystem_type",
        "acl_status",
        "normalization_command",
        "mode_before",
        "mode_after",
    }
    if getattr(value, "schema_version", None) in {
        "cora.output-preparation-preflight/v1",
        "cora.output-preparation-attempt/v1",
    }:
        for field_name in legacy_fields:
            payload.pop(field_name, None)
    return sha256_digest(payload)


def assert_canonical_hash(value: BaseModel) -> None:
    observed = getattr(value, "canonical_hash", None)
    expected = canonical_hash(value)
    if observed != expected:
        raise FinalReadinessValidationError(f"canonical hash mismatch: expected {expected}, got {observed}")


def authorize_final_execution(
    specification: FinalExecutionSpecification,
    readiness: FinalExecutionReadiness,
    authorization: FinalExecutionAuthorization | None,
) -> FinalExecutionAuthorizationResult:
    reasons: set[str] = set()
    try:
        assert_canonical_hash(specification)
        assert_canonical_hash(readiness)
    except Exception:
        reasons.add("FINAL_EVIDENCE_HASH_INVALID")
    if authorization is None:
        reasons.add("FINAL_EXECUTION_APPROVAL_REQUIRED")
    else:
        if authorization.authorization_type != "FINAL_SLURM_EXECUTION":
            reasons.add("AUTHORIZATION_TYPE_INVALID")
        if authorization.specification_id != specification.specification_id or authorization.specification_hash != specification.canonical_hash:
            reasons.add("SPECIFICATION_BINDING_MISMATCH")
        if authorization.readiness_id != readiness.readiness_id or authorization.readiness_hash != readiness.canonical_hash:
            reasons.add("READINESS_BINDING_MISMATCH")
        if authorization.script_sha256 != specification.rendered_script_sha256:
            reasons.add("SCRIPT_HASH_MISMATCH")
        if authorization.decision == "REJECTED":
            return FinalExecutionAuthorizationResult(
                specification_id=specification.specification_id,
                specification_hash=specification.canonical_hash or "0" * 64,
                readiness_hash=readiness.canonical_hash or "0" * 64,
                status="DENIED",
                reasons=("EXECUTION_APPROVAL_REJECTED",),
            )
        if authorization.decision != "APPROVED":
            reasons.add("EXECUTION_APPROVAL_DECISION_INVALID")
    if readiness.execution_readiness != "READY":
        reasons.add("EXECUTION_READINESS_NOT_READY")
    if readiness.artifact_readiness != "READY":
        reasons.add("ARTIFACT_READINESS_NOT_READY")
    if readiness.output_directory_readiness != "MATERIALIZED":
        reasons.add("OUTPUT_DIRECTORY_NOT_MATERIALIZED")
    if readiness.scheduler_eligibility != "PASS":
        reasons.add("SCHEDULER_ELIGIBILITY_NOT_VERIFIED")
    if readiness.compute_node_runtime_prerequisites != "PASS":
        reasons.add("COMPUTE_NODE_RUNTIME_NOT_VERIFIED")
    return FinalExecutionAuthorizationResult(
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        readiness_hash=readiness.canonical_hash or "0" * 64,
        status="AUTHORIZED" if not reasons else "BLOCKED",
        reasons=tuple(sorted(reasons)),
    )


def build_walltime_review(
    walltime: str,
    *,
    reviewed_by: str,
    source: str,
    reason: str,
    reviewed_at: datetime | None = None,
) -> WalltimeReview:
    return WalltimeReview(
        walltime=walltime,
        reviewed_by=reviewed_by,
        source=source,
        reason=reason,
        reviewed_at=reviewed_at or datetime.now(timezone.utc),
    )


def build_hold_policy(
    policy: str,
    *,
    observed_hold_seconds: int,
    selected_by: str,
    reason: str,
    approved_by: str | None = None,
    approved_at: datetime | None = None,
    approval_reason: str | None = None,
    selected_at: datetime | None = None,
) -> HoldPolicySelection:
    return HoldPolicySelection(
        policy=policy,
        observed_hold_seconds=observed_hold_seconds,
        execution_hold_seconds=(observed_hold_seconds if policy == HoldPolicy.PRESERVE_OBSERVED else 0),
        selected_by=selected_by,
        selected_at=selected_at or datetime.now(timezone.utc),
        reason=reason,
        deviation_requires_approval=policy == HoldPolicy.DEMO_NO_HOLD,
        approved_by=approved_by,
        approved_at=approved_at,
        approval_reason=approval_reason,
    )


def assess_capacity(report: ProviderValidationReport, plan: ProviderExecutionPlan) -> CapacityAssessment:
    findings: list[str] = []
    sinfo_blocked = any(
        item.capability == "scheduler.sinfo" and "UNAVAILABLE_OR_PERMISSION_DENIED" in item.value
        for item in report.observations
    )
    static = "FEASIBLE" if (plan.nodes, plan.tasks, plan.tasks_per_node, plan.cpus_per_task) == (1, 2, 2, 4) else "BLOCKED"
    if static != "FEASIBLE":
        findings.append("STATIC_RESOURCE_SHAPE_UNSUPPORTED")
    individual = "UNVERIFIED" if sinfo_blocked else "VERIFIED"
    live = "BLOCKED" if sinfo_blocked else "UNVERIFIED"
    if sinfo_blocked:
        findings.append("NODE_CAPACITY_UNVERIFIED")
    return CapacityAssessment(
        requested_nodes=plan.nodes or 0,
        requested_tasks=plan.tasks or 0,
        requested_tasks_per_node=plan.tasks_per_node or 0,
        requested_cpus_per_task=plan.cpus_per_task or 0,
        partition=plan.partition or "UNRESOLVED",
        static_hardware_feasibility=static,
        individual_node_capacity=individual,
        live_scheduling_eligibility=live,
        findings=tuple(findings),
        evidence=("06-target-validation.json", "06-target-capability-passport.json"),
    )


def _replace_hold_argument(arguments: tuple[str, ...], seconds: int) -> tuple[str, ...]:
    values = list(arguments)
    try:
        index = values.index("--hold-seconds")
    except ValueError as exc:
        raise FinalReadinessValidationError("provider launch contract has no hold-seconds argument") from exc
    if index + 1 >= len(values):
        raise FinalReadinessValidationError("provider hold-seconds argument is incomplete")
    values[index + 1] = str(seconds)
    return tuple(values)


def _augment_script(script: str, specification_inputs: dict[str, str]) -> str:
    lines = script.splitlines()
    try:
        marker = lines.index("set -euo pipefail")
    except ValueError as exc:
        raise FinalReadinessValidationError("renderer omitted fail-fast shell mode") from exc
    comments = [
        "# CORA_FINAL_READINESS_GATES_BEGIN",
        f"# CORA_TARGET_SIF_SHA256={specification_inputs['sif_sha256']}",
        f"# CORA_HOLD_POLICY={specification_inputs['hold_policy']}",
        f"# CORA_EXECUTION_HOLD_SECONDS={specification_inputs['hold_seconds']}",
        f"# CORA_OUTPUT_DIRECTORY={specification_inputs['output']}",
        "# Runtime checks execute only inside an authorized Slurm allocation.",
        'if [[ "${SLURM_NNODES:-}" != "1" || "${SLURM_NTASKS:-}" != "2" || "${SLURM_CPUS_PER_TASK:-}" != "4" ]]; then',
        '  echo "CORA runtime allocation does not match the reviewed 1-node/2-task/4-CPU contract" >&2; exit 64',
        "fi",
        f"if [[ ! -x {specification_inputs['runtime_binary']} ]]; then echo 'CORA SingularityCE binary is unavailable on the compute node' >&2; exit 65; fi",
        f"if [[ ! -r {specification_inputs['sif_path']} ]]; then echo 'CORA target SIF is unavailable on the compute node' >&2; exit 66; fi",
        f"if [[ ! -d {specification_inputs['output']} || ! -w {specification_inputs['output']} ]]; then echo 'CORA output directory is not prepared and writable' >&2; exit 67; fi",
        "# CORA_FINAL_READINESS_GATES_END",
    ]
    lines[marker:marker] = comments
    return "\n".join(lines) + "\n"


def validate_final_script(script: str, plan: ProviderExecutionPlan, *, sif_sha256: str, hold_policy: HoldPolicySelection) -> tuple[str, ...]:
    findings = list(validate_rendered_script(script, plan))
    required = (
        f"#SBATCH --account={plan.account}",
        f"#SBATCH --partition={plan.partition}",
        f"#SBATCH --qos={plan.qos}",
        f"#SBATCH --time={plan.walltime}",
        f"#SBATCH --nodes={plan.nodes}",
        f"#SBATCH --ntasks={plan.tasks}",
        f"#SBATCH --ntasks-per-node={plan.tasks_per_node}",
        f"#SBATCH --cpus-per-task={plan.cpus_per_task}",
        f"# CORA_TARGET_SIF_SHA256={sif_sha256}",
        f"# CORA_HOLD_POLICY={hold_policy.policy}",
        f"# CORA_EXECUTION_HOLD_SECONDS={hold_policy.execution_hold_seconds}",
        'RANK=${SLURM_PROCID}',
        'LOCAL_RANK=${SLURM_LOCALID}',
        'WORLD_SIZE=${SLURM_NTASKS}',
        "--output=" + str(plan.output_reference) + "/slurm-%j.out",
        "--error=" + str(plan.output_reference) + "/slurm-%j.err",
        "--containall",
        "set -euo pipefail",
    )
    findings.extend(f"MISSING_FINAL_SCRIPT_FRAGMENT:{item}" for item in required if item not in script)
    if "MASTER_ADDR" not in script or "MASTER_PORT" not in script:
        findings.append("RENDEZVOUS_BINDING_MISSING")
    if "KUBERNETES" in script.upper() or ".svc" in script:
        findings.append("SOURCE_KUBERNETES_ENDPOINT_LEAK")
    if "CORA runtime allocation does not match" not in script:
        findings.append("RUNTIME_ALLOCATION_GUARD_MISSING")
    return tuple(sorted(set(findings)))


def compile_final_execution(
    run_path: Path,
    *,
    repo_root: Path,
    walltime_review: WalltimeReview,
    hold_policy: HoldPolicySelection,
    conversion_attempt_id: str | None = None,
    staging_attempt_id: str | None = None,
    bundle_root: Path | None = None,
    revision: int = 16,
    created_at: datetime | None = None,
) -> tuple[FinalExecutionSpecification, ExecutionApprovalPacket, str]:
    now = created_at or datetime.now(timezone.utc)
    prior_path = run_path / "15-execution-specification.json"
    prior = load_specification(prior_path)
    if prior.rendered_script_sha256 != sha256_file(run_path / "15-slurm-script.sh"):
        raise FinalReadinessValidationError("historical 15-series Slurm script hash is invalid")
    _, base, _ = compile_post_staging(
        run_path,
        repo_root=repo_root,
        conversion_attempt_id=conversion_attempt_id,
        staging_attempt_id=staging_attempt_id,
        walltime=walltime_review.walltime,
        bundle_root=bundle_root,
        created_at=now,
    )
    if prior.original_blueprint_hash != base.original_blueprint_hash or prior.artifact_binding.target_sif_sha256 != base.artifact_binding.target_sif_sha256:
        raise FinalReadinessValidationError("current final inputs do not match historical post-staging evidence")
    launch = base.provider_execution_plan.container_launch_contract
    if launch is None:
        raise FinalReadinessValidationError("distributed container launch contract is missing")
    launch = launch.model_copy(update={"arguments": _replace_hold_argument(launch.arguments, hold_policy.execution_hold_seconds)})
    provider_plan = base.provider_execution_plan.model_copy(update={"container_launch_contract": launch, "walltime": walltime_review.walltime})
    plan_findings = validate_provider_execution_plan(provider_plan)
    if plan_findings:
        raise FinalReadinessValidationError("final provider plan failed validation: " + ",".join(plan_findings))
    rendered = render_slurm_script(provider_plan)
    if rendered.status is not ValidationStatus.PASS or not rendered.script:
        raise FinalReadinessValidationError("existing Slurm renderer rejected final plan")
    output = base.output_locations["container_output"]
    guarded = _augment_script(rendered.script, {
        "sif_sha256": base.artifact_binding.target_sif_sha256,
        "hold_policy": hold_policy.policy,
        "hold_seconds": str(hold_policy.execution_hold_seconds),
        "output": output,
        "runtime_binary": provider_plan.container_runtime_binary or "",
        "sif_path": base.artifact_binding.target_sif_path,
    })
    script_hash = hashlib.sha256(guarded.encode("utf-8")).hexdigest()
    script_findings = validate_final_script(guarded, provider_plan, sif_sha256=base.artifact_binding.target_sif_sha256, hold_policy=hold_policy)
    if script_findings:
        raise FinalReadinessValidationError("final Slurm script failed validation: " + ",".join(script_findings))
    capacity = assess_capacity(base.provider_validation_report, provider_plan)
    findings = list(base.readiness_findings)
    findings = [item for item in findings if item.code not in {"WALLTIME_POLICY_UNRESOLVED"}]
    findings.extend((ReadinessFinding(code="OUTPUT_PREPARATION_AUTHORIZATION_REQUIRED", severity="BLOCKER", message="the run-specific output directory requires separate preparation authorization", evidence=(output,)),
                     ReadinessFinding(code="OUTPUT_DIRECTORY_NOT_VERIFIED", severity="BLOCKER", message="the output directory has not been prepared or independently verified", evidence=(output,)),
                     ReadinessFinding(code="NODE_CAPACITY_UNVERIFIED", severity="BLOCKER", message="individual compute-node capacity remains unverified because the node query was permission denied", evidence=("06-target-validation.json",)),
                     ReadinessFinding(code="COMPUTE_NODE_RUNTIME_UNVERIFIED", severity="BLOCKER", message="SingularityCE was verified on the control endpoint only", evidence=("artifact-staging/target-verification.json",)),
                     ReadinessFinding(code="SCHEDULER_TEST_ONLY_REQUIRED", severity="BLOCKER", message="the exact final script requires read-only sbatch --test-only validation", evidence=(f"revision-{revision}-slurm-script.sh",)),
                     ReadinessFinding(code="EXECUTION_AUTHORIZATION_REQUIRED", severity="BLOCKER", message="a final human execution authorization is required and is not generated automatically", evidence=(f"revision-{revision}-execution-approval-packet.json",))))
    findings = tuple({item.code: item for item in findings}.values())
    spec = FinalExecutionSpecification(
        specification_id=f"final-execution-spec-r{revision}-{run_path.name}-{provider_plan.candidate_id}",
        revision=revision,
        run_id=run_path.name,
        candidate_id=provider_plan.candidate_id,
        candidate_family=base.candidate_family,
        original_blueprint_id=base.original_blueprint_id,
        original_blueprint_hash=base.original_blueprint_hash,
        prior_specification_id=prior.specification_id,
        prior_specification_hash=prior.canonical_hash or "0" * 64,
        source_contract=base.source_contract,
        artifact_binding=base.artifact_binding,
        provider_validation_report=base.provider_validation_report,
        provider_execution_plan=provider_plan,
        walltime_review=walltime_review,
        hold_policy=hold_policy,
        capacity_assessment=capacity,
        output_locations=base.output_locations,
        readiness_findings=findings,
        execution_readiness="BLOCKED",
        plan_review_status="READY_FOR_REVIEW",
        rendered_script_sha256=script_hash,
        script_reference=f"{revision}-slurm-script.sh",
        created_at=now,
    )
    spec = spec.model_copy(update={"canonical_hash": canonical_hash(spec)})
    packet = ExecutionApprovalPacket(
        packet_id=f"execution-approval-packet-r{revision}-{run_path.name}",
        run_id=spec.run_id,
        specification_id=spec.specification_id,
        specification_hash=spec.canonical_hash or "0" * 64,
        script_reference=spec.script_reference,
        script_sha256=spec.rendered_script_sha256,
        candidate_id=spec.candidate_id,
        candidate_family=spec.candidate_family,
        original_blueprint_id=spec.original_blueprint_id,
        original_blueprint_hash=spec.original_blueprint_hash,
        source_artifact_reference=spec.artifact_binding.source_artifact_id,
        target_sif_path=spec.artifact_binding.target_sif_path,
        target_sif_sha256=spec.artifact_binding.target_sif_sha256,
        resources={"nodes": provider_plan.nodes, "tasks": provider_plan.tasks, "tasks_per_node": provider_plan.tasks_per_node, "cpus_per_task": provider_plan.cpus_per_task, "memory_policy": provider_plan.memory_policy.value, "memory_per_rank_gb": provider_plan.derived_memory_per_rank_gb, "memory_per_node_gb": provider_plan.derived_memory_per_node_gb, "memory_aggregate_gb": provider_plan.derived_memory_aggregate_gb, "source_request_per_rank": spec.source_contract.memory_request_per_rank, "source_limit_per_rank": spec.source_contract.memory_limit_per_rank},
        scheduler={"account": provider_plan.account, "partition": provider_plan.partition, "qos": provider_plan.qos, "walltime": provider_plan.walltime},
        hold_policy=spec.hold_policy.model_dump(mode="json"),
        output_location=output,
        scientific_configuration={"backend": spec.source_contract.backend, "world_size": spec.source_contract.world_size, "seed": spec.source_contract.seed, "training_steps": spec.source_contract.training_steps, "micro_batch_size": spec.source_contract.micro_batch_size, "sequence_length": spec.source_contract.sequence_length, "learning_rate": spec.source_contract.learning_rate, "cpu_threads": spec.source_contract.cpu_threads},
        unverified_runtime_assumptions=("compute-node SingularityCE availability", "individual-node capacity", "output directory preparation", "scheduler eligibility"),
        created_at=now,
    )
    packet = packet.model_copy(update={"canonical_hash": canonical_hash(packet)})
    return spec, packet, guarded


def create_output_request(
    specification: FinalExecutionSpecification,
    *,
    approved_project_root: str,
    requested_by: str,
    reason: str,
    request_id: str,
    created_at: datetime | None = None,
) -> OutputPreparationRequest:
    output = specification.output_locations["container_output"]
    request = OutputPreparationRequest(
        schema_version="cora.output-preparation-request/v2",
        request_id=request_id,
        run_id=specification.run_id,
        candidate_id=specification.candidate_id,
        blueprint_id=specification.original_blueprint_id,
        blueprint_hash=specification.original_blueprint_hash,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        script_sha256=specification.rendered_script_sha256,
        approved_project_root=approved_project_root,
        output_directory=output,
        stdout_path=specification.output_locations["slurm_stdout"],
        stderr_path=specification.output_locations["slurm_stderr"],
        target_platform=specification.provider_execution_plan.target_id,
        target_host=specification.provider_execution_plan.control_endpoint,
        target_user=specification.provider_validation_report.authenticated_user,
        action=OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE,
        mode_policy=OutputModePolicy.CLEAR_INHERITED_SPECIAL_BITS,
        requested_by=requested_by,
        reason=reason,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return request.model_copy(update={"canonical_hash": request_hash(request)})


def validate_output_authorization(request: OutputPreparationRequest, authorization: OutputPreparationAuthorization) -> OutputPreparationAuthorizationResult:
    return authorization_result(request, authorization)


def validate_output_governance_binding(
    specification: FinalExecutionSpecification,
    request: OutputPreparationRequest | None,
    authorization_result_value: OutputPreparationAuthorizationResult | None,
) -> tuple[str, ...]:
    """Validate current output governance without treating old evidence as current."""

    reasons: list[str] = []
    if request is None:
        return ("OUTPUT_PREPARATION_REQUEST_MISSING",)
    try:
        assert_request_hash(request)
    except Exception:
        reasons.append("OUTPUT_PREPARATION_REQUEST_HASH_INVALID")
    if request.run_id != specification.run_id:
        reasons.append("OUTPUT_RUN_ID_MISMATCH")
    if request.specification_id != specification.specification_id or request.specification_hash != specification.canonical_hash:
        reasons.append("OUTPUT_SPECIFICATION_BINDING_MISMATCH")
    if request.script_sha256 != specification.rendered_script_sha256:
        reasons.append("OUTPUT_SCRIPT_HASH_MISMATCH")
    if request.output_directory != specification.output_locations.get("container_output"):
        reasons.append("OUTPUT_DIRECTORY_BINDING_MISMATCH")
    if authorization_result_value is None:
        reasons.append("OUTPUT_PREPARATION_AUTHORIZATION_MISSING")
    else:
        if authorization_result_value.request_id != request.request_id or authorization_result_value.request_hash != request.canonical_hash:
            reasons.append("OUTPUT_AUTHORIZATION_BINDING_MISMATCH")
        if authorization_result_value.status is not OutputPreparationStatus.AUTHORIZED:
            reasons.append("OUTPUT_PREPARATION_AUTHORIZATION_NOT_AUTHORIZED")
        if request.action not in authorization_result_value.authorized_actions:
            reasons.append("OUTPUT_PREPARATION_ACTION_NOT_AUTHORIZED")
    return tuple(sorted(set(reasons)))


def create_output_recovery_request(
    specification: FinalExecutionSpecification,
    output_request: OutputPreparationRequest,
    failed_attempt: OutputPreparationAttemptEvidence,
    *,
    output_authorization: OutputPreparationAuthorizationResult,
    recovery_request_id: str,
    expected_owner: str,
    requested_by: str,
    reason: str,
    created_at: datetime | None = None,
) -> OutputRecoveryRequest:
    """Create a permission-only recovery request for one failed attempt."""

    binding = validate_output_governance_binding(specification, output_request, output_authorization)
    if binding:
        raise FinalReadinessValidationError("output request is not bound to the final specification: " + ",".join(binding))
    assert_request_hash(output_request)
    if failed_attempt.run_id != specification.run_id or failed_attempt.request_id != output_request.request_id or failed_attempt.request_hash != output_request.canonical_hash:
        raise FinalReadinessValidationError("failed output attempt is not bound to the authorized output request")
    if failed_attempt.status is not OutputPreparationAttemptStatus.FAILED:
        raise FinalReadinessValidationError("recovery requires a FAILED output preparation attempt")
    recoverable_failures = {
        "OUTPUT_DIRECTORY_MODE_NOT_PRIVATE",
        "OUTPUT_DIRECTORY_MODE_NORMALIZATION_FAILED",
    }
    if not recoverable_failures.intersection(failed_attempt.failures):
        raise FinalReadinessValidationError("failed attempt does not establish the recoverable mode failure")
    if not failed_attempt.remote_writes_performed:
        raise FinalReadinessValidationError("failed attempt does not establish that the directory exists")
    if failed_attempt.output_directory != output_request.output_directory:
        raise FinalReadinessValidationError("failed attempt output path mismatch")
    if failed_attempt.remote_command[:3] != ("mkdir", "-m", "700"):
        raise FinalReadinessValidationError("failed attempt was not the authorized exclusive directory creation")
    request = OutputRecoveryRequest(
        recovery_request_id=recovery_request_id,
        run_id=specification.run_id,
        output_request_id=output_request.request_id,
        output_request_hash=output_request.canonical_hash or "0" * 64,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        script_sha256=specification.rendered_script_sha256,
        failed_attempt_id=failed_attempt.attempt_id,
        output_directory=output_request.output_directory,
        approved_project_root=output_request.approved_project_root,
        target_host=output_request.target_host,
        target_user=output_request.target_user,
        expected_owner=expected_owner,
        requested_by=requested_by,
        reason=reason,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return request.model_copy(update={"canonical_hash": recovery_request_hash(request)})


def validate_output_recovery_authorization(
    request: OutputRecoveryRequest,
    authorization: OutputRecoveryAuthorization,
) -> OutputRecoveryAuthorizationResult:
    return recovery_authorization_result(request, authorization)


def _parse_remote_stat(stdout: str) -> tuple[str, str, str, str]:
    line = next((item.strip() for item in stdout.splitlines() if item.strip()), "")
    values = line.split("|", 3)
    if len(values) != 4:
        raise FinalReadinessValidationError("unexpected output directory stat result")
    owner_group = values[2]
    owner = owner_group.split(":", 1)[0]
    return values[0], values[1], owner, owner_group


def _recovery_ancestor_paths(path: str) -> tuple[str, ...]:
    parts = [item for item in path.split("/") if item]
    current = ""
    values: list[str] = []
    for part in parts[:-1]:
        current += "/" + part
        values.append(current)
    return tuple(values)


def _authorized_immediate_children(
    target_directory: str,
    target_directories: tuple[str, ...],
) -> tuple[str, ...]:
    """Return the exact child paths authorized below one target directory.

    A multi-directory output request may explicitly authorize a parent and
    its child directories.  The parent is therefore not required to be
    empty; only entries outside the authorized tree are unexpected.  Leaf
    directories still require an empty inventory.
    """

    parent = Path(target_directory)
    return tuple(sorted(
        child
        for child in target_directories
        if Path(child).parent == parent
    ))


def _inventory_entries(stdout: str) -> tuple[str, ...]:
    """Parse the bounded immediate-entry inventory from ``find``."""

    return tuple(sorted(item.strip() for item in stdout.splitlines() if item.strip()))


def _mode_equal(observed: str | None, expected: str) -> bool:
    if observed is None:
        return False
    return observed.lstrip("0") == expected.lstrip("0")


def _mode_has_setgid(mode: str | None) -> bool | None:
    if not mode:
        return None
    try:
        return bool(int(mode, 8) & posix_stat.S_ISGID)
    except ValueError:
        return None


def _acl_status(stdout: str, return_code: int) -> str:
    """Classify ACL evidence without treating an unavailable tool as PASS."""

    if return_code != 0:
        return "UNAVAILABLE"
    lines = [line.strip() for line in stdout.splitlines() if line.strip() and not line.startswith("#")]
    if not lines:
        return "MALFORMED"
    # The base user::, group::, mask:: and other:: entries are expected. Any
    # named entry or default ACL means mode bits alone cannot establish
    # private access for a newly created child.
    if any(line.startswith("default:") for line in lines):
        return "DEFAULT_ACL_PRESENT"
    if any(line.startswith("user:") and not line.startswith("user::") for line in lines):
        return "NAMED_ENTRIES_PRESENT"
    if any(line.startswith("group:") and not line.startswith("group::") for line in lines):
        return "NAMED_ENTRIES_PRESENT"
    required = ("user::", "group::", "other::")
    if not all(any(line.startswith(prefix) for line in lines) for prefix in required):
        return "MALFORMED"
    return "BASE_ONLY"


def execute_output_recovery(
    request: OutputRecoveryRequest,
    authorization_result_value: OutputRecoveryAuthorizationResult,
    failed_attempt: OutputPreparationAttemptEvidence,
    *,
    config: MN5ProviderConfig,
    attempt_id: str,
    started_at: datetime | None = None,
) -> OutputRecoveryEvidence:
    """Normalize the existing directory only; never delete or recreate it."""

    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", attempt_id) is None:
        raise FinalReadinessValidationError("unsafe output recovery attempt ID")
    assert_recovery_request_hash(request)
    started = started_at or datetime.now(timezone.utc)
    failures: list[str] = []
    command: tuple[str, ...] = ()
    mode_before = mode_after = owner_before = owner_after = None
    directory_empty = destination_is_symlink = None
    writes = False
    status = OutputRecoveryAttemptStatus.BLOCKED
    if authorization_result_value.status is not OutputRecoveryAuthorizationStatus.AUTHORIZED:
        failures.append("OUTPUT_RECOVERY_AUTHORIZATION_NOT_AUTHORIZED")
    elif request.action not in authorization_result_value.authorized_actions:
        failures.append("OUTPUT_RECOVERY_ACTION_NOT_AUTHORIZED")
    elif (
        failed_attempt.attempt_id != request.failed_attempt_id
        or failed_attempt.status is not OutputPreparationAttemptStatus.FAILED
        or failed_attempt.request_id != request.output_request_id
        or failed_attempt.request_hash != request.output_request_hash
        or not {"OUTPUT_DIRECTORY_MODE_NOT_PRIVATE", "OUTPUT_DIRECTORY_MODE_NORMALIZATION_FAILED"}.intersection(failed_attempt.failures)
        or not failed_attempt.remote_writes_performed
        or failed_attempt.remote_command[:3] != ("mkdir", "-m", "700")
        or failed_attempt.output_directory != request.output_directory
    ):
        failures.append("FAILED_OUTPUT_ATTEMPT_BINDING_INVALID")
    else:
        try:
            if request.target_host or request.target_user:
                config = config.model_copy(update={
                    "host": request.target_host or config.host,
                    "user": request.target_user or config.user,
                })
            actions = MN5ExecutionActions(config)
            parent = str(Path(request.output_directory).parent)
            parent_checks = [actions.control_read.run(item) for item in build_path_access_commands(parent)]
            output_dir = actions.control_read.run(validate_read_only_command(("test", "-d", request.output_directory)))
            symlink = actions.control_read.run(validate_read_only_command(("test", "-L", request.output_directory)))
            destination_is_symlink = symlink.return_code == 0
            ancestor_checks = [
                actions.control_read.run(validate_read_only_command(("test", "-L", item)))
                for item in _recovery_ancestor_paths(request.output_directory)
            ]
            stat_result = actions.control_read.run(build_remote_stat_command(request.output_directory))
            inventory_result = actions.control_read.run(build_empty_directory_inventory_command(request.output_directory)) if output_dir.return_code == 0 else None
            writable_result = actions.control_read.run(validate_read_only_command(("test", "-w", request.output_directory)))
            if stat_result.return_code == 0:
                file_type, mode_before, owner_before, _ = _parse_remote_stat(stat_result.stdout)
            else:
                file_type = ""
            directory_empty = inventory_result is not None and not inventory_result.stdout.strip()
            if parent_checks[0].return_code != 0 or parent_checks[2].return_code != 0:
                failures.append("OUTPUT_PARENT_NOT_ACCESSIBLE")
            if output_dir.return_code != 0:
                failures.append("OUTPUT_DIRECTORY_MISSING")
            if destination_is_symlink:
                failures.append("OUTPUT_DIRECTORY_IS_SYMLINK")
            if any(item.return_code == 0 for item in ancestor_checks):
                failures.append("OUTPUT_ANCESTOR_IS_SYMLINK")
            if file_type != "directory":
                failures.append("OUTPUT_PATH_NOT_DIRECTORY")
            if owner_before != request.expected_owner:
                failures.append("OUTPUT_DIRECTORY_OWNER_MISMATCH")
            if not _mode_equal(mode_before, request.expected_current_mode):
                failures.append("OUTPUT_DIRECTORY_MODE_NOT_RECOVERABLE")
            if not directory_empty:
                failures.append("OUTPUT_DIRECTORY_NOT_EMPTY")
            if writable_result.return_code != 0:
                failures.append("OUTPUT_DIRECTORY_NOT_WRITABLE")
            if not failures:
                action = actions.normalize_private_output_directory(request.output_directory)
                command = action.argv
                writes = True
                if action.status is not ValidationStatus.PASS:
                    failures.append("OUTPUT_DIRECTORY_MODE_NORMALIZATION_FAILED")
                else:
                    after = actions.control_read.run(build_remote_stat_command(request.output_directory))
                    if after.return_code != 0:
                        failures.append("OUTPUT_DIRECTORY_POST_NORMALIZATION_STAT_FAILED")
                    else:
                        after_type, mode_after, owner_after, _ = _parse_remote_stat(after.stdout)
                        if after_type != "directory" or not _mode_equal(mode_after, request.requested_mode) or owner_after != request.expected_owner:
                            failures.append("OUTPUT_DIRECTORY_POST_NORMALIZATION_VERIFICATION_FAILED")
                        final_write = actions.control_read.run(validate_read_only_command(("test", "-w", request.output_directory)))
                        if final_write.return_code != 0:
                            failures.append("OUTPUT_DIRECTORY_POST_NORMALIZATION_NOT_WRITABLE")
                        if not failures:
                            status = OutputRecoveryAttemptStatus.SUCCEEDED
        except Exception as exc:
            failures.append(type(exc).__name__)
            status = OutputRecoveryAttemptStatus.FAILED
    if failures and status is OutputRecoveryAttemptStatus.BLOCKED and authorization_result_value.status is OutputRecoveryAuthorizationStatus.AUTHORIZED:
        status = OutputRecoveryAttemptStatus.FAILED
    evidence = OutputRecoveryEvidence(
        attempt_id=attempt_id,
        recovery_request_id=request.recovery_request_id,
        recovery_request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        failed_attempt_id=request.failed_attempt_id,
        output_directory=request.output_directory,
        authorization_status=authorization_result_value.status,
        status=status,
        remote_command=command,
        mode_before=mode_before,
        mode_after=mode_after,
        owner_before=owner_before,
        owner_after=owner_after,
        directory_empty=directory_empty,
        destination_is_symlink=destination_is_symlink,
        started_at=started,
        finished_at=datetime.now(timezone.utc),
        failures=tuple(sorted(set(failures))),
        remote_writes_performed=writes,
    )
    return evidence.model_copy(update={"canonical_hash": canonical_hash(evidence)})


def output_preflight(
    request: OutputPreparationRequest,
    *,
    authorization_result_value: OutputPreparationAuthorizationResult | None = None,
    config: MN5ProviderConfig | None = None,
    live: bool = False,
    expect_existing: bool = False,
    checked_at: datetime | None = None,
) -> OutputPreflightEvidence:
    assert_request_hash(request)
    failures: list[str] = []
    auth_status = authorization_result_value.status.value if authorization_result_value else "MISSING"
    if authorization_result_value is None or authorization_result_value.status is not OutputPreparationStatus.AUTHORIZED:
        failures.append("OUTPUT_PREPARATION_AUTHORIZATION_NOT_AUTHORIZED")
    targets = request.target_directories or (request.output_directory,)
    parent = str(Path(request.output_directory).parent)
    parent_exists = parent_writable = output_exists = output_symlink = ancestors_safe = None
    observation = "NOT_RUN"
    mode = None
    parent_mode = None
    parent_setgid = None
    filesystem_type = None
    acl_status = "UNVERIFIED"
    directory_observations: list[dict[str, Any]] = []
    normalization_authorized = (
        request.action is OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE
        and request.mode_policy is OutputModePolicy.CLEAR_INHERITED_SPECIAL_BITS
        and OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE in (
            authorization_result_value.authorized_actions if authorization_result_value else ()
        )
    )
    if live:
        if config is None:
            raise FinalReadinessValidationError("live output preflight requires MN5 provider configuration")
        if request.target_host or request.target_user:
            config = config.model_copy(update={
                "host": request.target_host or config.host,
                "user": request.target_user or config.user,
            })
        actions = MN5ExecutionActions(config)
        observation = "LIVE_READ_ONLY"
        target_set = set(targets)
        for index, target_directory in enumerate(targets):
            target_parent = str(Path(target_directory).parent)
            planned_parent_creation = not expect_existing and target_parent in target_set
            results = [actions.control_read.run(command) for command in build_path_access_commands(target_parent)]
            observed_parent_exists = results[0].return_code == 0
            observed_parent_writable = results[2].return_code == 0
            target_failures: list[str] = []
            target_parent_stat = actions.control_read.run(build_remote_stat_command(target_parent))
            observed_parent_mode = None
            observed_parent_setgid = None
            if target_parent_stat.return_code == 0:
                parent_type, observed_parent_mode, _parent_owner, _parent_group = _parse_remote_stat(target_parent_stat.stdout)
                if parent_type != "directory":
                    target_failures.append("OUTPUT_PARENT_NOT_DIRECTORY")
                observed_parent_setgid = _mode_has_setgid(observed_parent_mode)
            elif not planned_parent_creation:
                target_failures.append("OUTPUT_PARENT_METADATA_UNAVAILABLE")
            parent_realpath = actions.control_read.run(build_realpath_command(target_parent))
            if not planned_parent_creation and (parent_realpath.return_code != 0 or parent_realpath.stdout.strip() != str(Path(target_parent))):
                target_failures.append("OUTPUT_PARENT_REALPATH_UNVERIFIED")
            filesystem = actions.control_read.run(build_filesystem_type_command(target_parent))
            observed_filesystem = filesystem.stdout.strip() or None
            if not planned_parent_creation and (filesystem.return_code != 0 or not observed_filesystem):
                target_failures.append("OUTPUT_PARENT_FILESYSTEM_UNVERIFIED")
            acl = actions.control_read.run(build_acl_command(target_parent))
            observed_acl = _acl_status(acl.stdout, acl.return_code)
            if not planned_parent_creation and observed_acl == "UNAVAILABLE":
                target_failures.append("OUTPUT_PARENT_ACL_UNVERIFIED")
            elif not planned_parent_creation and observed_acl in {"MALFORMED", "NAMED_ENTRIES_PRESENT", "DEFAULT_ACL_PRESENT"}:
                target_failures.append(f"OUTPUT_PARENT_ACL_{observed_acl}")
            observed_output_exists = actions.control_read.run(validate_read_only_command(("test", "-e", target_directory))).return_code == 0
            observed_output_symlink = actions.control_read.run(validate_read_only_command(("test", "-L", target_directory))).return_code == 0
            ancestor_results = [
                actions.control_read.run(validate_read_only_command(("test", "-L", ancestor)))
                for ancestor in _recovery_ancestor_paths(target_directory)
            ]
            observed_ancestors_safe = all(item.return_code != 0 for item in ancestor_results)
            if not observed_parent_exists and not planned_parent_creation:
                target_failures.append("OUTPUT_PARENT_MISSING")
            if not observed_parent_writable and not planned_parent_creation:
                target_failures.append("OUTPUT_PARENT_NOT_WRITABLE")
            if observed_parent_setgid and not normalization_authorized:
                target_failures.append("OUTPUT_PERMISSION_NORMALIZATION_NOT_AUTHORIZED")
            if observed_parent_setgid is None and not planned_parent_creation:
                target_failures.append("OUTPUT_PARENT_MODE_UNVERIFIED")
            if expect_existing:
                if not observed_output_exists:
                    target_failures.append("OUTPUT_DESTINATION_MISSING")
            elif observed_output_exists:
                target_failures.append("OUTPUT_DESTINATION_ALREADY_EXISTS")
            if observed_output_symlink:
                target_failures.append("OUTPUT_DESTINATION_IS_SYMLINK")
            if not observed_ancestors_safe:
                target_failures.append("OUTPUT_ANCESTOR_IS_SYMLINK")
            target_type = target_mode = target_owner = None
            target_filesystem = observed_filesystem
            target_acl = observed_acl
            authorized_children = _authorized_immediate_children(target_directory, targets)
            observed_entries: tuple[str, ...] = ()
            unexpected_entries: tuple[str, ...] = ()
            missing_authorized_children: tuple[str, ...] = ()
            if expect_existing:
                target_stat = actions.control_read.run(build_remote_stat_command(target_directory))
                if target_stat.return_code != 0:
                    target_failures.append("OUTPUT_DESTINATION_METADATA_UNAVAILABLE")
                else:
                    target_type, target_mode, target_owner, _target_group = _parse_remote_stat(target_stat.stdout)
                    if target_type != "directory":
                        target_failures.append("OUTPUT_DESTINATION_NOT_DIRECTORY")
                    if not _mode_equal(target_mode, request.requested_mode):
                        target_failures.append("OUTPUT_DESTINATION_MODE_NOT_PRIVATE")
                    if request.target_user and target_owner != request.target_user:
                        target_failures.append("OUTPUT_DESTINATION_OWNER_MISMATCH")
                target_filesystem_result = actions.control_read.run(build_filesystem_type_command(target_directory))
                target_filesystem = target_filesystem_result.stdout.strip() or None
                if target_filesystem_result.return_code != 0 or not target_filesystem:
                    target_failures.append("OUTPUT_DESTINATION_FILESYSTEM_UNVERIFIED")
                target_acl_result = actions.control_read.run(build_acl_command(target_directory))
                target_acl = _acl_status(target_acl_result.stdout, target_acl_result.return_code)
                if target_acl != "BASE_ONLY":
                    target_failures.append(f"OUTPUT_DESTINATION_ACL_{target_acl}")
                inventory = actions.control_read.run(build_empty_directory_inventory_command(target_directory))
                if inventory.return_code != 0:
                    target_failures.append("OUTPUT_DESTINATION_INVENTORY_UNAVAILABLE")
                else:
                    observed_entries = _inventory_entries(inventory.stdout)
                    authorized_set = set(authorized_children)
                    observed_set = set(observed_entries)
                    unexpected_entries = tuple(sorted(observed_set - authorized_set))
                    missing_authorized_children = tuple(sorted(authorized_set - observed_set))
                    if unexpected_entries:
                        target_failures.append("OUTPUT_DESTINATION_NOT_EMPTY")
                        target_failures.extend(
                            f"OUTPUT_DESTINATION_UNAUTHORIZED_ENTRY:{entry}"
                            for entry in unexpected_entries
                        )
                    target_failures.extend(
                        f"OUTPUT_AUTHORIZED_CHILD_MISSING:{entry}"
                        for entry in missing_authorized_children
                    )
                if inventory.return_code != 0:
                    observed_entries = ()
                    unexpected_entries = ()
                    missing_authorized_children = ()
            suffix = "" if index == 0 else f":{target_directory}"
            failures.extend(item + suffix for item in target_failures)
            directory_observations.append({
                "path": target_directory,
                "parent": target_parent,
                "parent_exists": observed_parent_exists,
                "parent_writable": observed_parent_writable,
                "parent_mode": observed_parent_mode,
                "parent_setgid": observed_parent_setgid,
                "output_exists": observed_output_exists,
                "output_is_symlink": observed_output_symlink,
                "output_type": target_type,
                "output_mode": target_mode,
                "output_owner": target_owner,
                "ancestors_safe": observed_ancestors_safe,
                "filesystem_type": target_filesystem,
                "acl_status": target_acl,
                "authorized_child_directories": authorized_children,
                "observed_entries": observed_entries,
                "unexpected_entries": unexpected_entries,
                "missing_authorized_children": missing_authorized_children,
                "failures": tuple(target_failures),
            })
            if index == 0:
                parent_exists = observed_parent_exists
                parent_writable = observed_parent_writable
                parent_mode = observed_parent_mode
                parent_setgid = observed_parent_setgid
                output_exists = observed_output_exists
                output_symlink = observed_output_symlink
                ancestors_safe = observed_ancestors_safe
                filesystem_type = target_filesystem
                acl_status = target_acl
                mode = target_mode
    else:
        failures.append("LIVE_OUTPUT_PREFLIGHT_NOT_RUN")
    status = OutputPreparationStatus.READY if not failures else OutputPreparationStatus.BLOCKED
    evidence = OutputPreflightEvidence(
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        output_directory=request.output_directory,
        stdout_path=request.stdout_path,
        stderr_path=request.stderr_path,
        authorization_status=auth_status,
        mode_observed=mode,
        parent_exists=parent_exists,
        parent_writable=parent_writable,
        output_exists=output_exists,
        output_is_symlink=output_symlink,
        ancestors_safe=ancestors_safe,
        parent_mode_observed=parent_mode,
        parent_setgid_observed=parent_setgid,
        mode_policy=request.mode_policy,
        permission_normalization_authorized=normalization_authorized,
        filesystem_type=filesystem_type,
        acl_status=acl_status,
        remote_observation=observation,
        status=status,
        failures=tuple(sorted(set(failures))),
        target_directories=targets,
        directory_observations=tuple(directory_observations),
        checked_at=checked_at or datetime.now(timezone.utc),
    )
    return evidence.model_copy(update={"canonical_hash": canonical_hash(evidence)})


def execute_output_preparation(
    request: OutputPreparationRequest,
    authorization_result_value: OutputPreparationAuthorizationResult,
    *,
    config: MN5ProviderConfig,
    attempt_id: str,
    started_at: datetime | None = None,
) -> OutputPreparationAttemptEvidence:
    """Create the exact output directory only after its separate approval."""

    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", attempt_id):
        raise FinalReadinessValidationError("unsafe output preparation attempt ID")
    assert_request_hash(request)
    started = started_at or datetime.now(timezone.utc)
    failures: list[str] = []
    command: tuple[str, ...] = ()
    normalization_command: tuple[str, ...] = ()
    commands: list[tuple[str, ...]] = []
    normalization_commands: list[tuple[str, ...]] = []
    mode_before = mode_after = None
    parent_mode_observed = parent_setgid_observed = None
    filesystem_type = None
    acl_status = "UNVERIFIED"
    writes = False
    status = OutputPreparationAttemptStatus.BLOCKED
    if authorization_result_value.status is not OutputPreparationStatus.AUTHORIZED:
        failures.append("OUTPUT_PREPARATION_AUTHORIZATION_NOT_AUTHORIZED")
    elif request.action not in authorization_result_value.authorized_actions:
        failures.append("OUTPUT_PREPARATION_ACTION_NOT_AUTHORIZED")
    else:
        try:
            if request.target_host or request.target_user:
                config = config.model_copy(update={
                    "host": request.target_host or config.host,
                    "user": request.target_user or config.user,
                })
            preflight = output_preflight(
                request,
                authorization_result_value=authorization_result_value,
                config=config,
                live=True,
            )
            parent_mode_observed = preflight.parent_mode_observed
            parent_setgid_observed = preflight.parent_setgid_observed
            filesystem_type = preflight.filesystem_type
            acl_status = preflight.acl_status
            if preflight.status is not OutputPreparationStatus.READY:
                failures.extend(preflight.failures)
            else:
                actions = MN5ExecutionActions(config)
                for index, target_directory in enumerate(request.target_directories or (request.output_directory,)):
                    action = actions.create_private_output_directory(target_directory)
                    commands.append(action.argv)
                    if index == 0:
                        command = action.argv
                    writes = writes or action.status is ValidationStatus.PASS
                    if action.status is not ValidationStatus.PASS:
                        failures.append("OUTPUT_DIRECTORY_CREATE_FAILED" if index == 0 else f"OUTPUT_DIRECTORY_CREATE_FAILED:{target_directory}")
                        break
                    symlink_result = actions.control_read.run(validate_read_only_command(("test", "-L", target_directory)))
                    stat_result = actions.control_read.run(build_remote_stat_command(target_directory))
                    if symlink_result.return_code == 0:
                        failures.append("OUTPUT_DIRECTORY_IS_SYMLINK" if index == 0 else f"OUTPUT_DIRECTORY_IS_SYMLINK:{target_directory}")
                    if stat_result.return_code != 0:
                        failures.append("OUTPUT_DIRECTORY_POST_CREATE_STAT_FAILED" if index == 0 else f"OUTPUT_DIRECTORY_POST_CREATE_STAT_FAILED:{target_directory}")
                        break
                    file_type, observed_mode_before, owner_before, _ = _parse_remote_stat(stat_result.stdout)
                    if index == 0:
                        mode_before = observed_mode_before
                    destination_realpath = actions.control_read.run(build_realpath_command(target_directory))
                    if destination_realpath.return_code != 0 or destination_realpath.stdout.strip() != str(Path(target_directory)):
                        failures.append("OUTPUT_DESTINATION_REALPATH_MISMATCH" if index == 0 else f"OUTPUT_DESTINATION_REALPATH_MISMATCH:{target_directory}")
                    if file_type != "directory":
                        failures.append("OUTPUT_PATH_NOT_DIRECTORY" if index == 0 else f"OUTPUT_PATH_NOT_DIRECTORY:{target_directory}")
                    if request.target_user and owner_before != request.target_user:
                        failures.append("OUTPUT_DIRECTORY_OWNER_MISMATCH" if index == 0 else f"OUTPUT_DIRECTORY_OWNER_MISMATCH:{target_directory}")
                    if request.action is OutputPreparationAction.CREATE_OUTPUT_DIRECTORY_AND_NORMALIZE_MODE:
                        normalize = actions.normalize_private_output_directory(target_directory)
                        normalization_commands.append(normalize.argv)
                        if index == 0:
                            normalization_command = normalize.argv
                        writes = True
                        if normalize.status is not ValidationStatus.PASS:
                            failures.append("OUTPUT_DIRECTORY_MODE_NORMALIZATION_FAILED" if index == 0 else f"OUTPUT_DIRECTORY_MODE_NORMALIZATION_FAILED:{target_directory}")
                            break
                        final_stat = actions.control_read.run(build_remote_stat_command(target_directory))
                        final_acl = actions.control_read.run(build_acl_command(target_directory))
                        observed_acl_status = _acl_status(final_acl.stdout, final_acl.return_code)
                        if index == 0:
                            acl_status = observed_acl_status
                        if final_stat.return_code != 0:
                            failures.append("OUTPUT_DIRECTORY_POST_NORMALIZATION_STAT_FAILED" if index == 0 else f"OUTPUT_DIRECTORY_POST_NORMALIZATION_STAT_FAILED:{target_directory}")
                        else:
                            final_type, observed_mode_after, final_owner, _ = _parse_remote_stat(final_stat.stdout)
                            if index == 0:
                                mode_after = observed_mode_after
                            if final_type != "directory" or not _mode_equal(observed_mode_after, request.requested_mode):
                                failures.append("OUTPUT_DIRECTORY_MODE_NOT_PRIVATE" if index == 0 else f"OUTPUT_DIRECTORY_MODE_NOT_PRIVATE:{target_directory}")
                            if request.target_user and final_owner != request.target_user:
                                failures.append("OUTPUT_DIRECTORY_OWNER_MISMATCH" if index == 0 else f"OUTPUT_DIRECTORY_OWNER_MISMATCH:{target_directory}")
                        if observed_acl_status != "BASE_ONLY":
                            failures.append("OUTPUT_DIRECTORY_ACL_NOT_PRIVATE" if index == 0 else f"OUTPUT_DIRECTORY_ACL_NOT_PRIVATE:{target_directory}")
                    else:
                        if index == 0:
                            mode_after = observed_mode_before
                        if not _mode_equal(observed_mode_before, request.requested_mode):
                            failures.append("OUTPUT_DIRECTORY_MODE_NOT_PRIVATE" if index == 0 else f"OUTPUT_DIRECTORY_MODE_NOT_PRIVATE:{target_directory}")
                if not failures:
                    status = OutputPreparationAttemptStatus.SUCCEEDED
        except Exception as exc:
            failures.append(type(exc).__name__)
            status = OutputPreparationAttemptStatus.FAILED
    if failures and status is OutputPreparationAttemptStatus.BLOCKED and authorization_result_value.status is OutputPreparationStatus.AUTHORIZED:
        status = OutputPreparationAttemptStatus.FAILED
    finished = datetime.now(timezone.utc)
    evidence = OutputPreparationAttemptEvidence(
        attempt_id=attempt_id,
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        output_directory=request.output_directory,
        authorization_status=authorization_result_value.status,
        status=status,
        remote_command=command,
        normalization_command=normalization_command,
        mode_policy=request.mode_policy,
        parent_mode_observed=parent_mode_observed,
        parent_setgid_observed=parent_setgid_observed,
        mode_before=mode_before,
        mode_after=mode_after,
        filesystem_type=filesystem_type,
        acl_status=acl_status,
        started_at=started,
        finished_at=finished,
        failures=tuple(sorted(set(failures))),
        remote_writes_performed=writes,
        target_directories=request.target_directories or (request.output_directory,),
        remote_commands=tuple(commands),
        normalization_commands=tuple(normalization_commands),
    )
    return evidence.model_copy(update={"canonical_hash": canonical_hash(evidence)})


def scheduler_test_only(
    specification: FinalExecutionSpecification,
    script: str,
    *,
    config: MN5ProviderConfig,
    validation_id: str,
    validated_at: datetime | None = None,
) -> SchedulerValidationEvidence:
    observed_hash = hashlib.sha256(script.encode("utf-8")).hexdigest()
    if observed_hash != specification.rendered_script_sha256:
        raise FinalReadinessValidationError("scheduler validation script hash does not match final specification")
    action = MN5ExecutionActions(config).scheduler_test_only(script)
    scheduler_findings: list[str] = []
    if action.status is ValidationStatus.PASS:
        scheduler_findings.append("SBATCH_TEST_ONLY_ACCEPTED")
    else:
        scheduler_findings.append("SBATCH_TEST_ONLY_FAILED")
    scheduler_output = f"{action.stdout}\n{action.stderr}"
    for label, pattern in (
        ("PARTITION", r"(?i)\bpartition(?:name)?\s*[:=]\s*([A-Za-z0-9_.-]+)"),
        ("NODE", r"(?i)\b(?:node|nodelist)\s*[:=]\s*([A-Za-z0-9_.-]+)"),
    ):
        match = re.search(pattern, scheduler_output)
        if match:
            scheduler_findings.append(f"{label}_OBSERVED:{match.group(1)}")
    evidence = SchedulerValidationEvidence(
        validation_id=validation_id,
        run_id=specification.run_id,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        script_reference=specification.script_reference,
        script_sha256=observed_hash,
        command=action.argv,
        status="PASS" if action.status is ValidationStatus.PASS else "BLOCKED",
        return_code=action.return_code,
        stdout=action.stdout,
        stderr=action.stderr,
        findings=tuple(scheduler_findings),
        validated_at=validated_at or datetime.now(timezone.utc),
    )
    return evidence.model_copy(update={"canonical_hash": canonical_hash(evidence)})


def _scheduler_binding_reasons(
    specification: FinalExecutionSpecification,
    evidence: SchedulerValidationEvidence | None,
) -> tuple[str, ...]:
    if evidence is None:
        return ("SCHEDULER_VALIDATION_MISSING",)
    reasons: list[str] = []
    try:
        assert_canonical_hash(evidence)
    except Exception:
        reasons.append("SCHEDULER_VALIDATION_HASH_INVALID")
    if evidence.status != "PASS" or evidence.return_code != 0:
        reasons.append("SCHEDULER_TEST_ONLY_NOT_PASS")
    if evidence.command != ("sbatch", "--test-only"):
        reasons.append("SCHEDULER_TEST_ONLY_COMMAND_INVALID")
    if evidence.specification_id != specification.specification_id or evidence.specification_hash != specification.canonical_hash:
        reasons.append("SCHEDULER_SPECIFICATION_BINDING_MISMATCH")
    if evidence.script_sha256 != specification.rendered_script_sha256:
        reasons.append("SCHEDULER_SCRIPT_HASH_MISMATCH")
    return tuple(sorted(set(reasons)))


def _recovery_binding_reasons(
    specification: FinalExecutionSpecification,
    output_request: OutputPreparationRequest | None,
    recovery_request: OutputRecoveryRequest | None,
    recovery_authorization: OutputRecoveryAuthorizationResult | None,
    recovery_evidence: OutputRecoveryEvidence | None,
) -> tuple[str, ...]:
    if recovery_request is None or recovery_authorization is None or recovery_evidence is None:
        return ("OUTPUT_RECOVERY_NOT_VERIFIED",)
    reasons: list[str] = []
    try:
        assert_recovery_request_hash(recovery_request)
    except Exception:
        reasons.append("OUTPUT_RECOVERY_REQUEST_HASH_INVALID")
    if output_request is None or recovery_request.output_request_id != output_request.request_id or recovery_request.output_request_hash != output_request.canonical_hash:
        reasons.append("OUTPUT_RECOVERY_OUTPUT_REQUEST_BINDING_MISMATCH")
    if recovery_request.run_id != specification.run_id or recovery_request.specification_id != specification.specification_id or recovery_request.specification_hash != specification.canonical_hash:
        reasons.append("OUTPUT_RECOVERY_SPECIFICATION_BINDING_MISMATCH")
    if recovery_request.script_sha256 != specification.rendered_script_sha256:
        reasons.append("OUTPUT_RECOVERY_SCRIPT_HASH_MISMATCH")
    if recovery_authorization.recovery_request_id != recovery_request.recovery_request_id or recovery_authorization.recovery_request_hash != recovery_request.canonical_hash:
        reasons.append("OUTPUT_RECOVERY_AUTHORIZATION_BINDING_MISMATCH")
    if recovery_authorization.status is not OutputRecoveryAuthorizationStatus.AUTHORIZED:
        reasons.append("OUTPUT_RECOVERY_AUTHORIZATION_NOT_AUTHORIZED")
    if OutputRecoveryAction.NORMALIZE_OUTPUT_DIRECTORY_MODE not in recovery_authorization.authorized_actions:
        reasons.append("OUTPUT_RECOVERY_ACTION_NOT_AUTHORIZED")
    if recovery_evidence.recovery_request_id != recovery_request.recovery_request_id or recovery_evidence.recovery_request_hash != recovery_request.canonical_hash:
        reasons.append("OUTPUT_RECOVERY_EVIDENCE_BINDING_MISMATCH")
    if recovery_evidence.status is not OutputRecoveryAttemptStatus.SUCCEEDED:
        reasons.append("OUTPUT_RECOVERY_NOT_SUCCEEDED")
    if recovery_evidence.mode_after is not None and not _mode_equal(recovery_evidence.mode_after, recovery_request.requested_mode):
        reasons.append("OUTPUT_RECOVERY_MODE_NOT_VERIFIED")
    if recovery_evidence.owner_after != recovery_request.expected_owner:
        reasons.append("OUTPUT_RECOVERY_OWNER_NOT_VERIFIED")
    if recovery_evidence.directory_empty is not True or recovery_evidence.destination_is_symlink is not False:
        reasons.append("OUTPUT_RECOVERY_PATH_OR_CONTENT_NOT_VERIFIED")
    return tuple(sorted(set(reasons)))


def assess_final_readiness(
    specification: FinalExecutionSpecification,
    *,
    script: str | None = None,
    output_evidence: OutputPreflightEvidence | None = None,
    output_attempt: OutputPreparationAttemptEvidence | None = None,
    scheduler_evidence: SchedulerValidationEvidence | None = None,
    output_request: OutputPreparationRequest | None = None,
    output_authorization: OutputPreparationAuthorizationResult | None = None,
    recovery_request: OutputRecoveryRequest | None = None,
    recovery_authorization: OutputRecoveryAuthorizationResult | None = None,
    recovery_evidence: OutputRecoveryEvidence | None = None,
    revision: int = 17,
    created_at: datetime | None = None,
) -> FinalExecutionReadiness:
    findings_by_code = {item.code: item for item in specification.readiness_findings}
    output_governance_reasons = validate_output_governance_binding(
        specification, output_request, output_authorization
    )
    if not output_governance_reasons:
        findings_by_code.pop("OUTPUT_PREPARATION_AUTHORIZATION_REQUIRED", None)
    else:
        findings_by_code["OUTPUT_PREPARATION_AUTHORIZATION_REQUIRED"] = ReadinessFinding(
            code="OUTPUT_PREPARATION_AUTHORIZATION_REQUIRED",
            severity="BLOCKER",
            message="current output authorization is missing, stale, or not bound to the final specification",
            evidence=output_governance_reasons,
        )
    scheduler_reasons = _scheduler_binding_reasons(specification, scheduler_evidence)
    if not scheduler_reasons:
        findings_by_code.pop("SCHEDULER_TEST_ONLY_REQUIRED", None)
    else:
        findings_by_code["SCHEDULER_TEST_ONLY_REQUIRED"] = ReadinessFinding(
            code="SCHEDULER_TEST_ONLY_REQUIRED",
            severity="BLOCKER",
            message="the latest scheduler test-only evidence is missing, stale, or failed",
            evidence=scheduler_reasons,
        )
    output_status = "BLOCKED"
    recovery_reasons = _recovery_binding_reasons(
        specification, output_request, recovery_request, recovery_authorization, recovery_evidence
    )
    if not recovery_reasons:
        output_status = "MATERIALIZED"
        for code in ("TARGET_OUTPUT_DIRECTORY_NOT_VERIFIED", "OUTPUT_DIRECTORY_NOT_VERIFIED", "OUTPUT_DIRECTORY_NOT_MATERIALIZED", "OUTPUT_PREPARATION_FAILED"):
            findings_by_code.pop(code, None)
    elif output_attempt is not None and output_attempt.status is OutputPreparationAttemptStatus.SUCCEEDED:
        output_status = "MATERIALIZED"
        for code in ("TARGET_OUTPUT_DIRECTORY_NOT_VERIFIED", "OUTPUT_DIRECTORY_NOT_VERIFIED", "OUTPUT_DIRECTORY_NOT_MATERIALIZED", "OUTPUT_PREPARATION_FAILED"):
            findings_by_code.pop(code, None)
    elif output_attempt is not None:
        output_status = "BLOCKED"
        findings_by_code["OUTPUT_PREPARATION_FAILED"] = ReadinessFinding(
            code="OUTPUT_PREPARATION_FAILED",
            severity="BLOCKER",
            message="the latest output preparation attempt failed and requires governed recovery",
            evidence=(output_attempt.attempt_id, *output_attempt.failures),
        )
        findings_by_code["OUTPUT_DIRECTORY_NOT_MATERIALIZED"] = ReadinessFinding(
            code="OUTPUT_DIRECTORY_NOT_MATERIALIZED",
            severity="BLOCKER",
            message="output directory materialization has not been verified after the failed preparation attempt",
            evidence=(output_attempt.attempt_id, specification.output_locations["container_output"]),
        )
    elif output_evidence is not None:
        output_status = output_evidence.status.value
        if output_evidence.status is not OutputPreparationStatus.READY:
            findings_by_code["OUTPUT_DIRECTORY_NOT_READY"] = ReadinessFinding(code="OUTPUT_DIRECTORY_NOT_READY", severity="BLOCKER", message="output preflight did not establish a safe prepared destination", evidence=(specification.output_locations["container_output"],))
        else:
            findings_by_code["OUTPUT_DIRECTORY_NOT_MATERIALIZED"] = ReadinessFinding(code="OUTPUT_DIRECTORY_NOT_MATERIALIZED", severity="BLOCKER", message="read-only preflight does not create the output directory", evidence=(specification.output_locations["container_output"],))
    else:
        findings_by_code["OUTPUT_PREFLIGHT_REQUIRED"] = ReadinessFinding(code="OUTPUT_PREFLIGHT_REQUIRED", severity="BLOCKER", message="output preparation preflight evidence is absent", evidence=("output-preparation-preflight",))
    scheduler_status = "PASS" if not scheduler_reasons else "BLOCKED"
    findings = tuple(findings_by_code.values())
    readiness = FinalExecutionReadiness(
        readiness_id=f"final-readiness-r{revision}-{specification.specification_id}",
        run_id=specification.run_id,
        specification_id=specification.specification_id,
        specification_hash=specification.canonical_hash or "0" * 64,
        original_blueprint_id=specification.original_blueprint_id,
        original_blueprint_hash=specification.original_blueprint_hash,
        artifact_readiness="READY" if specification.artifact_binding.target_verification_status == "PASS" else "BLOCKED",
        execution_plan_validity=(
            "PASS"
            if not validate_provider_execution_plan(specification.provider_execution_plan)
            and (
                script is None
                or not validate_final_script(
                    script,
                    specification.provider_execution_plan,
                    sif_sha256=specification.artifact_binding.target_sif_sha256,
                    hold_policy=specification.hold_policy,
                )
            )
            else "BLOCKED"
        ),
        output_directory_readiness=output_status,
        scheduler_eligibility=scheduler_status,
        compute_node_runtime_prerequisites="UNVERIFIED",
        scientific_invariants=specification.scientific_invariant_checks,
        findings=findings,
        execution_readiness="BLOCKED",
        created_at=created_at or datetime.now(timezone.utc),
    )
    return readiness.model_copy(update={"canonical_hash": canonical_hash(readiness)})


def load_final_specification(path: Path) -> FinalExecutionSpecification:
    value = FinalExecutionSpecification.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_canonical_hash(value)
    return value


def readiness_revision_from_path(path: Path) -> int:
    """Return the numeric revision encoded by a readiness evidence filename."""

    match = _FINAL_READINESS_FILENAME.fullmatch(path.name)
    if match is None:
        raise FinalReadinessValidationError(f"invalid final-readiness filename: {path.name}")
    return int(match.group("revision"))


def discover_final_readiness_paths(run_path: Path) -> tuple[Path, ...]:
    """Discover numbered readiness records without trusting their contents."""

    paths = [
        path
        for path in run_path.glob("*-final-execution-readiness.json")
        if _FINAL_READINESS_FILENAME.fullmatch(path.name)
    ]
    return tuple(sorted(paths, key=lambda item: (readiness_revision_from_path(item), item.name)))


def next_final_readiness_path(run_path: Path) -> tuple[int, Path]:
    """Choose the next append-only readiness pathname.

    Filename discovery intentionally includes malformed records.  A malformed
    historical record must still reserve its revision and must never be
    replaced by a later writer.
    """

    paths = discover_final_readiness_paths(run_path)
    revision = max((readiness_revision_from_path(path) for path in paths), default=0) + 1
    return revision, run_path / f"{revision}-final-execution-readiness.json"


def load_final_readiness(path: Path) -> FinalExecutionReadiness:
    """Load one readiness record and verify its canonical evidence hash."""

    try:
        value = FinalExecutionReadiness.model_validate(json.loads(path.read_text(encoding="utf-8")))
        assert_canonical_hash(value)
    except Exception as exc:
        if isinstance(exc, FinalReadinessValidationError):
            raise
        raise FinalReadinessValidationError(f"invalid final readiness evidence {path}: {exc}") from exc
    # Revision 16 is a preserved legacy record whose readiness_id predates the
    # revision token.  The numbered filename is the compatibility boundary;
    # newly generated records include the revision in their readiness_id.
    return value


def select_latest_final_readiness(
    run_path: Path,
    *,
    specification: FinalExecutionSpecification | None = None,
) -> tuple[Path, FinalExecutionReadiness]:
    """Select the highest numbered readiness revision under fail-closed rules.

    The newest filename is authoritative.  It must parse, have a valid
    canonical hash, and, when a specification is supplied, bind to that exact
    specification.  The selector never silently falls back to an older record
    when the latest record is malformed, stale, or conflicting.
    """

    paths = discover_final_readiness_paths(run_path)
    if not paths:
        raise FinalReadinessValidationError("final readiness evidence is missing")
    path = paths[-1]
    value = load_final_readiness(path)
    if specification is not None:
        if value.run_id != specification.run_id:
            raise FinalReadinessValidationError("latest readiness run binding mismatch")
        if value.specification_id != specification.specification_id or value.specification_hash != specification.canonical_hash:
            raise FinalReadinessValidationError("latest readiness specification binding mismatch")
    return path, value


def append_final_readiness(
    run_path: Path,
    readiness_factory: Callable[[int], FinalExecutionReadiness],
    *,
    max_attempts: int = 64,
) -> tuple[Path, FinalExecutionReadiness]:
    """Append a readiness revision using exclusive creation.

    The factory is called with the selected revision so the revision is part of
    the canonical identity before the exclusive file create.  A collision is
    retried against a newly discovered next revision; no existing file is ever
    opened for replacement.
    """

    run_path.mkdir(parents=True, exist_ok=True)
    for _ in range(max_attempts):
        revision, path = next_final_readiness_path(run_path)
        value = readiness_factory(revision)
        if not isinstance(value, FinalExecutionReadiness):
            raise FinalReadinessValidationError("readiness factory returned an invalid model")
        assert_canonical_hash(value)
        try:
            with path.open("x", encoding="utf-8") as handle:
                json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
                handle.write("\n")
        except FileExistsError:
            continue
        return path, value
    raise FinalReadinessValidationError("could not append readiness evidence without a revision collision")


def select_latest_scheduler_validation(
    run_path: Path,
    *,
    specification: FinalExecutionSpecification | None = None,
) -> tuple[Path, SchedulerValidationEvidence] | None:
    """Select the newest numbered scheduler evidence and reject stale latest data."""

    paths = [
        path
        for path in run_path.glob("*-scheduler-test-only-validation.json")
        if _SCHEDULER_VALIDATION_FILENAME.fullmatch(path.name)
    ]
    if not paths:
        return None
    paths.sort(key=lambda item: int(_SCHEDULER_VALIDATION_FILENAME.fullmatch(item.name).group("revision")))
    path = paths[-1]
    try:
        value = load_scheduler_validation(path)
    except Exception as exc:
        if isinstance(exc, FinalReadinessValidationError):
            raise
        raise FinalReadinessValidationError(f"invalid scheduler validation evidence {path}: {exc}") from exc
    if specification is not None:
        reasons = _scheduler_binding_reasons(specification, value)
        if reasons:
            raise FinalReadinessValidationError(
                "latest scheduler validation is stale or invalid: " + ",".join(reasons)
            )
    return path, value


def load_output_request(path: Path) -> OutputPreparationRequest:
    value = OutputPreparationRequest.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_request_hash(value)
    return value


def output_authorization_correction_directory(run_path: Path, correction_id: str) -> Path:
    """Return one bounded append-only output-authorization correction directory."""

    if _OUTPUT_CORRECTION_ID.fullmatch(correction_id) is None:
        raise FinalReadinessValidationError("unsafe output authorization correction identifier")
    return run_path / _OUTPUT_CORRECTIONS_DIRNAME / correction_id


def _discover_output_authorization_correction_ids(run_path: Path) -> tuple[str, ...]:
    root = run_path / _OUTPUT_CORRECTIONS_DIRNAME
    if not root.exists():
        return ()
    if not root.is_dir():
        raise FinalReadinessValidationError("output authorization correction root is not a directory")
    ids: list[str] = []
    for child in root.iterdir():
        if not child.is_dir() or _OUTPUT_CORRECTION_ID.fullmatch(child.name) is None:
            raise FinalReadinessValidationError("invalid output authorization correction directory")
        ids.append(child.name)
    return tuple(sorted(ids))


def _standard_authorization_result(
    correction: OutputPreparationAuthorizationCorrectionResult,
) -> OutputPreparationAuthorizationResult:
    return OutputPreparationAuthorizationResult(
        request_id=correction.request_id,
        request_hash=correction.request_hash,
        status=correction.status,
        authorized_by=correction.authorized_by,
        authorized_actions=correction.authorized_actions,
        reasons=correction.reasons,
    )


def load_effective_output_authorization(
    run_path: Path,
    request: OutputPreparationRequest,
    *,
    specification_id: str,
    specification_hash: str,
    correction_id: str | None = None,
) -> tuple[OutputPreparationAuthorizationResult | None, Path | None]:
    """Load the original result or one independently validated correction.

    The original fixed-name result is never replaced.  If a correction exists,
    the correction directory must be complete and valid; the loader never
    falls back to the blocked original record after a malformed correction.
    """

    original_path = run_path / "16-output-preparation-authorization-result.json"
    original: OutputPreparationAuthorizationResult | None = None
    if original_path.is_file():
        original = OutputPreparationAuthorizationResult.model_validate(
            json.loads(original_path.read_text(encoding="utf-8"))
        )

    correction_ids = _discover_output_authorization_correction_ids(run_path)
    if correction_id is not None:
        correction_directory = output_authorization_correction_directory(run_path, correction_id)
        if correction_id not in correction_ids:
            raise FinalReadinessValidationError("requested output authorization correction is missing")
    elif len(correction_ids) > 1:
        raise FinalReadinessValidationError("multiple output authorization corrections require explicit correction ID")
    else:
        correction_directory = (
            output_authorization_correction_directory(run_path, correction_ids[0])
            if correction_ids
            else None
        )

    if correction_directory is None:
        return original, None
    if original is None:
        raise FinalReadinessValidationError("original output authorization result is missing")

    correction_path = correction_directory / _OUTPUT_CORRECTION_AUTH_NAME
    result_path = correction_directory / _OUTPUT_CORRECTION_RESULT_NAME
    if not correction_path.is_file() or not result_path.is_file():
        raise FinalReadinessValidationError("output authorization correction evidence is incomplete")
    correction = OutputPreparationAuthorizationCorrection.model_validate(
        json.loads(correction_path.read_text(encoding="utf-8"))
    )
    correction_result = OutputPreparationAuthorizationCorrectionResult.model_validate(
        json.loads(result_path.read_text(encoding="utf-8"))
    )
    if correction.correction_id != correction_directory.name or correction_result.correction_id != correction_directory.name:
        raise FinalReadinessValidationError("output authorization correction ID binding mismatch")
    assert_correction_hash(correction)
    assert_correction_result_hash(correction_result)
    expected = correction_authorization_result(
        request,
        correction,
        original,
        specification_id=specification_id,
        specification_hash=specification_hash,
    )
    if correction_result != expected:
        raise FinalReadinessValidationError("output authorization correction result does not match independent validation")
    return _standard_authorization_result(correction_result), correction_directory


def load_output_recovery_request(path: Path) -> OutputRecoveryRequest:
    value = OutputRecoveryRequest.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_recovery_request_hash(value)
    return value


def load_scheduler_validation(path: Path) -> SchedulerValidationEvidence:
    value = SchedulerValidationEvidence.model_validate(json.loads(path.read_text(encoding="utf-8")))
    assert_canonical_hash(value)
    return value
