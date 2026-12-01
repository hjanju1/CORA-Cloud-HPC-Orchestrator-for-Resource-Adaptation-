"""Read-only MN5 Slurm-array compilation for indexed independent work.

This provider boundary compiles a target-native array specification and
renderer output.  It does not submit, stage, create output directories, or
contact MN5.
"""

from __future__ import annotations

from enum import Enum
import hashlib
import shlex
from pathlib import PurePosixPath
from typing import Mapping

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cora.core.enums import CandidateFamily, SchedulerParallelismKind
from cora.core.models import HPCArchitectureCandidate, TargetCapabilityPassport
from cora.orchestration.indexed import (
    IndexedTaskPlan,
    IndexedWorkloadContract,
    indexed_contract_hash,
    indexed_task_plan_hash,
)

from .models import MN5ProviderConfig, ValidationStatus


class IndexedArrayPlanError(ValueError):
    """Raised when indexed target realization is not safe to compile."""


class IndexedArrayTaskBinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    task_index: int = Field(ge=0)
    logical_task_id: str = Field(min_length=1)
    input_reference: str = Field(min_length=1)
    output_reference: str = Field(min_length=1)
    retry_identity: str = Field(min_length=1)


class IndexedArrayPlan(BaseModel):
    """Validated Slurm-array plan with exact logical task bindings."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora-mn5-indexed-array-plan-v1"
    plan_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    candidate_family: str = Field(min_length=1)
    contract_hash: str = Field(min_length=64, max_length=64)
    task_plan_hash: str = Field(min_length=64, max_length=64)
    artifact_plan_id: str = Field(min_length=1)
    array_indexes: tuple[int, ...]
    array_spec: str = Field(min_length=0)
    task_bindings: tuple[IndexedArrayTaskBinding, ...]
    nodes: int = Field(default=1, ge=1)
    tasks: int = Field(default=1, ge=1)
    tasks_per_node: int = Field(default=1, ge=1)
    cpus_per_task: int = Field(ge=1)
    memory: str | None = None
    memory_policy: str = "CPU_DERIVED"
    container_reference: str = Field(min_length=1)
    container_sha256: str | None = None
    container_runtime_module: str | None = None
    container_runtime_binary: str = "singularity"
    input_container_path: str = Field(min_length=1)
    output_container_path: str = Field(min_length=1)
    output_root: str = Field(min_length=1)
    account: str = Field(min_length=1)
    partition: str = Field(min_length=1)
    qos: str | None = None
    walltime: str | None = None
    application_command_template: tuple[str, ...]
    source_completed_indexes: tuple[int, ...] = ()
    validation_status: ValidationStatus = ValidationStatus.PASS
    unresolved_requirements: tuple[str, ...] = ()

    @field_validator("container_sha256")
    @classmethod
    def _validate_hash(cls, value: str | None) -> str | None:
        if value is not None and (len(value) != 64 or any(char not in "0123456789abcdef" for char in value)):
            raise ValueError("container_sha256 must be lowercase SHA-256")
        return value

    @model_validator(mode="after")
    def _validate_bindings(self) -> "IndexedArrayPlan":
        if self.tasks != 1 or self.tasks_per_node != 1 or self.nodes != 1:
            raise ValueError("indexed array plan currently requires one task per array element")
        if tuple(sorted(set(self.array_indexes))) != self.array_indexes:
            raise ValueError("array indexes must be sorted and unique")
        if tuple(binding.task_index for binding in self.task_bindings) != self.array_indexes:
            raise ValueError("array bindings must be ordered exactly by array_indexes")
        if any(index in self.source_completed_indexes for index in self.array_indexes):
            raise ValueError("validated source-completed tasks cannot be in target array")
        return self


class IndexedArrayRenderResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: ValidationStatus
    script: str | None = None
    script_sha256: str | None = None
    validation_findings: tuple[str, ...] = ()


class IndexedArraySubmissionResult(BaseModel):
    """One governed submission attempt; it is not a retry or a scheduler job."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str
    request_id: str
    script_sha256: str
    job_id: str | None = None
    submission_attempted: bool = False
    findings: tuple[str, ...] = ()


def submit_authorized_indexed_array(
    plan: IndexedArrayPlan,
    rendered: IndexedArrayRenderResult,
    request: IndexedArraySubmissionRequest,
    authorization: IndexedArraySubmissionAuthorization | None,
    *,
    expected_blueprint_hash: str,
    actions: object,
    prior_submission_exists: bool = False,
) -> IndexedArraySubmissionResult:
    """Use the existing provider action exactly once after all gates pass.

    ``actions`` is expected to be the existing ``MN5ExecutionActions``
    instance. The function is dependency-injected so offline tests can prove
    denied or duplicate requests never call transport.
    """

    from cora.governance.indexed_execution import validate_indexed_submission_authorization

    script_hash = rendered.script_sha256 or ""
    findings: list[str] = []
    if rendered.status is not ValidationStatus.PASS or rendered.script is None:
        findings.append("INDEXED_ARRAY_SCRIPT_NOT_VALIDATED")
    if plan.array_indexes == ():
        findings.append("NO_REMAINING_TASKS")
    if script_hash != request.script_sha256:
        findings.append("SCRIPT_HASH_MISMATCH")
    if prior_submission_exists:
        findings.append("DUPLICATE_SUBMISSION_PREVENTED")
    authorization_result = validate_indexed_submission_authorization(
        request,
        authorization,
        expected_blueprint_hash=expected_blueprint_hash,
        expected_script_sha256=script_hash,
    )
    if authorization_result.status != "AUTHORIZED":
        findings.extend(authorization_result.reasons)
    if findings:
        return IndexedArraySubmissionResult(
            status="BLOCKED",
            request_id=request.request_id,
            script_sha256=script_hash,
            findings=tuple(sorted(set(findings))),
        )
    action = actions.submit_script(rendered.script)
    if getattr(action, "status", None) is not ValidationStatus.PASS:
        return IndexedArraySubmissionResult(
            status="BLOCKED",
            request_id=request.request_id,
            script_sha256=script_hash,
            submission_attempted=True,
            findings=("SLURM_SUBMISSION_FAILED",),
        )
    from .execution import parse_job_id

    try:
        job_id = parse_job_id(action.stdout)
    except ValueError:
        return IndexedArraySubmissionResult(
            status="UNCERTAIN",
            request_id=request.request_id,
            script_sha256=script_hash,
            submission_attempted=True,
            findings=("SUBMISSION_RESPONSE_UNPARSEABLE_RECONCILIATION_REQUIRED",),
        )
    return IndexedArraySubmissionResult(
        status="SUBMITTED",
        request_id=request.request_id,
        script_sha256=script_hash,
        job_id=job_id,
        submission_attempted=True,
    )


def compile_indexed_array_plan(
    contract: IndexedWorkloadContract,
    task_plan: IndexedTaskPlan,
    candidate: HPCArchitectureCandidate,
    target: TargetCapabilityPassport,
    config: MN5ProviderConfig,
    *,
    artifact_plan_id: str,
    walltime: str | None = None,
) -> IndexedArrayPlan:
    """Compile a P0-A array plan from validated run-local evidence."""

    findings: list[str] = []
    expected_contract_hash = indexed_contract_hash(contract)
    if task_plan.contract_hash != expected_contract_hash:
        findings.append("TASK_PLAN_CONTRACT_HASH_MISMATCH")
    if task_plan.run_id != contract.run_id or task_plan.workload_id != contract.workload_id:
        findings.append("TASK_PLAN_RUN_BINDING_MISMATCH")
    if task_plan.status != "PLANNED":
        findings.append("TASK_PLAN_NOT_VALIDATED")
    if candidate.candidate_family is not CandidateFamily.INDEPENDENT_SCHEDULER_UNITS:
        findings.append("CANDIDATE_NOT_INDEPENDENT_SCHEDULER_UNITS")
    if candidate.scheduler_parallelism is not SchedulerParallelismKind.MULTIPLE_INDEPENDENT_UNITS:
        findings.append("CANDIDATE_NOT_ARRAY_PARALLELISM")
    if "INDEPENDENT_UNITS" not in target.supported_parallelism:
        findings.append("TARGET_INDEPENDENT_UNITS_UNSUPPORTED")
    if "SLURM" not in target.scheduler:
        findings.append("TARGET_SLURM_UNSUPPORTED")
    if not config.account or not config.partition:
        findings.append("SCHEDULER_ACCOUNT_OR_PARTITION_UNRESOLVED")
    if not config.target_staging_root and not config.output_reference:
        findings.append("TARGET_OUTPUT_ROOT_UNRESOLVED")
    if not config.cpus_per_task and not candidate.cpus_per_task and not contract.cpu_request:
        findings.append("CPU_REQUEST_UNRESOLVED")
    if findings:
        raise IndexedArrayPlanError(";".join(sorted(set(findings))))

    cpus = candidate.cpus_per_task or _parse_cpu(contract.cpu_request)
    output_root = config.output_reference or config.target_staging_root
    assert output_root is not None
    _safe_absolute_path(output_root)
    if output_root.rstrip("/") != contract.output_root.rstrip("/"):
        raise IndexedArrayPlanError("OUTPUT_ROOT_BINDING_MISMATCH")
    bindings = tuple(
        IndexedArrayTaskBinding(
            task_index=index,
            logical_task_id=next(task.logical_task_id for task in contract.tasks if task.task_index == index),
            input_reference=task_plan.task_to_input[str(index)],
            output_reference=task_plan.task_to_output[str(index)],
                retry_identity=task_plan.task_to_retry_identity[str(index)],
        )
        for index in task_plan.remaining_indexes
        for _ in (0,)
    )
    return IndexedArrayPlan(
        plan_id=f"indexed-array-{contract.run_id}-{indexed_task_plan_hash(task_plan)[:12]}",
        run_id=contract.run_id,
        workload_id=contract.workload_id,
        candidate_id=candidate.candidate_id,
        candidate_family=candidate.candidate_family.value if candidate.candidate_family else "UNKNOWN",
        contract_hash=expected_contract_hash,
        task_plan_hash=indexed_task_plan_hash(task_plan),
        artifact_plan_id=artifact_plan_id,
        array_indexes=task_plan.remaining_indexes,
        array_spec=_array_spec(task_plan.remaining_indexes),
        task_bindings=bindings,
        cpus_per_task=cpus,
        memory=contract.memory_request,
        memory_policy=target.memory.metadata.get("allocation_policy", "UNKNOWN"),
        container_reference=contract.container_reference,
        container_sha256=contract.container_sha256,
        container_runtime_module=config.singularity_module,
        container_runtime_binary=config.singularity_binary or "singularity",
        input_container_path=contract.input_container_path,
        output_container_path=contract.output_container_path,
        output_root=output_root,
        account=config.account or "",
        partition=config.partition or "",
        qos=config.qos,
        walltime=walltime or config.walltime,
        application_command_template=contract.application_command_template,
        source_completed_indexes=task_plan.validated_completed_indexes,
    )


def render_indexed_array_script(plan: IndexedArrayPlan) -> IndexedArrayRenderResult:
    """Render a deterministic, fail-fast array script; never submit it."""

    if plan.validation_status is not ValidationStatus.PASS:
        return IndexedArrayRenderResult(
            status=ValidationStatus.BLOCKED,
            validation_findings=plan.unresolved_requirements or ("INDEXED_ARRAY_PLAN_NOT_VALIDATED",),
        )
    if not plan.array_indexes:
        return IndexedArrayRenderResult(status=ValidationStatus.BLOCKED, validation_findings=("NO_REMAINING_TASKS",))
    findings = validate_indexed_array_plan(plan)
    if findings:
        return IndexedArrayRenderResult(status=ValidationStatus.BLOCKED, validation_findings=findings)

    lines = [
        "#!/usr/bin/env bash",
        "# CORA indexed independent-task array; no credentials are embedded.",
        f"# CORA_RUN_ID={plan.run_id}",
        f"# CORA_CONTRACT_SHA256={plan.contract_hash}",
        f"# CORA_TASK_PLAN_SHA256={plan.task_plan_hash}",
        f"#SBATCH --job-name=cora-indexed-workload",
        f"#SBATCH --account={_quote_directive(plan.account)}",
        f"#SBATCH --partition={_quote_directive(plan.partition)}",
        f"#SBATCH --array={plan.array_spec}",
        "#SBATCH --nodes=1",
        "#SBATCH --ntasks=1",
        "#SBATCH --ntasks-per-node=1",
        f"#SBATCH --cpus-per-task={plan.cpus_per_task}",
        f"#SBATCH --output={_quote_directive(plan.output_root.rstrip('/') + '/logs/slurm-%A_%a.out')}",
        f"#SBATCH --error={_quote_directive(plan.output_root.rstrip('/') + '/logs/slurm-%A_%a.err')}",
    ]
    if plan.qos:
        lines.append(f"#SBATCH --qos={_quote_directive(plan.qos)}")
    if plan.walltime:
        lines.append(f"#SBATCH --time={_quote_directive(plan.walltime)}")
    if plan.memory_policy != "CPU_DERIVED" and plan.memory:
        lines.append(f"#SBATCH --mem={_quote_directive(plan.memory)}")
    lines.extend([
        "set -euo pipefail",
        'TASK_INDEX="${SLURM_ARRAY_TASK_ID:?SLURM_ARRAY_TASK_ID is required}"',
        "INPUT_REFERENCE=''",
        "OUTPUT_REFERENCE=''",
        "RETRY_IDENTITY=''",
        'case "$TASK_INDEX" in',
    ])
    by_index = {binding.task_index: binding for binding in plan.task_bindings}
    for index in plan.array_indexes:
        binding = by_index[index]
        lines.extend([
            f"  {index})",
            f"    INPUT_REFERENCE={shlex.quote(binding.input_reference)}",
            f"    OUTPUT_REFERENCE={shlex.quote(binding.output_reference)}",
            f"    RETRY_IDENTITY={shlex.quote(binding.retry_identity)}",
            "    ;;",
        ])
    lines.extend([
        "  *) echo 'unknown SLURM_ARRAY_TASK_ID' >&2; exit 64 ;;",
        "esac",
        'test -f "$INPUT_REFERENCE" || { echo "input reference is not a regular file" >&2; exit 65; }',
        'test -d "$OUTPUT_REFERENCE" || { echo "task output directory is not prepared" >&2; exit 66; }',
    ])
    if plan.container_runtime_module:
        lines.append(f"module load {shlex.quote(plan.container_runtime_module)}")
    command = " ".join(_render_command_token(token, plan) for token in plan.application_command_template)
    runtime = shlex.quote(plan.container_runtime_binary)
    lines.append(
        "exec " + " ".join([
            runtime,
            "exec",
            "--containall",
            "--bind", '"$INPUT_REFERENCE:' + plan.input_container_path + ':ro"',
            "--bind", '"$OUTPUT_REFERENCE:' + plan.output_container_path + ':rw"',
            "--env", '"CORA_TASK_INDEX=' + "$" + '{TASK_INDEX},CORA_RETRY_IDENTITY=' + "$" + '{RETRY_IDENTITY}"',
            shlex.quote(plan.container_reference),
            command,
        ])
    )
    script = "\n".join(lines) + "\n"
    return IndexedArrayRenderResult(
        status=ValidationStatus.PASS,
        script=script,
        script_sha256=hashlib.sha256(script.encode("utf-8")).hexdigest(),
    )


def validate_indexed_array_plan(plan: IndexedArrayPlan) -> tuple[str, ...]:
    findings: list[str] = []
    if plan.array_spec != _array_spec(plan.array_indexes):
        findings.append("ARRAY_SPEC_MISMATCH")
    if len(plan.task_bindings) != len(plan.array_indexes):
        findings.append("ARRAY_BINDING_COUNT_MISMATCH")
    if plan.container_runtime_binary == "":
        findings.append("CONTAINER_RUNTIME_UNRESOLVED")
    for binding in plan.task_bindings:
        try:
            _safe_absolute_path(binding.input_reference)
            _safe_absolute_path(binding.output_reference)
        except ValueError:
            findings.append(f"UNSAFE_TASK_PATH:{binding.task_index}")
    return tuple(sorted(set(findings)))


def _render_command_token(token: str, plan: IndexedArrayPlan) -> str:
    if token == "{input_path}":
        return shlex.quote(plan.input_container_path)
    if token == "{output_path}":
        return shlex.quote(plan.output_container_path)
    if token == "{task_index}":
        return '"$TASK_INDEX"'
    if token == "{logical_task_id}":
        # The logical ID is not required for scheduling; the task index remains
        # the authoritative identity in the rendered target command.
        return '"$TASK_INDEX"'
    if token == "{retry_identity}":
        return '"$RETRY_IDENTITY"'
    return shlex.quote(token)


def _array_spec(indexes: tuple[int, ...]) -> str:
    if not indexes:
        return ""
    values = sorted(set(indexes))
    return ",".join(str(index) for index in values)


def _parse_cpu(value: str) -> int:
    try:
        result = int(value.rstrip("m"))
    except ValueError as exc:
        raise IndexedArrayPlanError("CPU request is not an integer CPU count") from exc
    if result < 1:
        raise IndexedArrayPlanError("CPU request must be positive")
    return result


def _safe_absolute_path(value: str) -> None:
    if not value.startswith("/") or "\x00" in value or ".." in PurePosixPath(value).parts:
        raise ValueError("unsafe absolute path")
    if any(char in value for char in (";", "|", "&", "`", "\\", "\n", "\r", " ")):
        raise ValueError("unsafe path characters")


def _quote_directive(value: str) -> str:
    _safe_absolute_path(value) if value.startswith("/") else None
    if any(char in value for char in ("\n", "\r", " ", ";", "|", "&", "`")):
        raise IndexedArrayPlanError("unsafe scheduler directive")
    return value
