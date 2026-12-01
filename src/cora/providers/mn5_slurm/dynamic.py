"""Read-only compilation and rendering for deterministic dynamic workers.

This is a target provider adapter, not a submission path.  It supports an
explicit worker-index/worker-count contract and therefore does not claim
queue claiming or work stealing semantics.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import re
import shlex

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.artifacts.resolution import ArtifactResolutionPlan, ArtifactResolutionStatus
from cora.core.canonical import sha256_digest
from cora.core.enums import CandidateFamily, ExecutionMode
from cora.core.errors import CORAValidationError
from cora.core.models import HPCArchitectureCandidate, TargetCapabilityPassport
from cora.orchestration.dynamic import (
    DynamicAssignmentManifest,
    DynamicInputManifest,
    dynamic_assignment_manifest_hash,
    validate_dynamic_assignment_manifest,
)

from .models import MN5ProviderConfig, ValidationStatus


class DynamicWorkerLaunchContract(BaseModel):
    """Application adapter contract for one deterministic dynamic worker."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    executable: tuple[str, ...] = Field(min_length=1)
    input_container_reference: str = Field(min_length=1)
    model_identity: str | None = None
    model_revision: str | None = None
    batch_size: int | None = Field(default=None, ge=1)
    max_new_tokens: int | None = Field(default=None, ge=1)
    seed: int | None = None
    threads: int | None = Field(default=None, ge=1)
    worker_index_flag: str = "--worker-index"
    worker_count_flag: str = "--worker-count"
    input_flag: str = "--input"
    output_flag: str = "--output"
    summary_flag: str = "--summary-path"
    cache_dir_flag: str = "--cache-dir"
    model_cache_container_reference: str | None = None
    assignment_mode: str = "EXPLICIT_WORKER_FLAGS"
    model_flag: str = "--model"
    revision_flag: str = "--model-revision"
    batch_flag: str = "--batch-size"
    max_tokens_flag: str = "--max-new-tokens"
    seed_flag: str = "--seed"
    threads_flag: str = "--threads"


class DynamicWorkerExecutionPlan(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    candidate_family: CandidateFamily
    input_manifest_id: str = Field(min_length=1)
    input_manifest_sha256: str = Field(min_length=64, max_length=64)
    assignment_manifest_id: str = Field(min_length=1)
    assignment_manifest_sha256: str = Field(min_length=64, max_length=64)
    worker_count: int = Field(ge=1)
    nodes: int | None = Field(default=None, ge=1)
    tasks: int | None = Field(default=None, ge=1)
    tasks_per_node: int | None = Field(default=None, ge=1)
    cpus_per_task: int | None = Field(default=None, ge=1)
    memory_policy: str | None = None
    memory_per_requested_cpu_gb: float | None = Field(default=None, ge=0)
    memory_per_cpu_directive: str | None = None
    memory_allocation_mode: str | None = None
    memory_policy_evidence: tuple[str, ...] = ()
    derived_memory_per_worker_gb: float | None = Field(default=None, ge=0)
    derived_memory_per_node_gb: float | None = Field(default=None, ge=0)
    derived_memory_aggregate_gb: float | None = Field(default=None, ge=0)
    account: str | None = None
    partition: str | None = None
    qos: str | None = None
    walltime: str | None = None
    container_runtime: str | None = None
    container_runtime_version: str | None = None
    container_runtime_binary: str | None = None
    container_runtime_module: str | None = None
    container_reference: str | None = None
    input_host_reference: str | None = None
    input_container_reference: str | None = None
    model_cache_host_reference: str | None = None
    model_cache_container_reference: str | None = None
    output_reference: str | None = None
    log_reference: str | None = None
    execution_attempt_id: str | None = None
    application_contract: DynamicWorkerLaunchContract
    artifact_plan_id: str = Field(min_length=1)
    input_items: int = Field(ge=1)
    execution_mode: ExecutionMode = ExecutionMode.EXECUTION
    status: ValidationStatus
    blockers: tuple[str, ...] = ()
    assumptions: tuple[str, ...] = ()
    created_at: datetime
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _sha256 = field_validator(
        "input_manifest_sha256",
        "assignment_manifest_sha256",
        "canonical_hash",
    )
    @classmethod
    def _digest(cls, value: str | None) -> str | None:
        if value is None:
            return value
        if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
            raise ValueError("dynamic execution-plan digests must be lowercase SHA-256 values")
        return value

    _utc = field_validator("created_at")
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("dynamic execution-plan timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


class DynamicWorkerRenderResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: ValidationStatus
    script: str | None = None
    script_sha256: str | None = None
    findings: tuple[str, ...] = ()


def dynamic_worker_plan_hash(plan: DynamicWorkerExecutionPlan) -> str:
    payload = plan.model_dump(mode="python", exclude={"canonical_hash"})
    # These fields were added after the first independent-worker plan
    # revisions.  Keep hash validation compatible with those immutable
    # records when the fields were not present, while binding them whenever a
    # new plan supplies the values.
    if payload.get("log_reference") is None:
        payload.pop("log_reference", None)
    if payload.get("execution_attempt_id") is None:
        payload.pop("execution_attempt_id", None)
    if payload.get("memory_per_cpu_directive") is None:
        payload.pop("memory_per_cpu_directive", None)
    if payload.get("memory_allocation_mode") is None:
        payload.pop("memory_allocation_mode", None)
    if not payload.get("memory_policy_evidence"):
        payload.pop("memory_policy_evidence", None)
    return sha256_digest(payload)


def compile_dynamic_worker_plan(
    *,
    run_id: str,
    candidate: HPCArchitectureCandidate,
    input_manifest: DynamicInputManifest,
    assignment_manifest: DynamicAssignmentManifest,
    artifact_plan: ArtifactResolutionPlan,
    target: TargetCapabilityPassport,
    config: MN5ProviderConfig,
    launch: DynamicWorkerLaunchContract,
    input_host_reference: str,
    output_reference: str,
    container_reference: str,
    model_cache_host_reference: str | None = None,
    log_reference: str | None = None,
    execution_attempt_id: str | None = None,
    memory_allocation_mode: str | None = None,
    memory_policy_evidence: tuple[str, ...] = (),
    created_at: datetime | None = None,
) -> DynamicWorkerExecutionPlan:
    """Compile a concrete plan from validated dynamic evidence.

    The result is a plan only.  It never contacts MN5 and never invokes
    ``sbatch``.
    """

    validate_dynamic_assignment_manifest(input_manifest, assignment_manifest)
    blockers: list[str] = []
    if candidate.candidate_family not in {
        CandidateFamily.GROUPED_INDEPENDENT_UNITS,
        CandidateFamily.SINGLE_ALLOCATION_INTERNAL_WORKERS,
        CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
    }:
        blockers.append("DYNAMIC_CANDIDATE_FAMILY_UNSUPPORTED")
    if artifact_plan.status is not ArtifactResolutionStatus.RESOLVED:
        blockers.append("ARTIFACT_RESOLUTION_NOT_RESOLVED")
    if target.verification_status not in {"VERIFIED", "LIVE_READ_ONLY_VERIFIED", "LIVE_DRY_VALIDATED"}:
        blockers.append("TARGET_CAPABILITIES_NOT_VERIFIED")
    unsafe_path = lambda value: (
        not value.startswith("/")
        or any(part == ".." for part in value.split("/"))
        or any(char in value for char in ("\x00", "\n", "\r"))
    )
    if unsafe_path(input_host_reference) or unsafe_path(output_reference):
        blockers.append("UNSAFE_TARGET_PATH")
    if log_reference is not None and unsafe_path(log_reference):
        blockers.append("UNSAFE_LOG_PATH")
    if execution_attempt_id is not None and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", execution_attempt_id) is None:
        blockers.append("EXECUTION_ATTEMPT_ID_UNSAFE")
    if not container_reference or "<" in container_reference or ">" in container_reference:
        blockers.append("CONTAINER_REFERENCE_UNRESOLVED")
    if (model_cache_host_reference is None) != (launch.model_cache_container_reference is None):
        blockers.append("MODEL_CACHE_BINDING_INCOMPLETE")
    elif model_cache_host_reference is not None and (
        not model_cache_host_reference.startswith("/")
        or not launch.model_cache_container_reference.startswith("/")
        or ".." in model_cache_host_reference.split("/")
        or ".." in launch.model_cache_container_reference.split("/")
    ):
        blockers.append("MODEL_CACHE_REFERENCE_UNSAFE")
    if input_manifest.model_identity is not None and launch.model_identity != input_manifest.model_identity:
        blockers.append("MODEL_IDENTITY_MISMATCH")
    if input_manifest.model_revision is not None and launch.model_revision != input_manifest.model_revision:
        blockers.append("MODEL_REVISION_MISMATCH")
    if candidate.candidate_family is CandidateFamily.INDEPENDENT_SCHEDULER_UNITS and candidate.scheduler_units not in {None, len(input_manifest.items)}:
        blockers.append("CANDIDATE_CARDINALITY_MISMATCH")
    if len(assignment_manifest.workers) != len(input_manifest.items) and candidate.candidate_family is CandidateFamily.INDEPENDENT_SCHEDULER_UNITS:
        # One scheduler unit per item is not the same as a deterministic worker
        # pool.  The explicit assignment manifest remains authoritative.
        blockers.append("SCHEDULER_UNIT_COUNT_NOT_MATERIALIZED")
    worker_count = assignment_manifest.worker_count
    tasks_per_node = config.tasks_per_node or worker_count
    cpus_per_task = config.cpus_per_task
    if cpus_per_task is None:
        blockers.append("CPUS_PER_TASK_UNRESOLVED")
    account = config.account or target.provider_metadata.get("account")
    partition = config.partition or target.provider_metadata.get("default_partition")
    qos = config.qos or target.provider_metadata.get("default_qos")
    if not account:
        blockers.append("ACCOUNT_UNRESOLVED")
    if not partition:
        blockers.append("PARTITION_UNRESOLVED")
    if not config.walltime:
        blockers.append("WALLTIME_UNRESOLVED")
    nodes = (worker_count + tasks_per_node - 1) // tasks_per_node
    per_cpu = config.memory_per_requested_cpu_gb
    per_worker = per_cpu * cpus_per_task if per_cpu is not None and cpus_per_task is not None else None
    per_node = per_worker * min(tasks_per_node, worker_count) if per_worker is not None else None
    aggregate = per_worker * worker_count if per_worker is not None else None
    if config.memory_policy.value == "CPU_DERIVED" and per_cpu is None:
        blockers.append("CPU_DERIVED_MEMORY_POLICY_INCOMPLETE")
    allocation_mode = memory_allocation_mode or "EXPLICIT_PER_CPU"
    if allocation_mode not in {"EXPLICIT_PER_CPU", "MN5_GPP_IMPLICIT_CPU_DERIVED"}:
        blockers.append("MEMORY_ALLOCATION_MODE_UNSUPPORTED")
    if allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED" and not memory_policy_evidence:
        blockers.append("MEMORY_POLICY_EVIDENCE_REQUIRED")
    memory_per_cpu_directive = None
    if config.memory_policy.value == "CPU_DERIVED" and per_cpu is not None and allocation_mode == "EXPLICIT_PER_CPU":
        memory_per_cpu_directive = f"{per_cpu:g}G"
    now = created_at or datetime.now(timezone.utc)
    plan = DynamicWorkerExecutionPlan(
        plan_id="dynamic-worker-plan-" + sha256_digest({
            "run_id": run_id,
            "candidate": candidate.candidate_id,
            "input": input_manifest.manifest_id,
            "assignment": assignment_manifest.manifest_id,
            "container": container_reference,
            "model_cache": model_cache_host_reference,
            "output": output_reference,
            "logs": log_reference,
            "execution_attempt_id": execution_attempt_id,
        })[:24],
        run_id=run_id,
        source_snapshot_id=input_manifest.source_snapshot_id,
        candidate_id=candidate.candidate_id,
        candidate_family=candidate.candidate_family,
        input_manifest_id=input_manifest.manifest_id,
        input_manifest_sha256=input_manifest.input_sha256,
        assignment_manifest_id=assignment_manifest.manifest_id,
        assignment_manifest_sha256=assignment_manifest.canonical_hash or dynamic_assignment_manifest_hash(assignment_manifest),
        worker_count=worker_count,
        nodes=nodes,
        tasks=worker_count,
        tasks_per_node=tasks_per_node,
        cpus_per_task=cpus_per_task,
        memory_policy=config.memory_policy.value,
        memory_per_requested_cpu_gb=per_cpu,
        memory_per_cpu_directive=memory_per_cpu_directive,
        memory_allocation_mode=allocation_mode,
        memory_policy_evidence=memory_policy_evidence,
        derived_memory_per_worker_gb=per_worker,
        derived_memory_per_node_gb=per_node,
        derived_memory_aggregate_gb=aggregate,
        account=account,
        partition=partition,
        qos=qos,
        walltime=config.walltime,
        container_runtime=(target.container_runtime[0] if target.container_runtime else None),
        container_runtime_version=target.provider_metadata.get("container_runtime_version"),
        container_runtime_binary=config.singularity_binary,
        container_runtime_module=config.singularity_module,
        container_reference=container_reference,
        input_host_reference=input_host_reference,
        input_container_reference=launch.input_container_reference,
        model_cache_host_reference=model_cache_host_reference,
        model_cache_container_reference=launch.model_cache_container_reference,
        output_reference=output_reference,
        log_reference=log_reference,
        execution_attempt_id=execution_attempt_id,
        application_contract=launch,
        artifact_plan_id=artifact_plan.plan_id,
        input_items=len(input_manifest.items),
        status=ValidationStatus.BLOCKED if blockers else ValidationStatus.PASS,
        blockers=tuple(sorted(set(blockers))),
        assumptions=(
            "deterministic ordinal assignment; no runtime queue claiming or work stealing",
            "source input is processed fresh; no completed-task recovery semantics are applied",
            (
                "MN5 GPP automatically allocates memory per requested CPU; CORA records derived memory but renders no explicit memory directive"
                if allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED"
                else "Slurm --mem-per-cpu materializes the verified CPU-derived target memory policy"
            ),
        ),
        created_at=now,
    )
    return plan.model_copy(update={"canonical_hash": dynamic_worker_plan_hash(plan)})


def render_dynamic_worker_script(plan: DynamicWorkerExecutionPlan) -> DynamicWorkerRenderResult:
    if plan.status is not ValidationStatus.PASS:
        return DynamicWorkerRenderResult(status=ValidationStatus.BLOCKED, findings=plan.blockers or ("PLAN_NOT_VALIDATED",))
    required = (
        plan.account, plan.partition, plan.walltime, plan.container_runtime,
        plan.container_runtime_binary, plan.container_runtime_module,
        plan.container_reference, plan.input_host_reference,
        plan.input_container_reference, plan.output_reference,
        plan.nodes, plan.tasks, plan.tasks_per_node, plan.cpus_per_task,
    )
    if any(value is None for value in required):
        return DynamicWorkerRenderResult(status=ValidationStatus.BLOCKED, findings=("RENDER_INPUT_INCOMPLETE",))
    if plan.container_runtime != "SINGULARITY_CE":
        return DynamicWorkerRenderResult(status=ValidationStatus.BLOCKED, findings=("UNSUPPORTED_CONTAINER_RUNTIME",))
    if plan.memory_policy == "CPU_DERIVED" and plan.memory_allocation_mode == "MN5_GPP_IMPLICIT_CPU_DERIVED":
        if plan.memory_per_cpu_directive is not None or not plan.memory_policy_evidence:
            return DynamicWorkerRenderResult(status=ValidationStatus.BLOCKED, findings=("MEMORY_POLICY_BINDING_INVALID",))
    elif plan.memory_policy == "CPU_DERIVED" and not plan.memory_per_cpu_directive:
        return DynamicWorkerRenderResult(status=ValidationStatus.BLOCKED, findings=("MEMORY_DIRECTIVE_UNRESOLVED",))
    launch = plan.application_contract
    static = [shlex.quote(value) for value in launch.executable]
    static.extend([shlex.quote(launch.input_flag), '"$WORKER_INPUT_CONTAINER"'])
    static.extend([shlex.quote(launch.output_flag), '"$WORKER_CONTAINER_DIR/results.jsonl"'])
    static.extend([shlex.quote(launch.summary_flag), '"$WORKER_CONTAINER_DIR/run_summary.json"'])
    if plan.model_cache_host_reference and plan.model_cache_container_reference:
        static.extend([
            shlex.quote(launch.cache_dir_flag),
            shlex.quote(launch.model_cache_container_reference),
        ])
    optional = (
        (launch.model_flag, launch.model_identity),
        (launch.revision_flag, launch.model_revision),
        (launch.batch_flag, launch.batch_size),
        (launch.max_tokens_flag, launch.max_new_tokens),
        (launch.seed_flag, launch.seed),
        (launch.threads_flag, launch.threads),
    )
    for flag, value in optional:
        if value is not None:
            static.extend([shlex.quote(flag), shlex.quote(str(value))])
    if launch.assignment_mode == "EXPLICIT_WORKER_FLAGS":
        static.extend([
            shlex.quote(launch.worker_index_flag), '"$WORKER_INDEX"',
            shlex.quote(launch.worker_count_flag), '"$WORKER_COUNT"',
        ])
    elif launch.assignment_mode not in {"JSONL_ORDINAL_ADAPTER", "JSONL_CONTIGUOUS_GROUPS"}:
        return DynamicWorkerRenderResult(
            status=ValidationStatus.BLOCKED,
            findings=("UNSUPPORTED_ASSIGNMENT_MODE",),
        )
    command = " ".join(static)
    runtime = shlex.quote(plan.container_runtime_binary)
    image = shlex.quote(plan.container_reference)
    offline_env = shlex.quote(
        "HF_HUB_OFFLINE=1,TRANSFORMERS_OFFLINE=1,HF_DATASETS_OFFLINE=1,"
        "HF_HOME=/workspace/model-cache,TRANSFORMERS_CACHE=/workspace/model-cache,"
        "HF_HUB_DISABLE_TELEMETRY=1"
    )
    log_reference = plan.log_reference or plan.output_reference
    lines = [
        "#!/usr/bin/env bash",
        "# CORA dynamic-independent worker plan; deterministic assignment, no work stealing.",
        f"# CORA_PLAN_SHA256={plan.canonical_hash}",
        f"# CORA_INPUT_SHA256={plan.input_manifest_sha256}",
        f"# CORA_ASSIGNMENT_SHA256={plan.assignment_manifest_sha256}",
        "#SBATCH --job-name=cora-dynamic-workers",
        f"#SBATCH --account={shlex.quote(plan.account)}",
        f"#SBATCH --partition={shlex.quote(plan.partition)}",
        *( [f"#SBATCH --qos={shlex.quote(plan.qos)}"] if plan.qos else [] ),
        f"#SBATCH --time={shlex.quote(plan.walltime)}",
        f"#SBATCH --nodes={plan.nodes}",
        f"#SBATCH --ntasks={plan.tasks}",
        f"#SBATCH --ntasks-per-node={plan.tasks_per_node}",
        f"#SBATCH --cpus-per-task={plan.cpus_per_task}",
        *( [f"#SBATCH --mem-per-cpu={shlex.quote(plan.memory_per_cpu_directive)}"] if plan.memory_per_cpu_directive else [] ),
        f"#SBATCH --output={shlex.quote(log_reference)}/slurm-%j.out",
        f"#SBATCH --error={shlex.quote(log_reference)}/slurm-%j.err",
        "set -euo pipefail",
        "umask 077",
        f"CORA_INPUT_HOST={shlex.quote(plan.input_host_reference)}",
        f"CORA_INPUT_CONTAINER={shlex.quote(plan.input_container_reference)}",
        *([f"CORA_MODEL_CACHE_HOST={shlex.quote(plan.model_cache_host_reference)}",
           f"CORA_MODEL_CACHE_CONTAINER={shlex.quote(plan.model_cache_container_reference)}"]
          if plan.model_cache_host_reference and plan.model_cache_container_reference else []),
        f"CORA_OUTPUT_HOST={shlex.quote(plan.output_reference)}",
        "test -f \"$CORA_INPUT_HOST\"",
        "test -d \"$CORA_OUTPUT_HOST\"",
        "test ! -L \"$CORA_OUTPUT_HOST\"",
        "test ! -e \"$CORA_OUTPUT_HOST/results.jsonl\"",
        f"module load {shlex.quote(plan.container_runtime_module)}",
        'export CORA_INPUT_HOST CORA_INPUT_CONTAINER CORA_OUTPUT_HOST',
        'srun --ntasks="$SLURM_NTASKS" --ntasks-per-node=' + str(plan.tasks_per_node) + " bash -c " + shlex.quote(
            "set -euo pipefail\n"
            'WORKER_INDEX="${SLURM_PROCID}"\n'
            'WORKER_COUNT="${SLURM_NTASKS}"\n'
            'WORKER_HOST_DIR="$CORA_OUTPUT_HOST/worker-${WORKER_INDEX}"\n'
            'WORKER_CONTAINER_DIR="/outputs/worker-${WORKER_INDEX}"\n'
            'if [[ -e "$WORKER_HOST_DIR" || -L "$WORKER_HOST_DIR" ]]; then\n'
            '  echo "CORA_OUTPUT_EXISTS=$WORKER_HOST_DIR" >&2\n'
            '  exit 73\n'
            'fi\n'
            'mkdir "$WORKER_HOST_DIR"\n'
            'if [ "' + launch.assignment_mode + '" = "JSONL_ORDINAL_ADAPTER" ] || [ "' + launch.assignment_mode + '" = "JSONL_CONTIGUOUS_GROUPS" ]; then\n'
            '  WORKER_INPUT_HOST="$WORKER_HOST_DIR/worker-input.jsonl"\n'
            '  WORKER_INPUT_CONTAINER="$WORKER_CONTAINER_DIR/worker-input.jsonl"\n'
            '  cat > "$WORKER_HOST_DIR/partition.py" <<\'PY\'\n'
            'import sys\n'
            'source, index, count, destination, mode = sys.argv[1:]\n'
            'index, count = int(index), int(count)\n'
            'with open(source, encoding="utf-8") as source_handle:\n'
            '    lines = source_handle.readlines()\n'
            'if mode == "contiguous":\n'
            '    group_size = (len(lines) + count - 1) // count\n'
            '    start = index * group_size\n'
            '    selected = lines[start:min(start + group_size, len(lines))]\n'
            'else:\n'
            '    selected = lines[index::count]\n'
            'with open(destination, "w", encoding="utf-8") as destination_handle:\n'
            '    destination_handle.writelines(selected)\n'
            'PY\n'
            '  MODE=modulo\n'
            '  [ "' + launch.assignment_mode + '" = "JSONL_CONTIGUOUS_GROUPS" ] && MODE=contiguous\n'
            '  python3 "$WORKER_HOST_DIR/partition.py" "$CORA_INPUT_HOST" "$WORKER_INDEX" "$WORKER_COUNT" "$WORKER_INPUT_HOST" "$MODE"\n'
            'else\n'
            '  WORKER_INPUT_CONTAINER="$CORA_INPUT_CONTAINER"\n'
            'fi\n'
            'if [[ -e "$WORKER_HOST_DIR/results.jsonl" || -L "$WORKER_HOST_DIR/results.jsonl" || -e "$WORKER_HOST_DIR/run_summary.json" || -L "$WORKER_HOST_DIR/run_summary.json" ]]; then\n'
            '  echo "CORA_WORKER_OUTPUT_EXISTS=$WORKER_HOST_DIR" >&2\n'
            '  exit 73\n'
            'fi\n'
            f"{runtime} exec --containall --env {offline_env} --bind \"$CORA_INPUT_HOST:$CORA_INPUT_CONTAINER:ro\" "
            + (f"--bind \"$CORA_MODEL_CACHE_HOST:$CORA_MODEL_CACHE_CONTAINER:ro\" "
               if plan.model_cache_host_reference and plan.model_cache_container_reference else "")
            + f"--bind \"$CORA_OUTPUT_HOST:/outputs:rw\" {image} {command}\n"
            + 'test -s "$WORKER_HOST_DIR/results.jsonl"\n'
            + 'test -s "$WORKER_HOST_DIR/run_summary.json"'
        ),
    ]
    if plan.model_cache_host_reference and plan.model_cache_container_reference:
        lines.insert(-1, "export CORA_MODEL_CACHE_HOST CORA_MODEL_CACHE_CONTAINER")
    if launch.assignment_mode == "JSONL_CONTIGUOUS_GROUPS":
        lines.extend([
            'for WORKER_INDEX in $(seq 0 $((SLURM_NTASKS - 1))); do',
            '  test -s "$CORA_OUTPUT_HOST/worker-${WORKER_INDEX}/results.jsonl"',
            'done',
            'CORA_AGGREGATE_HOST="$CORA_OUTPUT_HOST/results.jsonl"',
            'if [[ -e "$CORA_AGGREGATE_HOST" || -L "$CORA_AGGREGATE_HOST" ]]; then',
            '  echo "CORA_AGGREGATE_EXISTS=$CORA_AGGREGATE_HOST" >&2',
            '  exit 73',
            'fi',
            '( set -C; : > "$CORA_AGGREGATE_HOST" )',
            "for WORKER_INDEX in $(seq 0 $((SLURM_NTASKS - 1))); do",
            "  cat \"$CORA_OUTPUT_HOST/worker-${WORKER_INDEX}/results.jsonl\" >> \"$CORA_OUTPUT_HOST/results.jsonl\"",
            "done",
            'test -f "$CORA_AGGREGATE_HOST"',
        ])
    script = "\n".join(lines) + "\n"
    digest = hashlib.sha256(script.encode("utf-8")).hexdigest()
    return DynamicWorkerRenderResult(status=ValidationStatus.PASS, script=script, script_sha256=digest)
