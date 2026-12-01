"""Provider-plan and action-specific validation; no action execution."""

from __future__ import annotations

from enum import Enum
import re

from cora.core.enums import ExecutionMode
from cora.capabilities.models import MemoryAllocationPolicy
from cora.core.canonical import assert_blueprint_hash
from cora.core.models import ApprovalRecord, ExecutionBlueprint
from cora.governance.approval import validate_approval_binding

from .models import (
    ArtifactMaterializationPlan,
    ArtifactMaterializationStatus,
    ProviderExecutionPlan,
    ProviderValidationReport,
    ValidationStatus,
)


class ProviderAction(str, Enum):
    CREATE_TARGET_DIRECTORY = "CREATE_TARGET_DIRECTORY"
    STAGE_ARTIFACTS = "STAGE_ARTIFACTS"
    CONVERT_CONTAINER = "CONVERT_CONTAINER"
    SUBMIT_JOB = "SUBMIT_JOB"
    COLLECT_RESULTS = "COLLECT_RESULTS"
    CANCEL_JOB = "CANCEL_JOB"


class ActionAuthorizationStatus(str, Enum):
    AUTHORIZED = "AUTHORIZED"
    BLOCKED = "BLOCKED"


class ActionAuthorizationResult:
    def __init__(self, status: ActionAuthorizationStatus, reasons: tuple[str, ...] = ()) -> None:
        self.status = status
        self.reasons = reasons


def authorize_execution_action(
    action: ProviderAction,
    *,
    blueprint: ExecutionBlueprint,
    approval: ApprovalRecord,
    provider_validation: ProviderValidationReport,
    source_oci_hash_verified: bool,
    staging_root_verified: bool,
    target_paths_verified: bool = False,
    remote_oci_hash_verified: bool = False,
    sif_verified: bool = False,
    rendered_script_valid: bool = False,
    remote_script_hash_equal: bool = False,
    terminal_job: bool = False,
) -> ActionAuthorizationResult:
    """Fail-closed authorization for one concrete CORA-05B action."""

    reasons: set[str] = set()
    try:
        assert_blueprint_hash(blueprint)
        validate_approval_binding(blueprint, approval)
    except Exception:
        reasons.add("APPROVAL_OR_BLUEPRINT_HASH_INVALID")
    if approval.decision.value != "APPROVED":
        reasons.add("APPROVAL_NOT_APPROVED")
    if blueprint.execution_mode is not ExecutionMode.EXECUTION:
        reasons.add("EXECUTION_MODE_NOT_EXECUTION")
    if provider_validation.status is not ValidationStatus.PASS:
        reasons.add("PROVIDER_VALIDATION_NOT_PASS")
    if not staging_root_verified:
        reasons.add("TARGET_STAGING_ROOT_NOT_VERIFIED")
    if action in {ProviderAction.STAGE_ARTIFACTS, ProviderAction.CONVERT_CONTAINER, ProviderAction.SUBMIT_JOB} and not source_oci_hash_verified:
        reasons.add("SOURCE_OCI_HASH_NOT_VERIFIED")
    if action in {ProviderAction.CONVERT_CONTAINER, ProviderAction.SUBMIT_JOB} and not target_paths_verified:
        reasons.add("TARGET_PATHS_NOT_VERIFIED")
    if action in {ProviderAction.CONVERT_CONTAINER, ProviderAction.SUBMIT_JOB} and not remote_oci_hash_verified:
        reasons.add("REMOTE_OCI_HASH_NOT_VERIFIED")
    if action is ProviderAction.SUBMIT_JOB:
        if not sif_verified:
            reasons.add("SIF_HASH_NOT_VERIFIED")
        if not rendered_script_valid:
            reasons.add("RENDERED_SCRIPT_NOT_VALIDATED")
        if not remote_script_hash_equal:
            reasons.add("REMOTE_SCRIPT_HASH_MISMATCH")
    if action is ProviderAction.COLLECT_RESULTS and not terminal_job:
        reasons.add("JOB_NOT_TERMINAL")
    return ActionAuthorizationResult(
        ActionAuthorizationStatus.AUTHORIZED if not reasons else ActionAuthorizationStatus.BLOCKED,
        tuple(sorted(reasons)),
    )


def validate_provider_execution_plan(plan: ProviderExecutionPlan) -> tuple[str, ...]:
    findings: list[str] = []
    if plan.rank_count != plan.tasks:
        findings.append("RANK_COUNT_TASK_COUNT_MISMATCH")
    if plan.tasks_per_node and plan.nodes and plan.tasks_per_node * plan.nodes < plan.rank_count:
        findings.append("TASKS_DO_NOT_FIT_NODE_SHAPE")
    if plan.execution_mode is not ExecutionMode.EXECUTION:
        findings.append("EXECUTION_MODE_NOT_EXECUTION")
    if plan.walltime is not None and re.fullmatch(r"(?:\d+-)?\d{1,3}:\d{2}:\d{2}", plan.walltime) is None:
        findings.append("INVALID_WALLTIME")
    if any("<" in value or ">" in value for value in (plan.container_reference or "", plan.output_reference or "")):
        findings.append("UNRESOLVED_PLACEHOLDER")
    if plan.container_runtime == "SINGULARITY_CE" and not plan.container_runtime_binary:
        findings.append("SINGULARITY_BINARY_UNRESOLVED")
    if plan.container_runtime == "SINGULARITY_CE" and not plan.container_runtime_module:
        findings.append("SINGULARITY_MODULE_UNRESOLVED")
    writable_targets = [item.container_path for item in plan.writable_paths]
    if len(writable_targets) != len(set(writable_targets)):
        findings.append("DUPLICATE_WRITABLE_CONTAINER_PATH")
    for item in plan.writable_paths:
        if item.required and item.access_mode != "READ_WRITE":
            findings.append(f"REQUIRED_WRITABLE_PATH_NOT_READ_WRITE:{item.container_path}")
        if not item.host_path.startswith("/") or not item.container_path.startswith("/"):
            findings.append(f"UNSAFE_WRITABLE_PATH:{item.container_path}")
    if plan.memory_policy is MemoryAllocationPolicy.CPU_DERIVED:
        if plan.memory_per_requested_cpu_gb is None:
            findings.append("CPU_DERIVED_MEMORY_PER_CPU_UNRESOLVED")
        if plan.explicit_memory_directive is not None or plan.memory is not None:
            findings.append("CPU_DERIVED_MEMORY_MUST_NOT_USE_EXPLICIT_DIRECTIVE")
        if plan.derived_memory_per_rank_gb is None or plan.derived_memory_aggregate_gb is None:
            findings.append("CPU_DERIVED_MEMORY_NOT_DERIVED")
    elif plan.memory is None and plan.explicit_memory_directive is None:
        findings.append("EXPLICIT_MEMORY_DIRECTIVE_UNRESOLVED")
    return tuple(findings)


def validate_rendered_script(script: str, plan: ProviderExecutionPlan) -> tuple[str, ...]:
    findings: list[str] = []
    required_fragments = ("#SBATCH --nodes=", "WORLD_SIZE=\"${SLURM_NTASKS}\"", "srun")
    findings.extend(f"MISSING_SCRIPT_FRAGMENT:{fragment}" for fragment in required_fragments if fragment not in script)
    if plan.memory_policy is MemoryAllocationPolicy.CPU_DERIVED and "#SBATCH --mem" in script:
        findings.append("CPU_DERIVED_MEMORY_EXPLICIT_DIRECTIVE_PRESENT")
    contract = plan.container_launch_contract
    distributed = contract.distributed_environment if contract is not None else None
    if distributed is None:
        if 'RANK="${SLURM_PROCID}"' not in script:
            findings.append('MISSING_SCRIPT_FRAGMENT:RANK="${SLURM_PROCID}"')
    else:
        if "--containall" not in script or "--pwd /opt/cora" not in script:
            findings.append("CONTAINER_ISOLATION_OR_WORKDIR_NOT_PRESERVED")
        if "bash -c" not in script or "--env \"" not in script:
            findings.append("DISTRIBUTED_ENVIRONMENT_INJECTION_NOT_RENDERED")
        for item in distributed.variables:
            expected = f"{item.target_name}=${{{item.source}}}"
            if expected not in script:
                findings.append(f"MISSING_DISTRIBUTED_ENV_MAPPING:{expected}")
        if "RANK=${SLURM_PROCID}" not in script:
            findings.append("RANK_NOT_DYNAMIC")
        if "LOCAL_RANK=${SLURM_LOCALID}" not in script:
            findings.append("LOCAL_RANK_NOT_DYNAMIC")
        if "WORLD_SIZE=${SLURM_NTASKS}" not in script:
            findings.append("WORLD_SIZE_NOT_DYNAMIC")
    if plan.writable_paths:
        if "--containall" not in script:
            findings.append("CONTAINER_ISOLATION_NOT_PRESERVED")
        for item in plan.writable_paths:
            mode = "rw" if item.access_mode == "READ_WRITE" else "ro"
            bind = f"{item.host_path}:{item.container_path}:{mode}"
            if f"--bind {bind}" not in script:
                findings.append(f"MISSING_WRITABLE_PATH_BIND:{bind}")
    forbidden = ("/var/lib/", "containerd", "kubernetes", ".svc", "secret", "password", "HF_TOKEN")
    findings.extend(f"SOURCE_OR_SECRET_LEAK:{value}" for value in forbidden if value.lower() in script.lower())
    return tuple(findings)


def authorize_provider_action(
    action: ProviderAction,
    *,
    execution_mode: ExecutionMode,
    exact_human_approval: bool,
    provider_validation: ProviderValidationReport,
    artifacts: ArtifactMaterializationPlan,
    staging_complete: bool = False,
    rendered_script_valid: bool = False,
) -> ActionAuthorizationResult:
    reasons: set[str] = {"CORA05A_ACTION_NOT_PERMITTED"}
    if execution_mode is not ExecutionMode.EXECUTION:
        reasons.add("EXECUTION_MODE_NOT_EXECUTION")
    if not exact_human_approval:
        reasons.add("EXACT_HUMAN_APPROVAL_REQUIRED")
    if provider_validation.status is not ValidationStatus.PASS:
        reasons.add("PROVIDER_VALIDATION_NOT_PASS")
    if artifacts.status is not ArtifactMaterializationStatus.RESOLVED:
        reasons.add("ARTIFACT_RESOLUTION_NOT_COMPLETE")
    if action is ProviderAction.SUBMIT_JOB:
        if not staging_complete:
            reasons.add("STAGING_NOT_COMPLETE")
        if not rendered_script_valid:
            reasons.add("RENDERED_SCRIPT_NOT_VALIDATED")
    return ActionAuthorizationResult(ActionAuthorizationStatus.BLOCKED, tuple(sorted(reasons)))
