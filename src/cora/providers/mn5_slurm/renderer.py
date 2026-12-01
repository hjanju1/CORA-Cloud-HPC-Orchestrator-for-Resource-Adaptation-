"""Deterministic Slurm rendering from a validated provider plan."""

from __future__ import annotations

import hashlib
import shlex

from cora.capabilities.models import MemoryAllocationPolicy

from .models import ProviderExecutionPlan, ProviderRenderResult, ValidationStatus
from .validation import validate_provider_execution_plan


def render_slurm_script(plan: ProviderExecutionPlan) -> ProviderRenderResult:
    if plan.validation_status is not ValidationStatus.PASS:
        return ProviderRenderResult(
            status=ValidationStatus.BLOCKED,
            validation_findings=plan.unresolved_requirements or ("PROVIDER_PLAN_NOT_VALIDATED",),
        )
    plan_findings = validate_provider_execution_plan(plan)
    if plan_findings:
        return ProviderRenderResult(status=ValidationStatus.BLOCKED, validation_findings=plan_findings)
    required = (
        plan.nodes, plan.tasks, plan.tasks_per_node, plan.cpus_per_task,
        plan.container_runtime, plan.container_reference,
        plan.account, plan.partition, plan.output_reference,
    )
    if any(value is None for value in required):
        return ProviderRenderResult(status=ValidationStatus.BLOCKED, validation_findings=("RENDER_INPUT_INCOMPLETE",))
    launch_contract = plan.container_launch_contract
    command_values = (
        (launch_contract.executable, *launch_contract.arguments)
        if launch_contract is not None
        else plan.application_command
    )
    command = " ".join(shlex.quote(value) for value in command_values)
    runtime = shlex.quote(plan.container_runtime_binary or plan.container_runtime or "")
    lines = [
        "#!/usr/bin/env bash",
        "# CORA provider-rendered script; no credentials are embedded.",
        "# Scheduler allocation and application ranks are distinct.",
        "# EXPERIMENT_PLACEMENT_POLICY=" + plan.experiment_placement_policy,
        "# SEMANTIC_CROSS_NODE_REQUIREMENT=" + ("YES" if plan.semantic_cross_node_requirement else "NO"),
        "#SBATCH --job-name=cora-coordinated-workload",
        f"#SBATCH --account={plan.account}",
        f"#SBATCH --partition={plan.partition}",
        f"#SBATCH --nodes={plan.nodes}",
        f"#SBATCH --ntasks={plan.tasks}",
        f"#SBATCH --ntasks-per-node={plan.tasks_per_node}",
        f"#SBATCH --cpus-per-task={plan.cpus_per_task}",
        f"#SBATCH --output={plan.output_reference}/slurm-%j.out",
        f"#SBATCH --error={plan.output_reference}/slurm-%j.err",
        "set -euo pipefail",
    ]
    if plan.memory_policy is not MemoryAllocationPolicy.CPU_DERIVED:
        memory_directive = plan.explicit_memory_directive or plan.memory
        if memory_directive is None:
            return ProviderRenderResult(
                status=ValidationStatus.BLOCKED,
                validation_findings=("EXPLICIT_MEMORY_DIRECTIVE_UNRESOLVED",),
            )
        lines.insert(13, f"#SBATCH --mem={memory_directive}")
    if plan.qos:
        lines.insert(8, f"#SBATCH --qos={plan.qos}")
    if plan.walltime:
        lines.insert(9, f"#SBATCH --time={plan.walltime}")
    if plan.container_runtime_module:
        lines.append(f"module load {shlex.quote(plan.container_runtime_module)}")
    runtime_options = ["--containall"]
    if launch_contract is not None and launch_contract.working_directory:
        runtime_options.extend(["--pwd", launch_contract.working_directory])
    for writable_path in plan.writable_paths:
        mode = "rw" if writable_path.access_mode == "READ_WRITE" else "ro"
        runtime_options.extend([
            "--bind",
            f"{writable_path.host_path}:{writable_path.container_path}:{mode}",
        ])
    runtime_options_text = " ".join(shlex.quote(value) for value in runtime_options)
    lines.extend([
        "MASTER_ADDR=\"$(scontrol show hostnames \"$SLURM_NODELIST\" | head -n 1)\"",
        f"MASTER_PORT=\"{plan.master_port}\"",
        'WORLD_SIZE="${SLURM_NTASKS}"',
    ])
    distributed_environment = launch_contract.distributed_environment if launch_contract is not None else None
    if distributed_environment is None:
        lines.extend([
            'RANK="${SLURM_PROCID}"',
            'LOCAL_RANK="${SLURM_LOCALID}"',
            "export MASTER_ADDR MASTER_PORT WORLD_SIZE RANK LOCAL_RANK",
            f"srun --ntasks=\"$WORLD_SIZE\" --ntasks-per-node={plan.tasks_per_node} {runtime} exec {runtime_options_text} {shlex.quote(plan.container_reference)} {command}",
        ])
    else:
        lines.append("export MASTER_ADDR MASTER_PORT WORLD_SIZE")
        env_spec = ",".join(
            f"{item.target_name}=${{{item.source}}}"
            for item in distributed_environment.variables
        )
        task_script = (
            "set -euo pipefail\n"
            f"exec {runtime} exec {runtime_options_text} --env \"{env_spec}\" "
            f"{shlex.quote(plan.container_reference)} {command}"
        )
        lines.append(
            f"srun --ntasks=\"$WORLD_SIZE\" --ntasks-per-node={plan.tasks_per_node} bash -c {shlex.quote(task_script)}"
        )
    script = "\n".join(lines) + "\n"
    digest = hashlib.sha256(script.encode("utf-8")).hexdigest()
    return ProviderRenderResult(status=ValidationStatus.PASS, script=script, script_sha256=digest)
