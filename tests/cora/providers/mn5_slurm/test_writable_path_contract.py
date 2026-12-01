from __future__ import annotations

import pytest

from cora.core import ExecutionMode
from cora.providers.mn5_slurm.commands import (
    CONTAINER_OUTPUT_BIND_DIAGNOSTIC,
    CommandPolicyError,
    build_container_output_preflight_command,
    build_directory_inventory_command,
    build_container_output_bind_diagnostic_command,
    build_remove_diagnostic_command,
    build_remove_output_preflight_command,
)
from cora.providers.mn5_slurm.models import (
    ContainerLaunchContract,
    ProviderExecutionPlan,
    ValidationStatus,
    WritablePathContract,
)
from cora.providers.mn5_slurm.renderer import render_slurm_script
from cora.providers.mn5_slurm.validation import validate_rendered_script


def plan() -> ProviderExecutionPlan:
    return ProviderExecutionPlan(
        target_id="mn5",
        candidate_id="candidate-generic",
        execution_mode=ExecutionMode.EXECUTION,
        scheduler_shape="coordinated allocation",
        nodes=2,
        tasks=2,
        tasks_per_node=1,
        cpus_per_task=4,
        memory_policy="CPU_DERIVED",
        memory_per_requested_cpu_gb=2,
        derived_memory_per_rank_gb=8,
        derived_memory_per_node_gb=8,
        derived_memory_aggregate_gb=16,
        rank_count=2,
        application_launcher="COORDINATED_RANK_LAUNCHER",
        container_runtime="SINGULARITY_CE",
        container_runtime_binary="/apps/singularity/bin/singularity",
        container_runtime_module="singularity/4.1.5",
        container_reference="/gpfs/scratch/cora/run/container/workload.sif",
        output_reference="/gpfs/scratch/cora/run/output",
        writable_paths=(
            WritablePathContract(
                container_path="/outputs",
                host_path="/gpfs/scratch/cora/run/output",
                purpose="SCIENTIFIC_OUTPUT",
            ),
        ),
        account="project",
        partition="gpp",
        qos="gp_bench",
        application_command=("python", "-m", "app.train"),
        artifact_plan_id="artifact-plan",
        validation_status=ValidationStatus.PASS,
        master_port=29500,
        rendezvous_address_source="first allocated hostname",
        experiment_placement_policy="CROSS_NODE_ONE_RANK_PER_NODE",
        container_launch_contract=ContainerLaunchContract(
            working_directory="/opt/cora",
            executable="python",
            arguments=("-m", "app.train"),
        ),
    )


def test_renderer_emits_narrow_read_write_bind_and_preserves_containment():
    rendered = render_slurm_script(plan())
    assert rendered.status is ValidationStatus.PASS
    assert rendered.script is not None
    assert "--containall --pwd /opt/cora --bind /gpfs/scratch/cora/run/output:/outputs:rw" in rendered.script
    assert validate_rendered_script(rendered.script, plan()) == ()
    assert "--mem" not in rendered.script


def test_writable_path_contract_rejects_unsafe_paths():
    with pytest.raises(ValueError):
        WritablePathContract(
            container_path="/outputs",
            host_path="/gpfs/scratch/../escape",
            purpose="SCIENTIFIC_OUTPUT",
        )


def test_output_bind_probe_is_fixed_and_cleanup_is_scoped():
    command = build_container_output_bind_diagnostic_command(
        "/apps/singularity/bin/singularity",
        "/gpfs/scratch/cora/run/container/workload.sif",
        "/opt/cora",
        "/tmp/cora-r7-output-bind-probe-test",
        {"RANK": "0", "WORLD_SIZE": "2"},
    )
    assert "--containall" in command
    assert "--bind" in command
    assert "/tmp/cora-r7-output-bind-probe-test:/outputs:rw" in command
    assert CONTAINER_OUTPUT_BIND_DIAGNOSTIC in command
    assert build_remove_diagnostic_command("/tmp/cora-r7-output-bind-probe-test")[-1].startswith("/tmp/cora-r7-output-bind-probe-")
    with pytest.raises(CommandPolicyError):
        build_remove_diagnostic_command("/gpfs/scratch/cora/run/output")


def test_r8_preflight_is_unique_and_provider_owned():
    filename = ".cora_r8_preflight_20261027T120000Z"
    command = build_container_output_preflight_command(
        "/apps/singularity/bin/singularity",
        "/gpfs/scratch/cora/run/container/workload.sif",
        "/opt/cora",
        "/gpfs/scratch/cora/run/output",
        filename,
        {"RANK": "0", "WORLD_SIZE": "2"},
    )
    assert "--bind" in command
    assert "/gpfs/scratch/cora/run/output:/outputs:rw" in command
    assert filename in command[-1]
    assert build_directory_inventory_command("/gpfs/scratch/cora/run/output")[0] == "find"
    assert build_remove_output_preflight_command(f"/gpfs/scratch/cora/run/output/{filename}")[0:2] == ("rm", "-f")
    with pytest.raises(CommandPolicyError):
        build_container_output_preflight_command(
            "/apps/singularity/bin/singularity",
            "/gpfs/scratch/cora/run/container/workload.sif",
            "/opt/cora",
            "/gpfs/scratch/cora/run/output",
            ".cora_r8_preflight_bad",
            {"RANK": "0"},
        )
