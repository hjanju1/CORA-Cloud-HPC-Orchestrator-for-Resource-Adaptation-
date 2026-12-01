from cora.core import ExecutionMode
from cora.providers.mn5_slurm.commands import (
    CONTAINER_ENVIRONMENT_DIAGNOSTIC,
    build_container_environment_diagnostic_command,
)
from cora.providers.mn5_slurm.models import (
    ContainerLaunchContract,
    DistributedEnvironmentContract,
    DistributedEnvironmentVariable,
    ProviderExecutionPlan,
    ValidationStatus,
)
from cora.providers.mn5_slurm.renderer import render_slurm_script
from cora.providers.mn5_slurm.validation import validate_rendered_script


def environment_contract() -> DistributedEnvironmentContract:
    return DistributedEnvironmentContract(
        variables=(
            DistributedEnvironmentVariable(logical_name="global_rank", source="SLURM_PROCID", scope="TASK", target_name="RANK"),
            DistributedEnvironmentVariable(logical_name="local_rank", source="SLURM_LOCALID", scope="TASK", target_name="LOCAL_RANK"),
            DistributedEnvironmentVariable(logical_name="world_size", source="SLURM_NTASKS", scope="JOB", target_name="WORLD_SIZE"),
            DistributedEnvironmentVariable(logical_name="rendezvous_host", source="MASTER_ADDR", scope="JOB", target_name="MASTER_ADDR"),
            DistributedEnvironmentVariable(logical_name="rendezvous_port", source="MASTER_PORT", scope="JOB", target_name="MASTER_PORT"),
        )
    )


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
        container_runtime_binary="/apps/GPP/SINGULARITY/4.1.5/bin/singularity",
        container_runtime_module="singularity/4.1.5",
        container_reference="/gpfs/scratch/cora/container/workload.sif",
        output_reference="/gpfs/scratch/cora/output",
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
            distributed_environment=environment_contract(),
        ),
    )


def test_environment_probe_is_allowlisted_and_non_training():
    command = build_container_environment_diagnostic_command(
        "/apps/GPP/SINGULARITY/4.1.5/bin/singularity",
        "/target/workload.sif",
        "/opt/cora",
        {"RANK": "0", "WORLD_SIZE": "2", "MASTER_ADDR": "example", "MASTER_PORT": "12345"},
    )
    assert "--containall" in command
    assert "--env" in command
    assert CONTAINER_ENVIRONMENT_DIAGNOSTIC in command
    assert "app.train" not in " ".join(command)


def test_renderer_expands_slurm_environment_inside_each_task():
    result = render_slurm_script(plan())
    assert result.status is ValidationStatus.PASS
    assert result.script is not None
    script = result.script
    assert "bash -c" in script
    assert "--containall --pwd /opt/cora --env" in script
    assert "RANK=${SLURM_PROCID}" in script
    assert "LOCAL_RANK=${SLURM_LOCALID}" in script
    assert "WORLD_SIZE=${SLURM_NTASKS}" in script
    assert "MASTER_ADDR=${MASTER_ADDR}" in script
    assert 'RANK="${SLURM_PROCID}"' not in script
    assert validate_rendered_script(script, plan()) == ()
