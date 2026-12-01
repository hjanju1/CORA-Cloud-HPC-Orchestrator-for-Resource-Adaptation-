from __future__ import annotations

from cora.capabilities.models import MemoryAllocationPolicy
from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.core import ExecutionMode
from cora.providers.mn5_slurm.models import ProviderExecutionPlan, ValidationStatus
from cora.providers.mn5_slurm.renderer import render_slurm_script


def _cpu_derived_plan() -> ProviderExecutionPlan:
    return ProviderExecutionPlan(
        target_id="operator-target",
        candidate_id="candidate-generic",
        execution_mode=ExecutionMode.EXECUTION,
        scheduler_shape="one coordinated allocation",
        nodes=2,
        tasks=2,
        tasks_per_node=1,
        cpus_per_task=4,
        memory=None,
        memory_semantics="CPU_DERIVED; 2 GB per requested CPU",
        memory_policy=MemoryAllocationPolicy.CPU_DERIVED,
        memory_per_requested_cpu_gb=2.0,
        derived_memory_per_rank_gb=8.0,
        derived_memory_per_node_gb=8.0,
        derived_memory_aggregate_gb=16.0,
        source_memory_baseline="approximately 6 GiB per rank",
        explicit_memory_directive=None,
        rank_count=2,
        application_launcher="COORDINATED_RANK_LAUNCHER",
        container_runtime="SINGULARITY_CE",
        container_runtime_binary="/apps/singularity/bin/singularity",
        container_runtime_module="singularity/4.1.5",
        container_reference="/gpfs/scratch/cora/run/container/workload.sif",
        output_reference="/gpfs/scratch/cora/run/output",
        account="account",
        partition="partition",
        qos="qos",
        application_command=("python", "-m", "app.train"),
        artifact_plan_id="artifacts-generic",
        validation_status=ValidationStatus.PASS,
        master_port=29500,
        rendezvous_address_source="first allocated hostname",
        experiment_placement_policy="CROSS_NODE_ONE_RANK_PER_NODE",
    )


def test_mn5_declares_cpu_derived_memory_policy():
    profile = load_declared_target_profile("config/targets/mn5_declared.yaml")
    envelope = normalize_target_capability(profile)

    assert profile.memory_policy.policy is MemoryAllocationPolicy.CPU_DERIVED
    assert profile.memory_policy.memory_per_requested_cpu_gb == 2.0
    assert envelope.passport.memory.metadata["allocation_policy"] == "CPU_DERIVED"
    assert envelope.passport.memory.metadata["memory_per_requested_cpu_gb"] == "2.0"
    assert envelope.passport.provider_metadata["memory_policy_provenance"] == "OPERATOR_DECLARED_SITE_POLICY"


def test_cpu_derived_plan_records_source_and_target_memory_separately():
    plan = _cpu_derived_plan()

    assert plan.source_memory_baseline == "approximately 6 GiB per rank"
    assert plan.memory_policy is MemoryAllocationPolicy.CPU_DERIVED
    assert plan.memory_per_requested_cpu_gb == 2.0
    assert plan.derived_memory_per_rank_gb == 8.0
    assert plan.derived_memory_per_node_gb == 8.0
    assert plan.derived_memory_aggregate_gb == 16.0
    assert plan.explicit_memory_directive is None


def test_cpu_derived_renderer_omits_explicit_memory_directive():
    result = render_slurm_script(_cpu_derived_plan())

    assert result.status is ValidationStatus.PASS
    assert result.script is not None
    assert "#SBATCH --cpus-per-task=4" in result.script
    assert "#SBATCH --nodes=2" in result.script
    assert "#SBATCH --ntasks=2" in result.script
    assert "#SBATCH --ntasks-per-node=1" in result.script
    assert "#SBATCH --mem" not in result.script
    assert 'RANK="${SLURM_PROCID}"' in result.script
    assert 'WORLD_SIZE="${SLURM_NTASKS}"' in result.script


def test_explicit_memory_plan_remains_supported_for_generic_targets():
    plan = _cpu_derived_plan().model_copy(update={
        "target_id": "generic-target",
        "memory": "6G",
        "memory_policy": MemoryAllocationPolicy.EXPLICIT_PER_NODE,
        "memory_semantics": "EXPLICIT_PER_NODE",
        "explicit_memory_directive": "6G",
        "memory_per_requested_cpu_gb": None,
        "derived_memory_per_rank_gb": None,
        "derived_memory_per_node_gb": None,
        "derived_memory_aggregate_gb": None,
    })

    result = render_slurm_script(plan)

    assert result.status is ValidationStatus.PASS
    assert result.script is not None
    assert "#SBATCH --mem=6G" in result.script
