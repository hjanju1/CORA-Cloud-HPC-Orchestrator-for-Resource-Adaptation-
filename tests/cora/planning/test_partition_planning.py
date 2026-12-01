from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from cora.analysis import (
    EvidenceStatus,
    EvidenceStrength,
    SemanticAnalysisResult,
    SemanticEvidenceRecord,
    SemanticProperty,
    analyze_snapshot,
)
from cora.core import (
    CompletionSemantics,
    CoordinationType,
    DataDistributionKind,
    DecompositionKind,
    DependencyType,
    FailureSemantics,
    ModelDistributionKind,
    ParallelismDescriptor,
    SynchronizationType,
    WorkloadIR,
)
from cora.planning import PartitionPlanMode, plan_work_partitions, validate_work_partition_plan
from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter
from tests.cora.sources.kubernetes.fixture_client import RecordingReadClient


NOW = datetime(2026, 10, 26, 14, 0, tzinfo=timezone.utc)


def _p0c_result():
    client = RecordingReadClient.from_file("p0c_statefulset.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="StatefulSet", workload_name="p0c-distributed-llm")
    )
    return analyze_snapshot(snapshot)


def _unresolved_dynamic_result() -> SemanticAnalysisResult:
    return SemanticAnalysisResult(
        snapshot_id="kubernetes:test:Job:dynamic",
        status="PARTIAL",
        evidence=(
            SemanticEvidenceRecord(
                property=SemanticProperty.DECOMPOSITION_KIND.value,
                inferred_value="DYNAMIC_ITEMS",
                reason="source variants resolve dynamic cardinality",
                strength=EvidenceStrength.STRONG,
                status=EvidenceStatus.INFERRED,
            ),
            SemanticEvidenceRecord(
                property=SemanticProperty.CARDINALITY_KNOWN.value,
                inferred_value=False,
                reason="cardinality varies across source configurations",
                strength=EvidenceStrength.STRONG,
                status=EvidenceStatus.INFERRED,
            ),
        ),
        observed_cardinality=7,
    )


def _ir_result(decomposition: DecompositionKind, cardinality: int, workload_id: str) -> SemanticAnalysisResult:
    ir = WorkloadIR(
        workload_id=workload_id,
        semantic_class="GENERIC",
        execution_class="GENERIC",
        decomposition=decomposition,
        dependency=DependencyType.INDEPENDENT,
        coordination=CoordinationType.NONE,
        synchronization=SynchronizationType.NONE,
        data_distribution=DataDistributionKind.STATIC_PARTITIONS if decomposition is DecompositionKind.FIXED_PARTITIONS else DataDistributionKind.DYNAMIC_ITEM_STREAM,
        model_distribution=ModelDistributionKind.READ_ONLY_SHARED_MODEL,
        independent_partitionability=True,
        requires_rank_topology=False,
        requires_coordinated_startup=False,
        requires_collective_communication=False,
        completion_semantics=CompletionSemantics.ALL_REQUIRED_UNITS,
        failure_semantics=FailureSemantics.INDEPENDENT_UNIT_FAILURE_ISOLATED,
        parallelism_descriptor=ParallelismDescriptor(
            decomposition_kind=decomposition,
            cardinality_known=True,
            fixture_or_observed_cardinality=cardinality,
            rank_topology_required=False,
            coordinated_startup_required=False,
            collective_communication_required=False,
            coordination_type=CoordinationType.NONE,
            synchronization_type=SynchronizationType.NONE,
        ),
    )
    return SemanticAnalysisResult(
        snapshot_id=workload_id,
        status="COMPLETE",
        semantic_class="GENERIC",
        workload_ir=ir,
        observed_cardinality=cardinality,
    )


def test_p0c_becomes_one_coordinated_group_and_not_independent_units():
    plan = plan_work_partitions(_p0c_result(), created_at=NOW)
    assert plan.mode is PartitionPlanMode.COORDINATED_GROUP
    assert plan.coordinated_groups[0].member_count == 2
    assert plan.logical_units == ()
    assert plan.independent_partitionability is False
    validate_work_partition_plan(plan)


def test_p0b_unresolved_semantics_block_false_independence():
    plan = plan_work_partitions(_unresolved_dynamic_result(), created_at=NOW)
    assert plan.mode is PartitionPlanMode.DYNAMIC_UNRESOLVED
    assert plan.logical_units == ()
    assert "independent_partitionability_not_resolved" in plan.blocking_reasons
    assert "dependency_not_resolved" in plan.blocking_reasons
    validate_work_partition_plan(plan)


def test_world_size_four_uses_same_coordinated_group_logic():
    result = _ir_result(DecompositionKind.RANK_TOPOLOGY, 4, "generic-collective-four")
    ir = result.workload_ir.model_copy(
        update={
            "dependency": DependencyType.DEPENDENT,
            "coordination": CoordinationType.COLLECTIVE,
            "independent_partitionability": False,
            "requires_rank_topology": True,
            "requires_coordinated_startup": True,
            "requires_collective_communication": True,
            "parallelism_descriptor": result.workload_ir.parallelism_descriptor.model_copy(
                update={
                    "coordination_type": CoordinationType.COLLECTIVE,
                    "rank_topology_required": True,
                    "coordinated_startup_required": True,
                    "collective_communication_required": True,
                }
            ),
        }
    )
    result = result.model_copy(update={"workload_ir": ir})
    plan = plan_work_partitions(result, created_at=NOW)
    assert plan.mode is PartitionPlanMode.COORDINATED_GROUP
    assert plan.coordinated_groups[0].member_count == 4


def test_generic_fixed_and_dynamic_independent_workload_ir_is_supported():
    fixed_32 = plan_work_partitions(_ir_result(DecompositionKind.FIXED_PARTITIONS, 32, "generic-fixed-32"), created_at=NOW)
    fixed_5 = plan_work_partitions(_ir_result(DecompositionKind.FIXED_PARTITIONS, 5, "generic-fixed-5"), created_at=NOW)
    dynamic = plan_work_partitions(_ir_result(DecompositionKind.DYNAMIC_ITEMS, 17, "generic-dynamic"), created_at=NOW)
    assert fixed_32.mode is PartitionPlanMode.INDEPENDENT_UNITS
    assert len(fixed_32.logical_units) == 32
    assert len(fixed_5.logical_units) == 5
    assert dynamic.mode is PartitionPlanMode.INDEPENDENT_UNITS
    assert dynamic.logical_units == ()
    validate_work_partition_plan(fixed_32)
    validate_work_partition_plan(fixed_5)
    validate_work_partition_plan(dynamic)


def test_partition_plan_has_no_physical_scheduler_shape():
    fields = set(__import__("cora.planning.partition", fromlist=["WorkPartitionPlan"]).WorkPartitionPlan.model_fields)
    assert not fields.intersection({"node", "nodes", "scheduler", "sbatch", "srun", "tasks_per_node"})
    source_root = Path(__file__).parents[4] / "src" / "cora" / "planning"
    text = "\n".join(path.read_text(encoding="utf-8") for path in source_root.rglob("*.py"))
    assert "contracts/semantic" not in text
    assert "p0b" not in text.lower()
    assert "p0c" not in text.lower()
