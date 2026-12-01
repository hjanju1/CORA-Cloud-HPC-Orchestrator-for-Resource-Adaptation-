from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.core import (
    ApplicationParallelismKind,
    CandidateFamily,
    CoordinationType,
    DecompositionKind,
    DependencyType,
    HPCArchitectureCandidate,
    TargetCapabilityPassport,
)
from cora.mapping import MappingPolicy, SynthesisStatus, generate_candidates
from cora.planning import PartitionPlanMode, WorkPartitionPlan


NOW = datetime(2026, 10, 26, 14, 0, tzinfo=timezone.utc)
ROOT = Path(__file__).parents[3]


def _target(name: str = "generic") -> TargetCapabilityPassport:
    profile = load_declared_target_profile(ROOT / "config" / "targets" / "mn5_declared.yaml")
    return normalize_target_capability(profile, captured_at=NOW).passport.model_copy(
        update={"passport_id": f"target:{name}", "verification_status": "VERIFIED"}
    )


def _independent(cardinality: int | None, workload_id: str = "generic") -> WorkPartitionPlan:
    return WorkPartitionPlan(
        plan_id=f"plan-{workload_id}",
        workload_id=workload_id,
        mode=PartitionPlanMode.INDEPENDENT_UNITS,
        decomposition_kind=DecompositionKind.FIXED_PARTITIONS if cardinality is not None else DecompositionKind.DYNAMIC_ITEMS,
        cardinality_known=cardinality is not None,
        observed_or_fixture_cardinality=cardinality,
        dependency=DependencyType.INDEPENDENT,
        coordination=CoordinationType.NONE,
        independent_partitionability=True,
        requires_rank_topology=False,
        requires_coordinated_startup=False,
        requires_collective_communication=False,
        created_at=NOW,
    )


def _collective(member_count: int, workload_id: str = "collective") -> WorkPartitionPlan:
    from cora.planning.partition import CoordinatedWorkGroup

    return WorkPartitionPlan(
        plan_id=f"plan-{workload_id}",
        workload_id=workload_id,
        mode=PartitionPlanMode.COORDINATED_GROUP,
        decomposition_kind=DecompositionKind.RANK_TOPOLOGY,
        cardinality_known=True,
        observed_or_fixture_cardinality=member_count,
        coordinated_groups=(
            CoordinatedWorkGroup(
                group_id=f"group-{workload_id}",
                member_count=member_count,
                rank_topology_required=True,
                coordinated_startup_required=True,
                collective_communication_required=True,
                coordination_backend="GLOO",
                member_identity_semantics="rank topology members",
            ),
        ),
        dependency=DependencyType.DEPENDENT,
        coordination=CoordinationType.COLLECTIVE,
        independent_partitionability=False,
        requires_rank_topology=True,
        requires_coordinated_startup=True,
        requires_collective_communication=True,
        created_at=NOW,
    )


def test_p0b_unresolved_partition_plan_blocks_synthesis():
    plan = WorkPartitionPlan(
        plan_id="p0b-unresolved",
        workload_id="runtime-workload",
        mode=PartitionPlanMode.DYNAMIC_UNRESOLVED,
        decomposition_kind=DecompositionKind.DYNAMIC_ITEMS,
        cardinality_known=False,
        dependency=None,
        coordination=None,
        independent_partitionability=None,
        blocking_reasons=(
            "coordination_not_resolved",
            "dependency_not_resolved",
            "independent_partitionability_not_resolved",
        ),
        created_at=NOW,
    )
    result = generate_candidates(plan, _target(), created_at=NOW)
    assert result.status is SynthesisStatus.BLOCKED
    assert result.candidates == ()
    assert set(result.blocking_reasons) >= {
        "WORK_PARTITION_PLAN_UNRESOLVED",
        "DEPENDENCY_UNRESOLVED",
        "COORDINATION_UNRESOLVED",
        "INDEPENDENT_PARTITIONABILITY_UNRESOLVED",
    }


def test_generic_independent_families_and_dynamic_semantics():
    fixed = generate_candidates(_independent(5), _target(), created_at=NOW)
    dynamic = generate_candidates(_independent(None, "dynamic"), _target(), created_at=NOW)
    assert fixed.status is SynthesisStatus.GENERATED
    assert {candidate.candidate_family for candidate in fixed.candidates} == {
        CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
        CandidateFamily.GROUPED_INDEPENDENT_UNITS,
        CandidateFamily.SINGLE_ALLOCATION_INTERNAL_WORKERS,
    }
    assert dynamic.status is SynthesisStatus.GENERATED
    assert len(dynamic.candidates) == 3


def test_grouping_is_generic_and_handles_uneven_final_group():
    result = generate_candidates(
        _independent(10),
        _target(),
        policy=MappingPolicy(max_logical_units_per_scheduler_unit=4),
        created_at=NOW,
    )
    grouped = next(item for item in result.candidates if item.candidate_family is CandidateFamily.GROUPED_INDEPENDENT_UNITS)
    assert tuple(len(group) for group in grouped.logical_unit_groups) == (4, 4, 2)
    assert grouped.scheduler_units == 3


def test_p0c_generates_only_coordinated_multi_rank_for_2_4_and_8():
    for member_count in (2, 4, 8):
        result = generate_candidates(_collective(member_count, f"collective-{member_count}"), _target(), created_at=NOW)
        assert result.status is SynthesisStatus.GENERATED
        assert len(result.candidates) == 1
        candidate = result.candidates[0]
        assert candidate.candidate_family is CandidateFamily.COORDINATED_MULTI_RANK
        assert candidate.rank_count == member_count
        assert candidate.scheduler_units == 1
        assert candidate.application_parallelism_kind is ApplicationParallelismKind.COORDINATED_RANKS
        assert candidate.scheduler_parallelism.value == "COORDINATED_ALLOCATION"


def test_candidate_order_and_payload_are_deterministic_and_name_neutral():
    first = generate_candidates(_independent(17, "first-name"), _target("mn5"), created_at=NOW)
    second = generate_candidates(_independent(17, "other-name"), _target("other-hpc"), created_at=NOW)
    assert [item.candidate_id for item in first.candidates] == [item.candidate_id for item in second.candidates]
    assert [item.model_dump(mode="json") for item in first.candidates] == [item.model_dump(mode="json") for item in second.candidates]


def test_candidate_model_is_immutable_and_target_native():
    candidate = generate_candidates(_collective(4), _target(), created_at=NOW).candidates[0]
    assert candidate.scheduler_shape == "one coordinated allocation"
    assert candidate.application_launcher == "COORDINATED_RANK_LAUNCHER"
    assert not any(name in candidate.model_dump(mode="json") for name in ("sbatch", "srun"))
    try:
        candidate.rank_count = 9
    except Exception:
        pass
    else:
        raise AssertionError("candidate must be immutable")
