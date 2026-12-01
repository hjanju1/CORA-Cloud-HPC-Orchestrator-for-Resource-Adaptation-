"""Deterministic, provider-neutral HPC architecture synthesis."""

from __future__ import annotations

from datetime import datetime

from cora.artifacts.resolution import ArtifactResolutionPlan
from cora.capabilities.models import CapabilityRequirementSet
from cora.core.enums import (
    ApplicationParallelismKind,
    CandidateFamily,
    SchedulerParallelismKind,
)
from cora.core.models import HPCArchitectureCandidate, TargetCapabilityPassport
from cora.planning.partition import PartitionPlanMode, WorkPartitionPlan

from .application import COORDINATED_RANK_LAUNCHER, INTERNAL_WORKER_POOL
from .models import (
    ArchitectureSynthesisResult,
    MappingPolicy,
    SynthesisStatus,
    assign_deterministic_candidate_id,
    utc_now,
)
from .scheduler import grouped_scheduler_units, logical_unit_groups
from .validation import validate_candidate


def generate_candidates(
    work_plan: WorkPartitionPlan,
    target: TargetCapabilityPassport,
    requirements: CapabilityRequirementSet | None = None,
    artifact_plan: ArtifactResolutionPlan | None = None,
    *,
    policy: MappingPolicy | None = None,
    created_at: datetime | None = None,
) -> ArchitectureSynthesisResult:
    """Synthesize architecture descriptions without rendering or executing them."""

    policy = policy or MappingPolicy()
    if requirements is not None and requirements.workload_id != work_plan.workload_id:
        return _blocked(
            work_plan,
            ("CAPABILITY_REQUIREMENTS_WORKLOAD_MISMATCH",),
            created_at,
        )
    if work_plan.mode in {PartitionPlanMode.DYNAMIC_UNRESOLVED, PartitionPlanMode.UNRESOLVED}:
        reasons = {"WORK_PARTITION_PLAN_UNRESOLVED"}
        unresolved = set(work_plan.blocking_reasons)
        mapping = {
            "dependency_not_resolved": "DEPENDENCY_UNRESOLVED",
            "coordination_not_resolved": "COORDINATION_UNRESOLVED",
            "independent_partitionability_not_resolved": "INDEPENDENT_PARTITIONABILITY_UNRESOLVED",
        }
        reasons.update(mapping.get(reason, reason.upper()) for reason in unresolved)
        return _blocked(work_plan, tuple(sorted(reasons)), created_at, tuple(sorted(unresolved)))

    if work_plan.mode is PartitionPlanMode.COORDINATED_GROUP:
        candidates = _coordinated_candidates(work_plan, artifact_plan)
    elif work_plan.mode is PartitionPlanMode.INDEPENDENT_UNITS:
        candidates = _independent_candidates(work_plan, artifact_plan, policy)
    else:
        return _blocked(work_plan, ("WORK_PARTITION_PLAN_UNRESOLVED",), created_at)

    ordered = tuple(sorted(candidates, key=lambda item: (item.candidate_family.value, item.candidate_id)))
    return ArchitectureSynthesisResult(
        workload_id=work_plan.workload_id,
        status=SynthesisStatus.GENERATED if ordered else SynthesisStatus.BLOCKED,
        candidates=ordered,
        blocking_reasons=() if ordered else ("NO_APPLICABLE_CANDIDATE_FAMILY",),
        created_at=created_at or utc_now(),
    )


def _coordinated_candidates(
    work_plan: WorkPartitionPlan,
    artifact_plan: ArtifactResolutionPlan | None,
) -> tuple[HPCArchitectureCandidate, ...]:
    if len(work_plan.coordinated_groups) != 1:
        return ()
    group = work_plan.coordinated_groups[0]
    candidate = HPCArchitectureCandidate(
        candidate_id="pending",
        candidate_family=CandidateFamily.COORDINATED_MULTI_RANK,
        scheduler_parallelism=SchedulerParallelismKind.COORDINATED_ALLOCATION,
        application_parallelism_kind=ApplicationParallelismKind.COORDINATED_RANKS,
        scheduler_shape="one coordinated allocation",
        scheduler_units=1,
        application_launcher=COORDINATED_RANK_LAUNCHER,
        application_parallelism="coordinated application ranks",
        rank_count=group.member_count,
        tasks_per_node=group.member_count,
        rank_topology_required=group.rank_topology_required,
        coordinated_startup_required=group.coordinated_startup_required,
        collective_communication_required=group.collective_communication_required,
        coordination_backend=group.coordination_backend,
        artifact_plan_reference=artifact_plan.plan_id if artifact_plan else None,
        semantic_assumptions=(
            "dependent semantic group is allocated as one coordinated execution",
            "scheduler allocation and application ranks are distinct",
        ),
        target_requirements=(
            "coordinated_multi_rank",
            "inter_task_networking",
            "collective_communication",
        ),
        rationale="The resolved coordinated group requires one target-native allocation containing coordinated application ranks.",
    )
    result = assign_deterministic_candidate_id(candidate)
    validate_candidate(result)
    return (result,)


def _independent_candidates(
    work_plan: WorkPartitionPlan,
    artifact_plan: ArtifactResolutionPlan | None,
    policy: MappingPolicy,
) -> tuple[HPCArchitectureCandidate, ...]:
    candidates: list[HPCArchitectureCandidate] = []
    cardinality = work_plan.observed_or_fixture_cardinality
    common = {
        "artifact_plan_reference": artifact_plan.plan_id if artifact_plan else None,
        "rank_topology_required": False,
        "coordinated_startup_required": False,
        "collective_communication_required": False,
        "coordination_backend": None,
    }
    cardinality_note = (
        f"resolved logical cardinality is {cardinality}"
        if cardinality is not None
        else "logical cardinality is dynamic and resolved at runtime"
    )
    if policy.generate_independent_scheduler_units:
        candidates.append(
            assign_deterministic_candidate_id(
                HPCArchitectureCandidate(
                    candidate_id="pending",
                    candidate_family=CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
                    scheduler_parallelism=SchedulerParallelismKind.MULTIPLE_INDEPENDENT_UNITS,
                    application_parallelism_kind=ApplicationParallelismKind.NONE,
                    scheduler_shape="one scheduler unit per independent logical unit",
                    scheduler_units=cardinality,
                    application_parallelism="none",
                    semantic_assumptions=(cardinality_note,),
                    target_requirements=("independent_units",),
                    rationale="Independent logical work may be exposed as independent scheduler-visible units.",
                    **common,
                )
            )
        )
    if policy.generate_grouped_independent_units:
        groups = logical_unit_groups(cardinality, policy.max_logical_units_per_scheduler_unit) if cardinality else ()
        candidates.append(
            assign_deterministic_candidate_id(
                HPCArchitectureCandidate(
                    candidate_id="pending",
                    candidate_family=CandidateFamily.GROUPED_INDEPENDENT_UNITS,
                    scheduler_parallelism=SchedulerParallelismKind.GROUPED_INDEPENDENT_UNITS,
                    application_parallelism_kind=ApplicationParallelismKind.NONE,
                    scheduler_shape="grouped independent logical units",
                    scheduler_units=grouped_scheduler_units(cardinality, policy.max_logical_units_per_scheduler_unit) if cardinality else None,
                    application_parallelism="none",
                    logical_unit_groups=groups,
                    semantic_assumptions=(
                        cardinality_note,
                        f"grouping bound is {policy.max_logical_units_per_scheduler_unit} logical units per scheduler unit",
                    ),
                    target_requirements=("independent_units",),
                    rationale="Independent logical work may be grouped without changing its dependency semantics.",
                    **common,
                )
            )
        )
    if policy.generate_single_allocation_internal_workers:
        candidates.append(
            assign_deterministic_candidate_id(
                HPCArchitectureCandidate(
                    candidate_id="pending",
                    candidate_family=CandidateFamily.SINGLE_ALLOCATION_INTERNAL_WORKERS,
                    scheduler_parallelism=SchedulerParallelismKind.SINGLE_ALLOCATION,
                    application_parallelism_kind=ApplicationParallelismKind.INTERNAL_WORKERS,
                    scheduler_shape="single scheduler allocation",
                    scheduler_units=1,
                    application_launcher=INTERNAL_WORKER_POOL,
                    application_parallelism="internal application workers",
                    semantic_assumptions=(cardinality_note,),
                    target_requirements=("single_allocation_internal_workers",),
                    rationale="Independent logical work may be processed by an application worker pool inside one allocation.",
                    **common,
                )
            )
        )
    for candidate in candidates:
        validate_candidate(candidate)
    return tuple(candidates)


def _blocked(
    work_plan: WorkPartitionPlan,
    reasons: tuple[str, ...],
    created_at: datetime | None,
    unresolved: tuple[str, ...] = (),
) -> ArchitectureSynthesisResult:
    return ArchitectureSynthesisResult(
        workload_id=work_plan.workload_id,
        status=SynthesisStatus.BLOCKED,
        blocking_reasons=tuple(sorted(set(reasons))),
        unresolved_inputs=unresolved,
        created_at=created_at or utc_now(),
    )
