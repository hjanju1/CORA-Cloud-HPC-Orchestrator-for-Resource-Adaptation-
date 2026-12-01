"""Semantic logical-work plans, deliberately without scheduler topology."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from cora.analysis.semantic import SemanticAnalysisResult
from cora.core.enums import CoordinationType, DecompositionKind, DependencyType
from cora.core.models import SemanticEvidence

from .requirements import resolved_semantic_values


class PartitionPlanMode(str, Enum):
    INDEPENDENT_UNITS = "INDEPENDENT_UNITS"
    COORDINATED_GROUP = "COORDINATED_GROUP"
    DYNAMIC_UNRESOLVED = "DYNAMIC_UNRESOLVED"
    UNRESOLVED = "UNRESOLVED"


class LogicalWorkUnit(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    unit_id: str = Field(min_length=1)
    logical_index: int | None = Field(default=None, ge=0)
    input_reference: str | None = None
    dependencies: tuple[str, ...] = ()
    metadata: dict[str, str] = Field(default_factory=dict)


class CoordinatedWorkGroup(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    group_id: str = Field(min_length=1)
    member_count: int = Field(ge=1)
    rank_topology_required: bool
    coordinated_startup_required: bool
    collective_communication_required: bool
    coordination_backend: str | None = None
    member_identity_semantics: str = Field(min_length=1)


class WorkPartitionPlan(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    mode: PartitionPlanMode
    decomposition_kind: DecompositionKind | None = None
    cardinality_known: bool | None = None
    observed_or_fixture_cardinality: int | None = Field(default=None, ge=0)
    logical_units: tuple[LogicalWorkUnit, ...] = ()
    coordinated_groups: tuple[CoordinatedWorkGroup, ...] = ()
    dependency: DependencyType | None = None
    coordination: CoordinationType | None = None
    independent_partitionability: bool | None = None
    requires_rank_topology: bool | None = None
    requires_coordinated_startup: bool | None = None
    requires_collective_communication: bool | None = None
    source_semantic_evidence: tuple[SemanticEvidence, ...] = ()
    blocking_reasons: tuple[str, ...] = ()
    created_at: datetime
    planner_version: str = "cora.work-partition/v1"


def plan_work_partitions(
    result: SemanticAnalysisResult,
    *,
    created_at: datetime | None = None,
) -> WorkPartitionPlan:
    values = resolved_semantic_values(result)
    decomposition = _enum_or_none(DecompositionKind, values.get("decomposition.kind"))
    dependency = _enum_or_none(DependencyType, values.get("dependency.type"))
    coordination = _enum_or_none(CoordinationType, values.get("coordination.type"))
    independent = values.get("requirements.independent_partitionability")
    cardinality_known = _bool_or_none(values.get("decomposition.cardinality_known"))
    cardinality = result.observed_cardinality or values.get("decomposition.observed_cardinality")
    rank_topology = _bool_or_none(values.get("requirements.rank_topology"))
    coordinated_startup = _bool_or_none(values.get("requirements.coordinated_startup"))
    collective = _bool_or_none(values.get("requirements.collective_communication"))
    backend = values.get("coordination.backend")
    evidence = _evidence(result)

    if independent is True and dependency is DependencyType.INDEPENDENT:
        units = _independent_units(decomposition, cardinality_known, cardinality)
        return WorkPartitionPlan(
            plan_id=f"partition-{result.snapshot_id}",
            workload_id=result.snapshot_id,
            mode=PartitionPlanMode.INDEPENDENT_UNITS,
            decomposition_kind=decomposition,
            cardinality_known=cardinality_known,
            observed_or_fixture_cardinality=cardinality,
            logical_units=units,
            dependency=dependency,
            coordination=coordination,
            independent_partitionability=independent,
            requires_rank_topology=rank_topology,
            requires_coordinated_startup=coordinated_startup,
            requires_collective_communication=collective,
            source_semantic_evidence=evidence,
            created_at=created_at or datetime.now(timezone.utc),
        )

    if (
        independent is False
        and dependency is DependencyType.DEPENDENT
        and coordination is CoordinationType.COLLECTIVE
        and decomposition is DecompositionKind.RANK_TOPOLOGY
        and cardinality is not None
    ):
        group = CoordinatedWorkGroup(
            group_id=f"group-{result.snapshot_id}",
            member_count=int(cardinality),
            rank_topology_required=rank_topology is True,
            coordinated_startup_required=coordinated_startup is True,
            collective_communication_required=collective is True,
            coordination_backend=str(backend) if backend is not None else None,
            member_identity_semantics="rank topology members are one coordinated semantic group",
        )
        return WorkPartitionPlan(
            plan_id=f"partition-{result.snapshot_id}",
            workload_id=result.snapshot_id,
            mode=PartitionPlanMode.COORDINATED_GROUP,
            decomposition_kind=decomposition,
            cardinality_known=cardinality_known,
            observed_or_fixture_cardinality=int(cardinality),
            coordinated_groups=(group,),
            dependency=dependency,
            coordination=coordination,
            independent_partitionability=independent,
            requires_rank_topology=rank_topology,
            requires_coordinated_startup=coordinated_startup,
            requires_collective_communication=collective,
            source_semantic_evidence=evidence,
            created_at=created_at or datetime.now(timezone.utc),
        )

    reasons: list[str] = []
    if decomposition is DecompositionKind.DYNAMIC_ITEMS:
        mode = PartitionPlanMode.DYNAMIC_UNRESOLVED
    else:
        mode = PartitionPlanMode.UNRESOLVED
    if independent is None:
        reasons.append("independent_partitionability_not_resolved")
    if dependency is None:
        reasons.append("dependency_not_resolved")
    if coordination is None:
        reasons.append("coordination_not_resolved")
    if not reasons:
        reasons.append("semantic_dimensions_insufficient_for_safe_partition_plan")
    return WorkPartitionPlan(
        plan_id=f"partition-{result.snapshot_id}",
        workload_id=result.snapshot_id,
        mode=mode,
        decomposition_kind=decomposition,
        cardinality_known=cardinality_known,
        observed_or_fixture_cardinality=cardinality,
        dependency=dependency,
        coordination=coordination,
        independent_partitionability=independent,
        requires_rank_topology=rank_topology,
        requires_coordinated_startup=coordinated_startup,
        requires_collective_communication=collective,
        source_semantic_evidence=evidence,
        blocking_reasons=tuple(sorted(reasons)),
        created_at=created_at or datetime.now(timezone.utc),
    )


def _independent_units(
    decomposition: DecompositionKind | None,
    cardinality_known: bool | None,
    cardinality: Any,
) -> tuple[LogicalWorkUnit, ...]:
    if decomposition is DecompositionKind.FIXED_PARTITIONS and cardinality_known is True and isinstance(cardinality, int):
        return tuple(
            LogicalWorkUnit(unit_id=f"unit-{index:06d}", logical_index=index)
            for index in range(cardinality)
        )
    return ()


def _evidence(result: SemanticAnalysisResult) -> tuple[SemanticEvidence, ...]:
    return tuple(
        SemanticEvidence(
            dimension=record.property,
            value=str(record.inferred_value),
            source=record.evidence_sources[0].path if record.evidence_sources else "semantic-analysis",
            confidence=record.confidence,
        )
        for record in result.evidence
        if record.status.value in {"OBSERVED", "INFERRED"}
        and record.strength.value in {"DIRECT", "STRONG"}
        and record.inferred_value is not None
    )


def _enum_or_none(enum_type: type[Enum], value: Any):
    try:
        return enum_type(value) if value is not None else None
    except ValueError:
        return None


def _bool_or_none(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None
