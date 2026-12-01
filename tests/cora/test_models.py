from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from cora.core import (
    ArtifactDescriptor,
    ArtifactClass,
    CloudWorkloadSnapshot,
    DependencyType,
    DecompositionKind,
    ParallelismDescriptor,
    WorkloadIR,
)
from cora.core.enums import CoordinationType, DataDistributionKind, ModelDistributionKind, SynchronizationType


def test_typed_models_construct_and_critical_models_are_immutable(candidate):
    assert candidate.scheduler_units == 1
    with pytest.raises(ValidationError):
        candidate.scheduler_units = 2


def test_naive_governance_timestamp_is_rejected_and_aware_timestamp_is_utc():
    with pytest.raises(ValidationError):
        CloudWorkloadSnapshot(
            snapshot_id="snapshot",
            source_platform="source",
            source_adapter="adapter",
            captured_at=datetime(2026, 10, 26, 12, 0),
            workload_identity="workload",
        )

    snapshot = CloudWorkloadSnapshot(
        snapshot_id="snapshot",
        source_platform="source",
        source_adapter="adapter",
        captured_at=datetime(2026, 10, 26, 13, 0, tzinfo=timezone.utc),
        workload_identity="workload",
    )
    assert snapshot.captured_at.tzinfo == timezone.utc


def test_enums_are_controlled_values():
    descriptor = ParallelismDescriptor(
        decomposition_kind=DecompositionKind.DYNAMIC_ITEMS,
        cardinality_known=False,
        rank_topology_required=False,
        coordinated_startup_required=False,
        collective_communication_required=False,
        coordination_type=CoordinationType.NONE,
        synchronization_type=SynchronizationType.NONE,
    )
    assert descriptor.decomposition_kind.value == "DYNAMIC_ITEMS"
    assert DependencyType.INDEPENDENT.value == "INDEPENDENT"


def test_artifact_descriptor_is_typed_and_immutable():
    artifact = ArtifactDescriptor(
        artifact_id="artifact",
        logical_name="model",
        artifact_class=ArtifactClass.PUBLIC_REPRODUCIBLE,
        uri_or_reference="registry://model@sha256:abc",
    )
    assert artifact.mutable is False
    with pytest.raises(ValidationError):
        artifact.mutable = True


def test_workload_ir_can_be_constructed_without_fixture_specific_logic():
    ir = WorkloadIR(
        workload_id="arbitrary-workload",
        semantic_class="ARBITRARY_SEMANTIC_CLASS",
        execution_class="ARBITRARY_EXECUTION_CLASS",
        decomposition=DecompositionKind.FIXED_PARTITIONS,
        dependency=DependencyType.INDEPENDENT,
        coordination=CoordinationType.NONE,
        synchronization=SynchronizationType.NONE,
        data_distribution=DataDistributionKind.STATIC_PARTITIONS,
        model_distribution=ModelDistributionKind.READ_ONLY_SHARED_MODEL,
        independent_partitionability=True,
        requires_rank_topology=False,
        requires_coordinated_startup=False,
        requires_collective_communication=False,
        completion_semantics="ALL_REQUIRED_UNITS",
        failure_semantics="INDEPENDENT_UNIT_FAILURE_ISOLATED",
        parallelism_descriptor=ParallelismDescriptor(
            decomposition_kind=DecompositionKind.FIXED_PARTITIONS,
            cardinality_known=True,
            fixture_or_observed_cardinality=3,
            rank_topology_required=False,
            coordinated_startup_required=False,
            collective_communication_required=False,
            coordination_type=CoordinationType.NONE,
            synchronization_type=SynchronizationType.NONE,
        ),
    )
    assert ir.workload_id == "arbitrary-workload"
    assert ir.semantic_class == "ARBITRARY_SEMANTIC_CLASS"
    assert ir.model_distribution is ModelDistributionKind.READ_ONLY_SHARED_MODEL
