"""Conservative, platform-neutral application semantic evidence.

This module deliberately does not identify workloads by fixture name. It
reconciles typed application-level claims and keeps platform observations
separate from claims that require application semantics.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
from pathlib import Path
from typing import Any, Iterable, Mapping

from pydantic import Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.enums import (
    CompletionSemantics,
    CoordinationType,
    DataDistributionKind,
    DecompositionKind,
    DependencyType,
    FailureSemantics,
    ModelDistributionKind,
    SynchronizationType,
)
from cora.core.models import FrozenModel, ParallelismDescriptor, WorkloadIR, require_sha256, require_utc


class SemanticEvidenceSource(str, Enum):
    APPLICATION_CONTRACT = "APPLICATION_CONTRACT"
    STATIC_SOURCE_ANALYSIS = "STATIC_SOURCE_ANALYSIS"
    RUNTIME_OBSERVATION = "RUNTIME_OBSERVATION"
    PLATFORM_OBSERVATION = "PLATFORM_OBSERVATION"
    OPERATOR_REVIEWED_ASSERTION = "OPERATOR_REVIEWED_ASSERTION"


class SemanticResolutionStatus(str, Enum):
    RESOLVED = "RESOLVED"
    UNRESOLVED = "UNRESOLVED"
    CONFLICT = "CONFLICT"


class SemanticSourceBinding(FrozenModel):
    source_paths: tuple[str, ...] = Field(min_length=1)
    source_revision: str = Field(min_length=1)
    source_hash: str = Field(min_length=64, max_length=64)
    contract_path: str = Field(min_length=1)
    contract_hash: str = Field(min_length=64, max_length=64)

    _sha256_source_hash = field_validator("source_hash")(require_sha256)
    _sha256_contract_hash = field_validator("contract_hash")(require_sha256)


class ApplicationSemanticEvidence(FrozenModel):
    evidence_id: str = Field(min_length=1)
    evidence_type: SemanticEvidenceSource
    source: str = Field(min_length=1)
    source_revision: str = Field(min_length=1)
    source_hash: str = Field(min_length=64, max_length=64)
    produced_at: datetime
    input_unit: str | None = None
    decomposition_model: str | None = None
    cross_item_dependency: str | None = None
    shared_mutable_state: str | None = None
    coordination_requirement: str | None = None
    synchronization_requirement: str | None = None
    collective_requirement: bool | None = None
    rank_requirement: str | None = None
    coordinated_startup_requirement: str | None = None
    independent_partitionability: bool | None = None
    result_composition: str | None = None
    ordering_requirement: str | None = None
    cardinality_semantics: str | None = None
    coordination_backend: str | None = None
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    limitations: tuple[str, ...] = ()

    _utc_produced_at = field_validator("produced_at")(require_utc)
    _sha256_source_hash = field_validator("source_hash")(require_sha256)


class ApplicationSemanticEvidenceBundle(FrozenModel):
    bundle_id: str = Field(min_length=1)
    evidence_model_version: str = "cora.application-semantic-evidence/v1"
    evidence: tuple[ApplicationSemanticEvidence, ...] = Field(min_length=1)
    source_binding: SemanticSourceBinding
    observed_cardinalities: tuple[int, ...] = ()
    limitations: tuple[str, ...] = ()
    excluded_inputs: tuple[str, ...] = ()
    produced_at: datetime

    _utc_produced_at = field_validator("produced_at")(require_utc)


class ApplicationSemanticDescriptor(FrozenModel):
    descriptor_version: str = "cora.application-semantic-descriptor/v1"
    decomposition: str | None = None
    cardinality_semantics: str | None = None
    observed_cardinalities: tuple[int, ...] = ()
    dependency: str | None = None
    coordination: str | None = None
    synchronization: str | None = None
    independent_partitionability: bool | None = None
    rank_requirement: str | None = None
    coordinated_startup_requirement: str | None = None
    collective_requirement: bool | None = None
    coordination_backend: str | None = None
    result_composition: str | None = None
    input_unit: str | None = None
    shared_mutable_state: str | None = None
    ordering_requirement: str | None = None
    evidence_refs: tuple[str, ...] = ()
    unresolved_fields: tuple[str, ...] = ()
    contradictions: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()
    semantic_class: str = "UNRESOLVED"
    resolution_status: SemanticResolutionStatus = SemanticResolutionStatus.UNRESOLVED


class SemanticEvidenceRevision(FrozenModel):
    """Reviewable governance description of semantic-evidence rules."""

    revision_id: str = Field(min_length=1)
    schema_version: str = "cora.semantic-evidence-revision/v1"
    evidence_model_version: str = "cora.application-semantic-evidence/v1"
    descriptor_version: str = "cora.application-semantic-descriptor/v1"
    resolution_rules: tuple[str, ...] = Field(min_length=1)
    source_binding_rules: tuple[str, ...] = Field(min_length=1)
    contradiction_rules: tuple[str, ...] = Field(min_length=1)
    staleness_rules: tuple[str, ...] = Field(min_length=1)
    anti_leakage_guarantees: tuple[str, ...] = Field(min_length=1)
    replay_results: dict[str, str] = Field(default_factory=dict)
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _sha256_canonical_hash = field_validator("canonical_hash")(require_sha256)


_FIELDS = (
    "input_unit",
    "decomposition_model",
    "cardinality_semantics",
    "cross_item_dependency",
    "shared_mutable_state",
    "coordination_requirement",
    "synchronization_requirement",
    "collective_requirement",
    "rank_requirement",
    "coordinated_startup_requirement",
    "independent_partitionability",
    "result_composition",
    "ordering_requirement",
    "coordination_backend",
)
_REQUIRED_FIELDS = (
    "decomposition_model",
    "cardinality_semantics",
    "cross_item_dependency",
    "coordination_requirement",
    "synchronization_requirement",
    "independent_partitionability",
    "rank_requirement",
    "coordinated_startup_requirement",
    "collective_requirement",
    "result_composition",
)
_APPLICATION_LEVEL_SOURCES = frozenset({
    SemanticEvidenceSource.APPLICATION_CONTRACT,
    SemanticEvidenceSource.STATIC_SOURCE_ANALYSIS,
})


def resolve_application_semantics(bundle: ApplicationSemanticEvidenceBundle) -> ApplicationSemanticDescriptor:
    """Merge evidence fail-closed, keeping runtime observations non-authoritative for independence."""

    resolved: dict[str, Any] = {}
    refs: set[str] = set()
    unresolved: set[str] = set()
    contradictions: set[str] = set()
    limitations = set(bundle.limitations)

    for field_name in _FIELDS:
        claims = [
            evidence
            for evidence in bundle.evidence
            if getattr(evidence, field_name) is not None
        ]
        if not claims:
            if field_name in _REQUIRED_FIELDS:
                unresolved.add(field_name)
            continue
        values = {json.dumps(getattr(item, field_name), sort_keys=True) for item in claims}
        if len(values) > 1:
            contradictions.add(field_name)
            unresolved.add(field_name)
            continue
        if field_name == "independent_partitionability" and not any(
            item.evidence_type in _APPLICATION_LEVEL_SOURCES for item in claims
        ):
            unresolved.add(field_name)
            limitations.add("runtime or platform observation cannot prove item independence")
            continue
        resolved[field_name] = getattr(claims[0], field_name)
        refs.update(item.evidence_id for item in claims)

    shared_state = str(resolved.get("shared_mutable_state", "")).upper()
    if resolved.get("independent_partitionability") is True and shared_state in {
        "PRESENT",
        "REQUIRED",
        "YES",
        "TRUE",
    }:
        contradictions.add("shared_mutable_state_conflicts_with_independence")
        unresolved.add("independent_partitionability")
    if resolved.get("independent_partitionability") is True:
        incompatible = {
            "cross_item_dependency": (resolved.get("cross_item_dependency"), "INDEPENDENT"),
            "coordination_requirement": (resolved.get("coordination_requirement"), "NONE"),
            "synchronization_requirement": (resolved.get("synchronization_requirement"), "NONE"),
            "rank_requirement": (resolved.get("rank_requirement"), "NOT_REQUIRED"),
            "coordinated_startup_requirement": (resolved.get("coordinated_startup_requirement"), "NOT_REQUIRED"),
            "collective_requirement": (resolved.get("collective_requirement"), False),
        }
        for field_name, (actual, expected) in incompatible.items():
            if actual is not None and actual != expected:
                contradictions.add(f"{field_name}_conflicts_with_independence")
                unresolved.add("independent_partitionability")

    for field_name in _REQUIRED_FIELDS:
        if field_name not in resolved:
            unresolved.add(field_name)

    semantic_class = _semantic_class(resolved)
    if contradictions:
        status = SemanticResolutionStatus.CONFLICT
    elif unresolved or semantic_class == "UNRESOLVED":
        status = SemanticResolutionStatus.UNRESOLVED
    else:
        status = SemanticResolutionStatus.RESOLVED
    return ApplicationSemanticDescriptor(
        decomposition=resolved.get("decomposition_model"),
        cardinality_semantics=resolved.get("cardinality_semantics"),
        observed_cardinalities=tuple(sorted(set(bundle.observed_cardinalities))),
        dependency=resolved.get("cross_item_dependency"),
        coordination=resolved.get("coordination_requirement"),
        synchronization=resolved.get("synchronization_requirement"),
        independent_partitionability=resolved.get("independent_partitionability"),
        rank_requirement=resolved.get("rank_requirement"),
        coordinated_startup_requirement=resolved.get("coordinated_startup_requirement"),
        collective_requirement=resolved.get("collective_requirement"),
        coordination_backend=resolved.get("coordination_backend"),
        result_composition=resolved.get("result_composition"),
        input_unit=resolved.get("input_unit"),
        shared_mutable_state=resolved.get("shared_mutable_state"),
        ordering_requirement=resolved.get("ordering_requirement"),
        evidence_refs=tuple(sorted(refs)),
        unresolved_fields=tuple(sorted(unresolved)),
        contradictions=tuple(sorted(contradictions)),
        limitations=tuple(sorted(limitations)),
        semantic_class=semantic_class,
        resolution_status=status,
    )


def descriptor_to_workload_ir(descriptor: ApplicationSemanticDescriptor, workload_id: str) -> WorkloadIR | None:
    """Convert a resolved descriptor into the existing generic WorkloadIR."""

    if descriptor.resolution_status is not SemanticResolutionStatus.RESOLVED:
        return None
    try:
        decomposition = DecompositionKind(str(descriptor.decomposition))
        dependency = DependencyType(str(descriptor.dependency))
        coordination = CoordinationType(str(descriptor.coordination))
        synchronization = SynchronizationType(str(descriptor.synchronization))
    except ValueError:
        return None
    rank_required = descriptor.rank_requirement == "REQUIRED"
    startup_required = descriptor.coordinated_startup_requirement == "REQUIRED"
    collective_required = descriptor.collective_requirement is True
    cardinality_known = str(descriptor.cardinality_semantics).upper() in {"STATIC_KNOWN", "KNOWN"}
    data_distribution = {
        DecompositionKind.FIXED_PARTITIONS: DataDistributionKind.STATIC_PARTITIONS,
        DecompositionKind.DYNAMIC_ITEMS: DataDistributionKind.DYNAMIC_ITEM_STREAM,
        DecompositionKind.RANK_TOPOLOGY: DataDistributionKind.DISTRIBUTED_SAMPLER,
    }[decomposition]
    model_distribution = (
        ModelDistributionKind.REPLICATED_DISTRIBUTED_MODEL
        if dependency is DependencyType.DEPENDENT
        else ModelDistributionKind.READ_ONLY_SHARED_MODEL
    )
    completion = (
        CompletionSemantics.COORDINATED_TRAINING_RUN
        if dependency is DependencyType.DEPENDENT
        else CompletionSemantics.ALL_RUNTIME_ITEMS
        if decomposition is DecompositionKind.DYNAMIC_ITEMS
        else CompletionSemantics.ALL_REQUIRED_UNITS
    )
    failure = (
        FailureSemantics.COORDINATED_RUN_INVALIDATED
        if dependency is DependencyType.DEPENDENT
        else FailureSemantics.INDEPENDENT_UNIT_FAILURE_ISOLATED
    )
    observed = descriptor.observed_cardinalities[0] if cardinality_known and len(descriptor.observed_cardinalities) == 1 else None
    return WorkloadIR(
        workload_id=workload_id,
        semantic_class=descriptor.semantic_class,
        execution_class=(
            "DISTRIBUTED_TRAINING"
            if coordination is CoordinationType.COLLECTIVE
            else "DYNAMIC_ITEM_PROCESSING"
            if decomposition is DecompositionKind.DYNAMIC_ITEMS
            else "INDEPENDENT_PARTITIONED"
        ),
        decomposition=decomposition,
        dependency=dependency,
        coordination=coordination,
        coordination_backend=descriptor.coordination_backend,
        synchronization=synchronization,
        data_distribution=data_distribution,
        model_distribution=model_distribution,
        independent_partitionability=descriptor.independent_partitionability is True,
        requires_rank_topology=rank_required,
        requires_coordinated_startup=startup_required,
        requires_collective_communication=collective_required,
        completion_semantics=completion,
        failure_semantics=failure,
        parallelism_descriptor=ParallelismDescriptor(
            decomposition_kind=decomposition,
            cardinality_known=cardinality_known,
            fixture_or_observed_cardinality=observed,
            rank_topology_required=rank_required,
            coordinated_startup_required=startup_required,
            collective_communication_required=collective_required,
            coordination_type=coordination,
            synchronization_type=synchronization,
        ),
    )


def descriptor_to_analysis_result(descriptor: ApplicationSemanticDescriptor, workload_id: str):
    """Produce the existing analysis result shape without consulting evaluation contracts."""

    from cora.analysis.evidence import EvidenceSource, EvidenceStatus, EvidenceStrength, SemanticEvidenceRecord
    from cora.analysis.semantic import AnalysisStatus, SemanticAnalysisResult, SemanticProperty

    ir = descriptor_to_workload_ir(descriptor, workload_id)
    property_values = {
        SemanticProperty.DECOMPOSITION_KIND.value: descriptor.decomposition,
        SemanticProperty.CARDINALITY_KNOWN.value: str(descriptor.cardinality_semantics).upper() in {"STATIC_KNOWN", "KNOWN"},
        SemanticProperty.DEPENDENCY_TYPE.value: descriptor.dependency,
        SemanticProperty.COORDINATION_TYPE.value: descriptor.coordination,
        SemanticProperty.SYNCHRONIZATION_TYPE.value: descriptor.synchronization,
        SemanticProperty.INDEPENDENT_PARTITIONABILITY.value: descriptor.independent_partitionability,
        SemanticProperty.REQUIRES_RANK_TOPOLOGY.value: descriptor.rank_requirement == "REQUIRED",
        SemanticProperty.REQUIRES_COORDINATED_STARTUP.value: descriptor.coordinated_startup_requirement == "REQUIRED",
        SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION.value: descriptor.collective_requirement,
    }
    records = tuple(
        SemanticEvidenceRecord(
            property=property_name,
            inferred_value=value,
            evidence_sources=(EvidenceSource(source_type="APPLICATION_SEMANTIC_EVIDENCE", path=ref, detail="resolved application semantic claim"),),
            reason="resolved from reconciled application semantic evidence",
            strength=EvidenceStrength.STRONG,
            status=EvidenceStatus.INFERRED,
        )
        for property_name, value in property_values.items()
        for ref in (descriptor.evidence_refs[:1] or ("application-semantic-evidence",))
        if value is not None
    )
    return SemanticAnalysisResult(
        snapshot_id=workload_id,
        status=AnalysisStatus.COMPLETE if ir is not None else AnalysisStatus.PARTIAL,
        semantic_class=descriptor.semantic_class,
        evidence=records,
        unresolved_properties=descriptor.unresolved_fields,
        conflicting_properties=descriptor.contradictions,
        observed_cardinality=None,
        workload_ir=ir,
        notes=descriptor.limitations,
    )


def build_source_binding(root: Path, source_paths: Iterable[str], contract_path: str, source_revision: str) -> SemanticSourceBinding:
    paths = tuple(sorted(set(source_paths)))
    file_hashes = {
        path: hashlib.sha256((root / path).read_bytes()).hexdigest()
        for path in paths
    }
    source_hash = sha256_digest({"files": file_hashes})
    contract_hash = sha256_digest(json.loads((root / contract_path).read_text(encoding="utf-8")))
    return SemanticSourceBinding(
        source_paths=paths,
        source_revision=source_revision,
        source_hash=source_hash,
        contract_path=contract_path,
        contract_hash=contract_hash,
    )


def source_binding_is_fresh(binding: SemanticSourceBinding, root: Path, current_revision: str) -> bool:
    current = build_source_binding(root, binding.source_paths, binding.contract_path, current_revision)
    return current.source_revision == binding.source_revision and current.source_hash == binding.source_hash and current.contract_hash == binding.contract_hash


def semantic_evidence_revision_hash(revision: SemanticEvidenceRevision) -> str:
    return sha256_digest(revision.model_dump(mode="python", exclude={"canonical_hash"}))


def _semantic_class(values: Mapping[str, Any]) -> str:
    decomposition = values.get("decomposition_model")
    dependency = values.get("cross_item_dependency")
    coordination = values.get("coordination_requirement")
    independent = values.get("independent_partitionability")
    if decomposition == DecompositionKind.FIXED_PARTITIONS.value and dependency == DependencyType.INDEPENDENT.value and coordination == CoordinationType.NONE.value and independent is True:
        return "FIXED_INDEPENDENT"
    if decomposition == DecompositionKind.DYNAMIC_ITEMS.value and dependency == DependencyType.INDEPENDENT.value and coordination == CoordinationType.NONE.value and independent is True:
        return "DYNAMIC_INDEPENDENT"
    if decomposition == DecompositionKind.RANK_TOPOLOGY.value and dependency == DependencyType.DEPENDENT.value and coordination == CoordinationType.COLLECTIVE.value and independent is False:
        return "STATIC_COLLECTIVE"
    return "UNRESOLVED"
