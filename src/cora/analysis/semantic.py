"""Deterministic, conservative semantic analysis of source observations."""

from __future__ import annotations

import json
import re
from enum import Enum
from typing import Any, Iterable, Mapping

from pydantic import BaseModel, ConfigDict, Field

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
from cora.core.models import SemanticEvidence, WorkloadIR
from cora.core.models import CloudWorkloadSnapshot

from .evidence import (
    EvidenceSource,
    EvidenceStatus,
    EvidenceStrength,
    SemanticEvidenceRecord,
    is_resolvable,
)


class SemanticProperty(str, Enum):
    DECOMPOSITION_KIND = "decomposition.kind"
    CARDINALITY_KNOWN = "decomposition.cardinality_known"
    OBSERVED_CARDINALITY = "decomposition.observed_cardinality"
    DEPENDENCY_TYPE = "dependency.type"
    COORDINATION_TYPE = "coordination.type"
    COORDINATION_BACKEND = "coordination.backend"
    SYNCHRONIZATION_TYPE = "synchronization.type"
    DATA_DISTRIBUTION = "data_distribution.kind"
    MODEL_DISTRIBUTION = "model_distribution.kind"
    INDEPENDENT_PARTITIONABILITY = "requirements.independent_partitionability"
    REQUIRES_RANK_TOPOLOGY = "requirements.rank_topology"
    REQUIRES_COORDINATED_STARTUP = "requirements.coordinated_startup"
    REQUIRES_COLLECTIVE_COMMUNICATION = "requirements.collective_communication"
    SEMANTIC_CLASS = "workload.semantic_class"


class AnalysisStatus(str, Enum):
    COMPLETE = "COMPLETE"
    PARTIAL = "PARTIAL"
    CONFLICTING = "CONFLICTING"


class SemanticAnalysisResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    analysis_version: str = "cora.semantic-analysis/v1"
    snapshot_id: str = Field(min_length=1)
    status: AnalysisStatus
    semantic_class: str = "UNRESOLVED"
    evidence: tuple[SemanticEvidenceRecord, ...] = ()
    unresolved_properties: tuple[str, ...] = ()
    conflicting_properties: tuple[str, ...] = ()
    observed_cardinality: int | None = Field(default=None, ge=0)
    workload_ir: WorkloadIR | None = None
    notes: tuple[str, ...] = ()


_REQUIRED_IR_PROPERTIES = (
    SemanticProperty.DECOMPOSITION_KIND,
    SemanticProperty.CARDINALITY_KNOWN,
    SemanticProperty.DEPENDENCY_TYPE,
    SemanticProperty.COORDINATION_TYPE,
    SemanticProperty.SYNCHRONIZATION_TYPE,
    SemanticProperty.DATA_DISTRIBUTION,
    SemanticProperty.MODEL_DISTRIBUTION,
    SemanticProperty.INDEPENDENT_PARTITIONABILITY,
    SemanticProperty.REQUIRES_RANK_TOPOLOGY,
    SemanticProperty.REQUIRES_COORDINATED_STARTUP,
    SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION,
)


def analyze_snapshot(snapshot: CloudWorkloadSnapshot) -> SemanticAnalysisResult:
    """Analyze only normalized source facts; no contract files are consulted."""

    facts = _facts(snapshot)
    if facts is None:
        return _result(
            snapshot,
            [],
            notes=("Kubernetes source facts were not present in the snapshot.",),
        )

    controller = facts.get("controller", {})
    kind = str(controller.get("kind", ""))
    containers = list(controller.get("containers", []))
    environment = _merge_environment(containers)
    commands = _merge_strings(containers, "command")
    arguments = _merge_strings(containers, "args")
    all_text = " ".join(commands + arguments).lower()
    pods = list(facts.get("pods", []))
    services = list(facts.get("services", []))
    ordinals = sorted(
        int(item["ordinal"])
        for item in pods
        if item.get("ordinal") is not None
    )
    world_size = _integer(environment.get("WORLD_SIZE"))
    rank_signal = "RANK" in environment or bool(re.search(r"\brank\s*=", all_text))
    rendezvous_signal = "MASTER_ADDR" in environment and "MASTER_PORT" in environment
    backend = environment.get("TORCH_DISTRIBUTED_BACKEND") or environment.get("BACKEND")
    launcher_signal = any(
        token in all_text
        for token in ("torch.distributed", "torchrun", "mpirun", "mpiexec", "distributeddata")
    )
    collective_signal = bool(backend or launcher_signal)
    rank_topology = bool(
        world_size is not None
        and world_size > 1
        and rank_signal
        and (
            (kind == "StatefulSet" and ordinals == list(range(world_size)))
            or rendezvous_signal
            or launcher_signal
        )
    )
    headless_service = any(
        item.get("cluster_ip") is None and item.get("publish_not_ready_addresses")
        for item in services
    )
    parallel_start = controller.get("pod_management_policy") == "Parallel"

    records: list[SemanticEvidenceRecord] = []
    if rank_topology:
        records.extend(
            [
                _record(
                    SemanticProperty.DECOMPOSITION_KIND,
                    DecompositionKind.RANK_TOPOLOGY.value,
                    "StatefulSet ordinals or rendezvous evidence match the observed world size.",
                    EvidenceStrength.DIRECT,
                    EvidenceStatus.OBSERVED,
                    _sources("controller/pods", "rank topology", facts),
                ),
                _record(
                    SemanticProperty.REQUIRES_RANK_TOPOLOGY,
                    True,
                    "World size, rank identity, and coordinated rendezvous are source-visible.",
                    EvidenceStrength.STRONG,
                    EvidenceStatus.INFERRED,
                    _sources("container environment", "rank topology", facts),
                ),
            ]
        )
        if world_size is not None:
            records.append(
                _record(
                    SemanticProperty.CARDINALITY_KNOWN,
                    True,
                    "WORLD_SIZE is explicitly present in the source environment.",
                    EvidenceStrength.DIRECT,
                    EvidenceStatus.OBSERVED,
                    _sources("container environment", "WORLD_SIZE", facts),
                )
            )
            records.append(
                _record(
                    SemanticProperty.OBSERVED_CARDINALITY,
                    world_size,
                    "The source explicitly exposes the rank world size.",
                    EvidenceStrength.DIRECT,
                    EvidenceStatus.OBSERVED,
                    _sources("container environment", "WORLD_SIZE", facts),
                )
            )
    else:
        records.append(
            _unresolved(
                SemanticProperty.REQUIRES_RANK_TOPOLOGY,
                "No complete rank identity and rendezvous topology was observed.",
            )
        )
        records.append(
            _unresolved(
                SemanticProperty.DECOMPOSITION_KIND,
                "Controller type or replica count alone does not establish decomposition semantics.",
            )
        )
        records.append(_unresolved(SemanticProperty.CARDINALITY_KNOWN, "No semantic cardinality rule was observed."))

    if rank_topology and rendezvous_signal and (headless_service or parallel_start):
        records.append(
            _record(
                SemanticProperty.REQUIRES_COORDINATED_STARTUP,
                True,
                "Rendezvous configuration is paired with a source-visible coordinated pod topology.",
                EvidenceStrength.STRONG,
                EvidenceStatus.INFERRED,
                _sources("service/controller", "coordinated startup", facts),
            )
        )
    else:
        records.append(
            _unresolved(
                SemanticProperty.REQUIRES_COORDINATED_STARTUP,
                "A replica count or controller type alone does not prove coordinated startup.",
            )
        )

    if rank_topology and collective_signal:
        records.extend(
            [
                _record(
                    SemanticProperty.COORDINATION_TYPE,
                    CoordinationType.COLLECTIVE.value,
                    "A distributed runtime signal is paired with a complete rank topology.",
                    EvidenceStrength.DIRECT,
                    EvidenceStatus.INFERRED,
                    _sources("container environment/command", "collective runtime", facts),
                ),
                _record(
                    SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION,
                    True,
                    "Backend or distributed launcher evidence requires coordinated communication.",
                    EvidenceStrength.DIRECT,
                    EvidenceStatus.INFERRED,
                    _sources("container environment/command", "collective runtime", facts),
                ),
                _record(
                    SemanticProperty.DEPENDENCY_TYPE,
                    DependencyType.DEPENDENT.value,
                    "Required collective participants are mutually dependent.",
                    EvidenceStrength.STRONG,
                    EvidenceStatus.INFERRED,
                    _sources("container environment/command", "collective runtime", facts),
                ),
                _record(
                    SemanticProperty.INDEPENDENT_PARTITIONABILITY,
                    False,
                    "A coordinated collective run cannot be split into independent scheduler units.",
                    EvidenceStrength.STRONG,
                    EvidenceStatus.INFERRED,
                    _sources("container environment/command", "collective runtime", facts),
                ),
            ]
        )
        if backend:
            records.append(
                _record(
                    SemanticProperty.COORDINATION_BACKEND,
                    str(backend).upper(),
                    "The collective backend is explicitly present in source environment metadata.",
                    EvidenceStrength.DIRECT,
                    EvidenceStatus.OBSERVED,
                    _sources("container environment", "backend", facts),
                )
            )
    else:
        for prop, reason in (
            (SemanticProperty.COORDINATION_TYPE, "No collective runtime evidence was paired with rank topology."),
            (SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION, "Replica count alone does not prove collective communication."),
            (SemanticProperty.DEPENDENCY_TYPE, "No source evidence establishes cross-rank dependency."),
            (SemanticProperty.INDEPENDENT_PARTITIONABILITY, "No source evidence establishes independent item semantics."),
        ):
            records.append(_unresolved(prop, reason))

    synchronization = _enum_environment(environment, "SYNCHRONIZATION", "SYNC_MODE")
    if synchronization in {"STEP_SYNCHRONIZED", "STEP-SYNCHRONIZED"}:
        records.append(
            _record(
                SemanticProperty.SYNCHRONIZATION_TYPE,
                SynchronizationType.STEP_SYNCHRONIZED.value,
                "The source explicitly declares step synchronization.",
                EvidenceStrength.DIRECT,
                EvidenceStatus.OBSERVED,
                _sources("container environment", "synchronization", facts),
            )
        )
    else:
        records.append(_unresolved(SemanticProperty.SYNCHRONIZATION_TYPE, "Step synchronization was not source-visible."))

    data_distribution = _enum_environment(environment, "DATA_DISTRIBUTION", "DATA_SAMPLER")
    if data_distribution in {"DISTRIBUTED_SAMPLER", "DISTRIBUTEDSAMPLER"}:
        records.append(
            _record(
                SemanticProperty.DATA_DISTRIBUTION,
                DataDistributionKind.DISTRIBUTED_SAMPLER.value,
                "The source explicitly identifies a rank-aware distributed sampler.",
                EvidenceStrength.DIRECT,
                EvidenceStatus.OBSERVED,
                _sources("container environment", "data distribution", facts),
            )
        )
    else:
        records.append(_unresolved(SemanticProperty.DATA_DISTRIBUTION, "Data partitioning semantics were not source-visible."))

    model_distribution = _enum_environment(environment, "MODEL_DISTRIBUTION")
    if model_distribution in {"REPLICATED_DISTRIBUTED_MODEL", "DDP", "DISTRIBUTEDDATAPARALLEL"}:
        records.append(
            _record(
                SemanticProperty.MODEL_DISTRIBUTION,
                ModelDistributionKind.REPLICATED_DISTRIBUTED_MODEL.value,
                "The source explicitly identifies replicated distributed model execution.",
                EvidenceStrength.DIRECT,
                EvidenceStatus.OBSERVED,
                _sources("container environment", "model distribution", facts),
            )
        )
    else:
        records.append(_unresolved(SemanticProperty.MODEL_DISTRIBUTION, "Model distribution semantics were not source-visible."))

    return _result(snapshot, records, observed_cardinality=world_size)


def analyze_snapshots(snapshots: Iterable[CloudWorkloadSnapshot]) -> tuple[SemanticAnalysisResult, ...]:
    """Analyze source snapshots and use source-only variant evidence for cardinality."""

    values = tuple(snapshots)
    results = [analyze_snapshot(snapshot) for snapshot in values]
    counts = [_input_count(snapshot) for snapshot in values]
    signatures = {_program_signature(snapshot) for snapshot in values}
    if len(values) >= 2 and len(signatures) == 1 and len({count for count in counts if count is not None}) >= 2:
        for index, (result, count) in enumerate(zip(results, counts)):
            if count is None:
                continue
            source = EvidenceSource(
                source_type="cross-source-configuration",
                path="normalized workload variants",
                detail="same observed program signature accepted a different bounded input cardinality",
            )
            additions = (
                _record(
                    SemanticProperty.DECOMPOSITION_KIND,
                    DecompositionKind.DYNAMIC_ITEMS.value,
                    "Equivalent source configurations expose different runtime item counts.",
                    EvidenceStrength.STRONG,
                    EvidenceStatus.INFERRED,
                    (source,),
                ),
                _record(
                    SemanticProperty.CARDINALITY_KNOWN,
                    False,
                    "Runtime cardinality is flexible across equivalent source configurations.",
                    EvidenceStrength.STRONG,
                    EvidenceStatus.INFERRED,
                    (source,),
                ),
                _record(
                    SemanticProperty.OBSERVED_CARDINALITY,
                    count,
                    "This particular source configuration contains the observed item count.",
                    EvidenceStrength.DIRECT,
                    EvidenceStatus.OBSERVED,
                    (_source_for_snapshot(values[index], "input cardinality"),),
                ),
            )
            retained = tuple(
                record
                for record in result.evidence
                if record.property not in {
                    SemanticProperty.DECOMPOSITION_KIND.value,
                    SemanticProperty.CARDINALITY_KNOWN.value,
                    SemanticProperty.OBSERVED_CARDINALITY.value,
                }
            )
            results[index] = _result(values[index], retained + additions, observed_cardinality=count)
    return tuple(results)


def _result(
    snapshot: CloudWorkloadSnapshot,
    records: Iterable[SemanticEvidenceRecord],
    *,
    observed_cardinality: int | None = None,
    notes: tuple[str, ...] = (),
) -> SemanticAnalysisResult:
    records_tuple = tuple(records)
    grouped: dict[str, list[SemanticEvidenceRecord]] = {}
    for record in records_tuple:
        grouped.setdefault(record.property, []).append(record)
    unresolved = sorted(
        property_name
        for property_name, property_records in grouped.items()
        if not any(is_resolvable(record) for record in property_records)
    )
    conflicts = sorted(
        property_name
        for property_name, property_records in grouped.items()
        if len({json.dumps(record.inferred_value, sort_keys=True) for record in property_records if record.inferred_value is not None}) > 1
    )
    values = {
        property_name: next(
            (record.inferred_value for record in property_records if is_resolvable(record)),
            None,
        )
        for property_name, property_records in grouped.items()
    }
    semantic_class = _summary_class(values)
    workload_ir = _workload_ir(snapshot, values, grouped, semantic_class)
    if conflicts:
        status = AnalysisStatus.CONFLICTING
    elif workload_ir is not None:
        status = AnalysisStatus.COMPLETE
    else:
        status = AnalysisStatus.PARTIAL
    return SemanticAnalysisResult(
        snapshot_id=snapshot.snapshot_id,
        status=status,
        semantic_class=semantic_class,
        evidence=records_tuple,
        unresolved_properties=tuple(unresolved),
        conflicting_properties=tuple(conflicts),
        observed_cardinality=observed_cardinality,
        workload_ir=workload_ir,
        notes=notes,
    )


def _workload_ir(
    snapshot: CloudWorkloadSnapshot,
    values: Mapping[str, Any],
    grouped: Mapping[str, list[SemanticEvidenceRecord]],
    semantic_class: str,
) -> WorkloadIR | None:
    if any(
        not any(is_resolvable(record) for record in grouped.get(property_name.value, []))
        for property_name in _REQUIRED_IR_PROPERTIES
    ):
        return None
    decomposition = DecompositionKind(values[SemanticProperty.DECOMPOSITION_KIND.value])
    dependency = DependencyType(values[SemanticProperty.DEPENDENCY_TYPE.value])
    coordination = CoordinationType(values[SemanticProperty.COORDINATION_TYPE.value])
    synchronization = SynchronizationType(values[SemanticProperty.SYNCHRONIZATION_TYPE.value])
    data_distribution = DataDistributionKind(values[SemanticProperty.DATA_DISTRIBUTION.value])
    model_distribution = ModelDistributionKind(values[SemanticProperty.MODEL_DISTRIBUTION.value])
    cardinality = values.get(SemanticProperty.OBSERVED_CARDINALITY.value)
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
    evidence = tuple(
        SemanticEvidence(
            dimension=record.property,
            value=str(record.inferred_value),
            source=record.evidence_sources[0].path if record.evidence_sources else "source observation",
            confidence=record.confidence,
        )
        for record in (
            item
            for property_records in grouped.values()
            for item in property_records
            if is_resolvable(item)
        )
    )
    return WorkloadIR(
        workload_id=snapshot.snapshot_id,
        semantic_class=semantic_class,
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
        coordination_backend=values.get(SemanticProperty.COORDINATION_BACKEND.value),
        synchronization=synchronization,
        data_distribution=data_distribution,
        model_distribution=model_distribution,
        independent_partitionability=values[SemanticProperty.INDEPENDENT_PARTITIONABILITY.value],
        requires_rank_topology=values[SemanticProperty.REQUIRES_RANK_TOPOLOGY.value],
        requires_coordinated_startup=values[SemanticProperty.REQUIRES_COORDINATED_STARTUP.value],
        requires_collective_communication=values[SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION.value],
        completion_semantics=completion,
        failure_semantics=failure,
        parallelism_descriptor=_parallelism_from_values(decomposition, values),
        semantic_evidence=evidence,
    )


def _parallelism_from_values(decomposition: DecompositionKind, values: Mapping[str, Any]):
    from cora.core.models import ParallelismDescriptor

    return ParallelismDescriptor(
        decomposition_kind=decomposition,
        cardinality_known=values[SemanticProperty.CARDINALITY_KNOWN.value],
        fixture_or_observed_cardinality=values.get(SemanticProperty.OBSERVED_CARDINALITY.value),
        rank_topology_required=values[SemanticProperty.REQUIRES_RANK_TOPOLOGY.value],
        coordinated_startup_required=values[SemanticProperty.REQUIRES_COORDINATED_STARTUP.value],
        collective_communication_required=values[SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION.value],
        coordination_type=CoordinationType(values[SemanticProperty.COORDINATION_TYPE.value]),
        synchronization_type=SynchronizationType(values[SemanticProperty.SYNCHRONIZATION_TYPE.value]),
    )


def _summary_class(values: Mapping[str, Any]) -> str:
    decomposition = values.get(SemanticProperty.DECOMPOSITION_KIND.value)
    dependency = values.get(SemanticProperty.DEPENDENCY_TYPE.value)
    coordination = values.get(SemanticProperty.COORDINATION_TYPE.value)
    independent = values.get(SemanticProperty.INDEPENDENT_PARTITIONABILITY.value)
    if decomposition == DecompositionKind.FIXED_PARTITIONS.value and dependency == DependencyType.INDEPENDENT.value and coordination == CoordinationType.NONE.value and independent is True:
        return "FIXED_INDEPENDENT"
    if decomposition == DecompositionKind.DYNAMIC_ITEMS.value and dependency == DependencyType.INDEPENDENT.value and coordination == CoordinationType.NONE.value and independent is True:
        return "DYNAMIC_INDEPENDENT"
    if decomposition == DecompositionKind.RANK_TOPOLOGY.value and dependency == DependencyType.DEPENDENT.value and coordination == CoordinationType.COLLECTIVE.value and independent is False:
        return "STATIC_COLLECTIVE"
    return "UNRESOLVED"


def _facts(snapshot: CloudWorkloadSnapshot) -> dict[str, Any] | None:
    payload = snapshot.source_metadata.get("kubernetes_facts")
    if payload is None:
        return None
    try:
        value = json.loads(payload)
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, dict) else None


def _merge_environment(containers: list[Mapping[str, Any]]) -> dict[str, str]:
    result: dict[str, str] = {}
    for container in containers:
        for key, value in dict(container.get("environment", {})).items():
            result.setdefault(str(key), str(value))
    return result


def _merge_strings(containers: list[Mapping[str, Any]], field: str) -> tuple[str, ...]:
    return tuple(str(value) for container in containers for value in container.get(field, ()) or ())


def _enum_environment(environment: Mapping[str, str], *keys: str) -> str | None:
    for key in keys:
        if key in environment:
            return environment[key].upper().replace("-", "_")
    return None


def _integer(value: str | None) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _record(property_name: SemanticProperty, value: Any, reason: str, strength: EvidenceStrength, status: EvidenceStatus, sources: tuple[EvidenceSource, ...]) -> SemanticEvidenceRecord:
    return SemanticEvidenceRecord(
        property=property_name.value,
        inferred_value=value,
        reason=reason,
        strength=strength,
        status=status,
        evidence_sources=sources,
    )


def _unresolved(property_name: SemanticProperty, reason: str) -> SemanticEvidenceRecord:
    return _record(property_name, None, reason, EvidenceStrength.WEAK, EvidenceStatus.UNRESOLVED, ())


def _sources(path: str, detail: str, facts: Mapping[str, Any]) -> tuple[EvidenceSource, ...]:
    provenance = facts.get("provenance", [])
    digest = provenance[0].get("object_digest") if provenance else None
    return (EvidenceSource(source_type="kubernetes", path=path, detail=detail, object_digest=digest),)


def _source_for_snapshot(snapshot: CloudWorkloadSnapshot, detail: str) -> EvidenceSource:
    return EvidenceSource(source_type="kubernetes", path=snapshot.snapshot_id, detail=detail)


def _input_count(snapshot: CloudWorkloadSnapshot) -> int | None:
    facts = _facts(snapshot)
    if facts is None:
        return None
    count = 0
    found = False
    for config_map in facts.get("config_maps", []):
        for content in config_map.get("bounded_content", {}).values():
            lines = [line for line in content.splitlines() if line.strip()]
            parsed = 0
            for line in lines:
                try:
                    value = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(value, dict) and "id" in value:
                    parsed += 1
            if parsed:
                count += parsed
                found = True
    return count if found else None


def _program_signature(snapshot: CloudWorkloadSnapshot) -> tuple[Any, ...]:
    normalized_args = tuple(_normalize_argument_string(value) for value in snapshot.arguments)
    return (snapshot.container_images, snapshot.commands, normalized_args)


def _normalize_argument_string(value: str) -> str:
    normalized = re.sub(r"/input/\S+", "<input-path>", value)
    normalized = re.sub(r"/workspace/\S+", "<workspace-path>", normalized)
    normalized = re.sub(r"(--batch-size\s+)\S+", r"\1<batch-size>", normalized)
    return normalized
