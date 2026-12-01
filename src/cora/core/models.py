"""Immutable typed CORA foundation models."""

from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any, Mapping

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.version import BLUEPRINT_VERSION, CORE_MODEL_VERSION

from .enums import (
    ApprovalDecision,
    ArtifactAction,
    ArtifactClass,
    ApplicationParallelismKind,
    CandidateFamily,
    CompletionSemantics,
    CoordinationType,
    DataDistributionKind,
    DecompositionKind,
    DependencyType,
    ExecutionMode,
    ExecutionState,
    FailureSemantics,
    FeasibilityStatus,
    FeasibilityIssueKind,
    IssueSeverity,
    ModelDistributionKind,
    SchedulerParallelismKind,
    SynchronizationType,
    VerificationStatus,
)


def require_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("governance timestamps must be timezone-aware")
    return value.astimezone(timezone.utc)


def require_sha256(value: str | None) -> str | None:
    if value is None:
        return None
    if re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError("SHA-256 values must be lowercase hexadecimal strings")
    return value


class FrozenModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", validate_assignment=True)


class SemanticEvidence(FrozenModel):
    dimension: str = Field(min_length=1)
    value: str = Field(min_length=1)
    source: str = Field(min_length=1)
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)


class ParallelismDescriptor(FrozenModel):
    decomposition_kind: DecompositionKind
    cardinality_known: bool
    fixture_or_observed_cardinality: int | None = Field(default=None, ge=1)
    rank_topology_required: bool
    coordinated_startup_required: bool
    collective_communication_required: bool
    coordination_type: CoordinationType
    synchronization_type: SynchronizationType


class CredentialReference(FrozenModel):
    """Opaque credential identity; never contains credential material."""

    provider: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    name: str = Field(min_length=1)
    key: str | None = None


class ArtifactDescriptor(FrozenModel):
    artifact_id: str = Field(min_length=1)
    logical_name: str = Field(min_length=1)
    artifact_type: str = "generic"
    artifact_class: ArtifactClass | None = None
    uri_or_reference: str = Field(min_length=1)
    digest: str | None = None
    size: int | None = Field(default=None, ge=0)
    media_type: str | None = None
    required: bool = True
    mutable: bool = False
    metadata: dict[str, str] = Field(default_factory=dict)
    provenance: tuple[str, ...] = ()


class ArtifactManifest(FrozenModel):
    manifest_id: str = Field(min_length=1)
    artifacts: tuple[ArtifactDescriptor, ...] = ()
    created_at: datetime
    created_by: str = Field(min_length=1)
    workload_snapshot_id: str | None = None
    credential_references: tuple[CredentialReference, ...] = ()
    provenance: tuple[str, ...] = ()

    _utc_created_at = field_validator("created_at")(require_utc)


class StagingAction(FrozenModel):
    action_id: str = Field(min_length=1)
    artifact_id: str = Field(min_length=1)
    action: ArtifactAction
    destination_reference: str | None = None
    required: bool = True
    rationale: str = Field(min_length=1)


class StagingManifest(FrozenModel):
    manifest_id: str = Field(min_length=1)
    actions: tuple[StagingAction, ...] = ()
    created_at: datetime
    created_by: str = Field(min_length=1)

    _utc_created_at = field_validator("created_at")(require_utc)


class WorkloadIR(FrozenModel):
    schema_version: str = CORE_MODEL_VERSION
    workload_id: str = Field(min_length=1)
    semantic_class: str = Field(min_length=1)
    execution_class: str = Field(min_length=1)
    decomposition: DecompositionKind
    dependency: DependencyType
    coordination: CoordinationType
    coordination_backend: str | None = None
    synchronization: SynchronizationType
    data_distribution: DataDistributionKind
    model_distribution: ModelDistributionKind
    independent_partitionability: bool
    requires_rank_topology: bool
    requires_coordinated_startup: bool
    requires_collective_communication: bool
    completion_semantics: CompletionSemantics
    failure_semantics: FailureSemantics
    parallelism_descriptor: ParallelismDescriptor
    artifact_requirements: tuple[ArtifactDescriptor, ...] = ()
    semantic_evidence: tuple[SemanticEvidence, ...] = ()

    @classmethod
    def from_semantic_contract(cls, contract: Mapping[str, Any]) -> "WorkloadIR":
        """Load known semantic ground truth into IR shape without inference."""

        workload = contract["workload"]
        decomposition = contract["decomposition"]
        coordination = contract["coordination"]
        requirements = contract["requirements"]
        return cls(
            workload_id=str(workload["fixture_id"]),
            semantic_class=workload["semantic_class"],
            execution_class=contract["execution"]["class"],
            decomposition=decomposition["kind"],
            dependency=contract["dependency"]["type"],
            coordination=coordination["type"],
            coordination_backend=coordination.get("backend"),
            synchronization=contract["synchronization"]["type"],
            data_distribution=contract["data_distribution"]["kind"],
            model_distribution=contract["model_distribution"]["kind"],
            independent_partitionability=requirements["independent_partitionability"],
            requires_rank_topology=requirements["rank_topology"],
            requires_coordinated_startup=requirements["coordinated_startup"],
            requires_collective_communication=requirements["collective_communication"],
            completion_semantics=contract["completion"]["semantics"],
            failure_semantics=contract["failure"]["semantics"],
            parallelism_descriptor=ParallelismDescriptor(
                decomposition_kind=decomposition["kind"],
                cardinality_known=decomposition["cardinality_known_before_execution"],
                fixture_or_observed_cardinality=decomposition["fixture_cardinality"],
                rank_topology_required=requirements["rank_topology"],
                coordinated_startup_required=requirements["coordinated_startup"],
                collective_communication_required=requirements["collective_communication"],
                coordination_type=coordination["type"],
                synchronization_type=contract["synchronization"]["type"],
            ),
        )


class ExecutionObjectObservation(FrozenModel):
    kind: str = Field(min_length=1)
    name: str = Field(min_length=1)
    metadata: dict[str, str] = Field(default_factory=dict)


class CloudWorkloadSnapshot(FrozenModel):
    snapshot_id: str = Field(min_length=1)
    source_platform: str = Field(min_length=1)
    source_adapter: str = Field(min_length=1)
    captured_at: datetime
    workload_identity: str = Field(min_length=1)
    namespace_or_scope: str | None = None
    execution_objects: tuple[ExecutionObjectObservation, ...] = ()
    container_images: tuple[str, ...] = ()
    commands: tuple[str, ...] = ()
    arguments: tuple[str, ...] = ()
    environment_metadata: dict[str, str] = Field(default_factory=dict)
    resource_requests: dict[str, str] = Field(default_factory=dict)
    resource_limits: dict[str, str] = Field(default_factory=dict)
    volumes: tuple[str, ...] = ()
    services_or_endpoints: tuple[str, ...] = ()
    placement_constraints: tuple[str, ...] = ()
    parallelism_hints: ParallelismDescriptor | None = None
    artifact_references: tuple[str, ...] = ()
    source_metadata: dict[str, str] = Field(default_factory=dict)

    _utc_captured_at = field_validator("captured_at")(require_utc)


class ResourceCapability(FrozenModel):
    available: bool | None = None
    capacity: str | None = None
    metadata: dict[str, str] = Field(default_factory=dict)


class CapabilityPassport(FrozenModel):
    passport_id: str = Field(min_length=1)
    platform: str = Field(min_length=1)
    captured_at: datetime
    compute: ResourceCapability = Field(default_factory=ResourceCapability)
    cpu: ResourceCapability = Field(default_factory=ResourceCapability)
    gpu: ResourceCapability = Field(default_factory=ResourceCapability)
    memory: ResourceCapability = Field(default_factory=ResourceCapability)
    storage: ResourceCapability = Field(default_factory=ResourceCapability)
    networking: ResourceCapability = Field(default_factory=ResourceCapability)
    container_runtime: tuple[str, ...] = ()
    scheduler: tuple[str, ...] = ()
    shared_filesystem: bool | None = None
    artifact_access: tuple[str, ...] = ()
    supported_parallelism: tuple[str, ...] = ()
    supported_collectives: tuple[str, ...] = ()
    max_or_available_resource_metadata: dict[str, str] = Field(default_factory=dict)
    provider_metadata: dict[str, str] = Field(default_factory=dict)
    provenance: tuple[str, ...] = ()
    verification_status: str = "UNKNOWN"

    _utc_captured_at = field_validator("captured_at")(require_utc)


class SourceCapabilityPassport(CapabilityPassport):
    """Capabilities observed or declared by a source platform."""


class TargetCapabilityPassport(CapabilityPassport):
    """Capabilities declared by a target provider."""


class HPCArchitectureCandidate(FrozenModel):
    candidate_id: str = Field(min_length=1)
    candidate_family: CandidateFamily | None = None
    scheduler_parallelism: SchedulerParallelismKind | None = None
    application_parallelism_kind: ApplicationParallelismKind | None = None
    scheduler_shape: str | None = None
    scheduler_units: int | None = Field(default=None, ge=1)
    resources_per_unit: dict[str, str] = Field(default_factory=dict)
    application_launcher: str | None = None
    application_parallelism: str | None = None
    rank_count: int | None = Field(default=None, ge=1)
    tasks_per_node: int | None = Field(default=None, ge=1)
    cpus_per_task: int | None = Field(default=None, ge=1)
    logical_unit_groups: tuple[tuple[str, ...], ...] = ()
    rank_topology_required: bool | None = None
    coordinated_startup_required: bool | None = None
    collective_communication_required: bool | None = None
    coordination_backend: str | None = None
    artifact_plan_reference: str | None = None
    semantic_assumptions: tuple[str, ...] = ()
    target_requirements: tuple[str, ...] = ()
    rationale: str = Field(min_length=1)


class FeasibilityIssue(FrozenModel):
    code: str = Field(min_length=1)
    severity: IssueSeverity
    kind: FeasibilityIssueKind = FeasibilityIssueKind.ADVISORY
    message: str = Field(min_length=1)
    semantic_dimension: str = Field(min_length=1)
    evidence: tuple[SemanticEvidence, ...] = ()


class FeasibilityResult(FrozenModel):
    status: FeasibilityStatus
    candidate_id: str = Field(min_length=1)
    issues: tuple[FeasibilityIssue, ...] = ()
    validated_at: datetime
    validator_version: str = Field(min_length=1)

    _utc_validated_at = field_validator("validated_at")(require_utc)


class CandidateSelection(FrozenModel):
    selected_candidate_id: str = Field(min_length=1)
    selected_by: str = Field(min_length=1)
    selected_at: datetime
    reason: str = Field(min_length=1)

    _utc_selected_at = field_validator("selected_at")(require_utc)


class ExecutionBlueprint(FrozenModel):
    blueprint_version: str = BLUEPRINT_VERSION
    blueprint_id: str = Field(min_length=1)
    workload_snapshot_id: str = Field(min_length=1)
    workload_ir_id: str | None = None
    semantic_analysis_id: str | None = None
    source_capability_passport_id: str = Field(min_length=1)
    target_capability_passport_id: str = Field(min_length=1)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str | None = None
    selected_candidate: HPCArchitectureCandidate
    feasibility_result: FeasibilityResult
    execution_readiness: str = "UNKNOWN"
    readiness_blockers: tuple[str, ...] = ()
    artifact_resolution_status: str | None = None
    target_capability_provenance: tuple[str, ...] = ()
    target_live_verified: bool | None = None
    provider_execution_plan_id: str | None = None
    provider_rendered_script_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    control_endpoint: str | None = None
    transfer_endpoint: str | None = None
    transfer_user: str | None = None
    target_staging_root: str | None = None
    execution_mode: ExecutionMode
    selection_status: str = "PENDING_HUMAN_SELECTION"
    approval_status: str = "UNAPPROVED"
    created_at: datetime
    created_by: str = Field(min_length=1)
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha256_canonical_hash = field_validator("canonical_hash")(require_sha256)


class ApprovalRecord(FrozenModel):
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    decision: ApprovalDecision
    approved_or_rejected_by: str = Field(min_length=1)
    decided_at: datetime
    reason: str = Field(min_length=1)

    _utc_decided_at = field_validator("decided_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)


class StateTransitionRecord(FrozenModel):
    from_state: ExecutionState
    to_state: ExecutionState
    timestamp: datetime
    actor: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    correlation_id: str = Field(min_length=1)

    _utc_timestamp = field_validator("timestamp")(require_utc)


class ProvenanceRecord(FrozenModel):
    record_id: str = Field(min_length=1)
    timestamp: datetime
    actor: str = Field(min_length=1)
    action: str = Field(min_length=1)
    object_type: str = Field(min_length=1)
    object_id: str = Field(min_length=1)
    object_hash: str | None = None
    correlation_id: str = Field(min_length=1)
    metadata: dict[str, str] = Field(default_factory=dict)

    _utc_timestamp = field_validator("timestamp")(require_utc)


class ExecutionRecord(FrozenModel):
    execution_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    provider: str = Field(min_length=1)
    submitted_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    provider_job_id: str | None = None
    status: str = Field(min_length=1)
    candidate_id: str | None = None
    provider_execution_plan_id: str | None = None
    target_identity: str | None = None
    control_endpoint: str | None = None
    transfer_endpoint: str | None = None
    source_oci_sha256: str | None = None
    sif_sha256: str | None = None
    slurm_script_sha256: str | None = None
    final_slurm_state: str | None = None
    exit_code: str | None = None
    node_list: str | None = None
    elapsed: str | None = None
    resource_metadata: dict[str, str] = Field(default_factory=dict)
    result_references: tuple[str, ...] = ()
    metric_references: tuple[str, ...] = ()

    _utc_times = field_validator("submitted_at", "started_at", "finished_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)


class VerificationCheck(FrozenModel):
    name: str = Field(min_length=1)
    passed: bool
    message: str = Field(min_length=1)


class VerificationReport(FrozenModel):
    verification_id: str = Field(min_length=1)
    execution_id: str = Field(min_length=1)
    status: VerificationStatus
    checks: tuple[VerificationCheck, ...] = ()
    scientific_result: str | None = None
    created_at: datetime

    _utc_created_at = field_validator("created_at")(require_utc)
