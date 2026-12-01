"""Typed capability declarations, provenance, requirements, and reports."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from cora.core.models import SourceCapabilityPassport, TargetCapabilityPassport


class CapabilityProvenanceSource(str, Enum):
    LIVE_DISCOVERED = "LIVE_DISCOVERED"
    DECLARED_BY_OPERATOR = "DECLARED_BY_OPERATOR"
    STATIC_REFERENCE = "STATIC_REFERENCE"
    UNKNOWN = "UNKNOWN"


class CapabilityVerificationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    DECLARED_NOT_LIVE_VERIFIED = "DECLARED_NOT_LIVE_VERIFIED"
    UNKNOWN = "UNKNOWN"


class MemoryAllocationPolicy(str, Enum):
    EXPLICIT_PER_NODE = "EXPLICIT_PER_NODE"
    EXPLICIT_PER_TASK = "EXPLICIT_PER_TASK"
    EXPLICIT_PER_CPU = "EXPLICIT_PER_CPU"
    CPU_DERIVED = "CPU_DERIVED"
    UNRESOLVED = "UNRESOLVED"


class MemoryPolicyProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    policy: MemoryAllocationPolicy = MemoryAllocationPolicy.UNRESOLVED
    memory_per_requested_cpu_gb: float | None = Field(default=None, ge=0.0)
    explicit_memory_request_required: bool | None = None
    explicit_memory_request_supported: bool | None = None
    provenance: str = "UNKNOWN"

    def model_post_init(self, __context: Any) -> None:
        if self.policy is MemoryAllocationPolicy.CPU_DERIVED and self.memory_per_requested_cpu_gb is None:
            raise ValueError("CPU_DERIVED memory policy requires memory_per_requested_cpu_gb")


class CapabilityRequirementStatus(str, Enum):
    REQUIRED = "REQUIRED"
    NOT_REQUIRED = "NOT_REQUIRED"
    UNRESOLVED = "UNRESOLVED"


class CapabilityMatchStatus(str, Enum):
    SATISFIED = "SATISFIED"
    UNSATISFIED = "UNSATISFIED"
    UNRESOLVED = "UNRESOLVED"


class CapabilityProvenance(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source: CapabilityProvenanceSource
    verification_status: CapabilityVerificationStatus
    reference: str = Field(min_length=1)
    details: dict[str, str] = Field(default_factory=dict)


class SchedulerCapabilityProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: str | None = None
    independent_units_supported: bool | None = None
    coordinated_multi_rank_supported: bool | None = None


class ContainerRuntimeCapabilityProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: str | None = None
    accepted_formats: tuple[str, ...] = ()
    conversion_supported: bool | None = None


class StorageCapabilityProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    shared_filesystem_kind: str | None = None
    shared_filesystem_available: bool | None = None


class NetworkingCapabilityProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    inter_task_networking: bool | None = None
    rendezvous_support: bool | None = None


class ParallelismCapabilityProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    independent_units: bool | None = None
    coordinated_multi_rank: bool | None = None
    single_allocation_internal_workers: bool | None = None


class CollectiveCapabilityProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    supported: bool | None = None
    known_backends_or_launch_modes: tuple[str, ...] = ()


class ArtifactAccessCapabilityProfile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    public_fetch: bool | None = None
    shared_reference: bool | None = None
    private_staging: bool | None = None


class DeclaredTargetCapabilityProfile(BaseModel):
    """Operator data, validated before normalization into a passport."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    target_id: str = Field(min_length=1)
    profile_source: CapabilityProvenanceSource
    verification_status: CapabilityVerificationStatus
    platform_family: str = Field(min_length=1)
    scheduler: SchedulerCapabilityProfile = SchedulerCapabilityProfile()
    container_runtime: ContainerRuntimeCapabilityProfile = ContainerRuntimeCapabilityProfile()
    storage: StorageCapabilityProfile = StorageCapabilityProfile()
    networking: NetworkingCapabilityProfile = NetworkingCapabilityProfile()
    parallelism: ParallelismCapabilityProfile = ParallelismCapabilityProfile()
    collectives: CollectiveCapabilityProfile = CollectiveCapabilityProfile()
    artifact_access: ArtifactAccessCapabilityProfile = ArtifactAccessCapabilityProfile()
    cpu_supported: bool | None = None
    gpu_supported: bool | None = None
    memory_capacity: str | None = None
    memory_policy: MemoryPolicyProfile = Field(default_factory=MemoryPolicyProfile)
    provider_metadata: dict[str, str] = Field(default_factory=dict)

    def model_post_init(self, __context: Any) -> None:
        if (
            self.scheduler.independent_units_supported is False
            and self.parallelism.independent_units is True
        ):
            raise ValueError("target profile contradicts independent-unit support")
        if (
            self.scheduler.coordinated_multi_rank_supported is False
            and self.parallelism.coordinated_multi_rank is True
        ):
            raise ValueError("target profile contradicts coordinated multi-rank support")
        if self.collectives.supported is False and self.collectives.known_backends_or_launch_modes:
            raise ValueError("unsupported collectives cannot list supported backends")


class SourceCapabilityEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    passport: SourceCapabilityPassport
    provenance: CapabilityProvenance


class TargetCapabilityEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    passport: TargetCapabilityPassport
    provenance: CapabilityProvenance


class CapabilityRequirement(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    status: CapabilityRequirementStatus
    reason: str = Field(min_length=1)
    semantic_evidence: tuple[str, ...] = ()


class CapabilityRequirementSet(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    requirement_set_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    requirements: tuple[CapabilityRequirement, ...] = ()
    planner_version: str = "cora.capability-requirements/v1"


class CapabilityMatchItem(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    requirement_name: str = Field(min_length=1)
    requirement_status: CapabilityRequirementStatus
    match_status: CapabilityMatchStatus
    target_value: Any = None
    reason: str = Field(min_length=1)


class CapabilityMatchReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    report_id: str = Field(min_length=1)
    target_passport_id: str = Field(min_length=1)
    requirement_set_id: str = Field(min_length=1)
    overall_status: CapabilityMatchStatus
    items: tuple[CapabilityMatchItem, ...] = ()
    capability_match_is_not_feasibility: bool = True
