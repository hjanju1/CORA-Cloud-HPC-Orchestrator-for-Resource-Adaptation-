"""Immutable provider, artifact-materialization, and validation models."""

from __future__ import annotations

import os
from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.capabilities.models import MemoryAllocationPolicy
from cora.core.enums import ArtifactAction, ExecutionMode
from cora.core.models import require_utc


class VerificationLevel(str, Enum):
    DECLARED_BY_OPERATOR = "DECLARED_BY_OPERATOR"
    LIVE_READ_ONLY_VERIFIED = "LIVE_READ_ONLY_VERIFIED"
    LIVE_DRY_VALIDATED = "LIVE_DRY_VALIDATED"
    UNVERIFIED = "UNVERIFIED"
    CONFLICTING = "CONFLICTING"


class ValidationStatus(str, Enum):
    PASS = "PASS"
    PARTIAL = "PARTIAL"
    BLOCKED = "BLOCKED"


class ArtifactMaterializationStatus(str, Enum):
    RESOLVED = "RESOLVED"
    BLOCKED = "BLOCKED"
    UNRESOLVED = "UNRESOLVED"


class MN5ProviderConfig(BaseModel):
    """Explicit operator configuration; absent endpoint means no live access."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    target_id: str = "mn5"
    host: str | None = None
    user: str | None = None
    transfer_host: str | None = None
    transfer_user: str | None = None
    port: int = Field(default=22, ge=1, le=65535)
    endpoint_source: str = "environment:CORA_MN5_HOST"
    target_staging_root: str | None = None
    account: str | None = None
    partition: str | None = None
    qos: str | None = None
    walltime: str | None = None
    requested_nodes: int | None = Field(default=2, ge=1)
    tasks: int | None = Field(default=2, ge=1)
    tasks_per_node: int | None = Field(default=1, ge=1)
    cpus_per_task: int | None = Field(default=4, ge=1)
    memory: str | None = "6Gi"
    memory_policy: MemoryAllocationPolicy = MemoryAllocationPolicy.CPU_DERIVED
    memory_per_requested_cpu_gb: float | None = Field(default=2.0, ge=0.0)
    explicit_memory_request_supported: bool | None = False
    source_memory_baseline: str | None = "approximately 6 GiB per rank"
    experiment_placement_policy: str = "CROSS_NODE_ONE_RANK_PER_NODE"
    semantic_cross_node_requirement: bool = False
    master_port: int = Field(default=29500, ge=1024, le=65535)
    output_reference: str | None = None
    application_command: tuple[str, ...] = ("python", "-m", "app.train")
    singularity_module: str | None = None
    singularity_binary: str | None = None
    timezone: str | None = None

    @classmethod
    def from_environment(cls) -> "MN5ProviderConfig":
        return cls(
            host=os.environ.get("CORA_MN5_HOST"),
            user=os.environ.get("CORA_MN5_USER"),
            transfer_host=os.environ.get("CORA_MN5_TRANSFER_HOST"),
            transfer_user=os.environ.get("CORA_MN5_TRANSFER_USER"),
            target_staging_root=os.environ.get("CORA_MN5_STAGING_ROOT"),
            account=os.environ.get("CORA_MN5_ACCOUNT"),
            partition=os.environ.get("CORA_MN5_PARTITION"),
            qos=os.environ.get("CORA_MN5_QOS"),
            walltime=os.environ.get("CORA_MN5_WALLTIME"),
            singularity_module=os.environ.get("CORA_MN5_SINGULARITY_MODULE"),
            singularity_binary=os.environ.get("CORA_MN5_SINGULARITY_BIN"),
            timezone=os.environ.get("CORA_MN5_TIMEZONE"),
            endpoint_source="environment:CORA_MN5_HOST",
        )


class RemoteCommandResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    argv: tuple[str, ...]
    return_code: int
    stdout: str = ""
    stderr: str = ""
    verification: VerificationLevel = VerificationLevel.LIVE_READ_ONLY_VERIFIED


class CapabilityObservation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    capability: str = Field(min_length=1)
    value: str = Field(min_length=1)
    verification: VerificationLevel
    command: tuple[str, ...] = ()
    evidence: str = ""


class ProviderValidationReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    target_id: str = Field(min_length=1)
    status: ValidationStatus
    connection_status: str = Field(min_length=1)
    scheduler_status: str = Field(min_length=1)
    container_runtime_status: str = Field(min_length=1)
    storage_status: str = Field(min_length=1)
    coordinated_rank_status: str = Field(min_length=1)
    dry_validation_status: str = Field(min_length=1)
    observations: tuple[CapabilityObservation, ...] = ()
    unresolved_findings: tuple[str, ...] = ()
    conflicts: tuple[str, ...] = ()
    target_identity: str | None = None
    authenticated_user: str | None = None
    slurm_version: str | None = None
    container_runtime: str | None = None
    container_runtime_version: str | None = None
    partitions: tuple[str, ...] = ()
    default_partition: str | None = None
    account: str | None = None
    default_qos: str | None = None
    qos: tuple[str, ...] = ()
    home_reference: str | None = None
    home_filesystem: str | None = None
    staging_root_status: str = "UNRESOLVED"
    control_endpoint: str | None = None
    transfer_endpoint: str | None = None
    transfer_user: str | None = None
    transfer_visibility: "EndpointVisibilityReport | None" = None
    validated_at: datetime
    provider_version: str = "cora.mn5-slurm/v1"

    _utc_validated_at = field_validator("validated_at")(require_utc)


class EndpointVisibilityReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    endpoint: str = Field(min_length=1)
    authenticated_user: str | None = None
    status: ValidationStatus
    staging_root: str | None = None
    staging_root_exists: bool | None = None
    staging_root_readable: bool | None = None
    staging_root_writable: bool | None = None
    staging_root_traversable: bool | None = None
    filesystem: str | None = None
    findings: tuple[str, ...] = ()


ProviderValidationReport.model_rebuild()


class ArtifactMaterializationItem(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    artifact_id: str = Field(min_length=1)
    logical_name: str = Field(min_length=1)
    source_reference: str = Field(min_length=1)
    digest: str | None = None
    action: ArtifactAction
    target_reference: str | None = None
    preconditions: tuple[str, ...] = ()
    integrity_status: str = "UNKNOWN"
    status: ArtifactMaterializationStatus


class ArtifactMaterializationRequest(BaseModel):
    """Evidence-backed input to the non-mutating materialization planner."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    artifact_id: str = Field(min_length=1)
    logical_name: str = Field(min_length=1)
    source_reference: str = Field(min_length=1)
    digest: str | None = None
    action: ArtifactAction
    target_subpath: str | None = None
    preconditions: tuple[str, ...] = ()
    integrity_status: str = "UNKNOWN"


class ArtifactMaterializationPlan(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    items: tuple[ArtifactMaterializationItem, ...] = ()
    status: ArtifactMaterializationStatus
    unresolved_artifacts: tuple[str, ...] = ()
    source_container_materialization: str = "UNRESOLVED"
    target_staging_root: str | None = None
    created_at: datetime

    _utc_created_at = field_validator("created_at")(require_utc)


class ContainerLaunchContract(BaseModel):
    """Portable launch metadata needed to reproduce image application semantics."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    working_directory: str | None = None
    executable: str = Field(min_length=1)
    arguments: tuple[str, ...] = ()
    environment: dict[str, str] = Field(default_factory=dict)
    module_search_path: tuple[str, ...] = ()
    provenance: tuple[str, ...] = ()
    distributed_environment: "DistributedEnvironmentContract | None" = None

    @field_validator("working_directory")
    @classmethod
    def _validate_working_directory(cls, value: str | None) -> str | None:
        if value is not None and (not value.startswith("/") or ".." in value.split("/")):
            raise ValueError("container working directory must be a safe absolute path")
        return value


class DistributedEnvironmentVariable(BaseModel):
    """One logical distributed variable and its provider-resolved source."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    logical_name: str = Field(min_length=1)
    source: str = Field(min_length=1)
    required: bool = True
    scope: str = Field(min_length=1)
    target_name: str = Field(min_length=1)
    propagation_method: str = "SINGULARITY_EXEC_ENV"

    @field_validator("logical_name", "source", "target_name")
    @classmethod
    def _validate_identifier(cls, value: str) -> str:
        if not value.replace("_", "").isalnum() or not value[0].isalpha():
            raise ValueError("distributed environment names must be identifiers")
        return value


class DistributedEnvironmentContract(BaseModel):
    """Explicit allowlist crossing the Slurm task/container boundary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    variables: tuple[DistributedEnvironmentVariable, ...] = Field(min_length=1)
    propagation_mode: str = "EXPLICIT_ALLOWLIST"
    task_context_expansion: str = "PER_SLURM_TASK"

    @field_validator("variables")
    @classmethod
    def _validate_unique_targets(cls, value: tuple[DistributedEnvironmentVariable, ...]) -> tuple[DistributedEnvironmentVariable, ...]:
        targets = [item.target_name for item in value]
        if len(targets) != len(set(targets)):
            raise ValueError("distributed environment target names must be unique")
        if any(item.propagation_method != "SINGULARITY_EXEC_ENV" for item in value):
            raise ValueError("unsupported distributed environment propagation method")
        return value


class WritablePathContract(BaseModel):
    """A narrow host-backed writable path exposed inside a container."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    container_path: str = Field(min_length=1)
    host_path: str = Field(min_length=1)
    access_mode: str = "READ_WRITE"
    purpose: str = Field(min_length=1)
    required: bool = True
    scope: str = "EXECUTION"

    @field_validator("container_path", "host_path")
    @classmethod
    def _validate_absolute_safe_path(cls, value: str) -> str:
        if not value.startswith("/") or ".." in value.split("/") or any(
            char in value for char in (";", "|", "&", "`", "\\", "\n", "\r", " ")
        ):
            raise ValueError("writable paths must be safe absolute paths")
        return value

    @field_validator("access_mode")
    @classmethod
    def _validate_access_mode(cls, value: str) -> str:
        if value not in {"READ_WRITE", "READ_ONLY"}:
            raise ValueError("unsupported writable path access mode")
        return value


ContainerLaunchContract.model_rebuild()


class ProviderExecutionPlan(BaseModel):
    """Generic provider realization; it contains no raw command authority."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: str = "MN5SlurmProvider"
    target_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    execution_mode: ExecutionMode
    scheduler_shape: str = Field(min_length=1)
    nodes: int | None = Field(default=None, ge=1)
    tasks: int | None = Field(default=None, ge=1)
    tasks_per_node: int | None = Field(default=None, ge=1)
    cpus_per_task: int | None = Field(default=None, ge=1)
    memory: str | None = None
    memory_semantics: str | None = None
    memory_policy: MemoryAllocationPolicy = MemoryAllocationPolicy.EXPLICIT_PER_NODE
    memory_per_requested_cpu_gb: float | None = Field(default=None, ge=0.0)
    derived_memory_per_rank_gb: float | None = Field(default=None, ge=0.0)
    derived_memory_per_node_gb: float | None = Field(default=None, ge=0.0)
    derived_memory_aggregate_gb: float | None = Field(default=None, ge=0.0)
    source_memory_baseline: str | None = None
    explicit_memory_directive: str | None = None
    rank_count: int = Field(ge=1)
    application_launcher: str = Field(min_length=1)
    container_runtime: str | None = None
    container_runtime_version: str | None = None
    container_runtime_binary: str | None = None
    container_runtime_module: str | None = None
    container_launch_contract: ContainerLaunchContract | None = None
    container_reference: str | None = None
    input_references: tuple[str, ...] = ()
    writable_paths: tuple[WritablePathContract, ...] = ()
    output_reference: str | None = None
    account: str | None = None
    partition: str | None = None
    qos: str | None = None
    walltime: str | None = None
    environment_mapping: dict[str, str] = Field(default_factory=dict)
    application_command: tuple[str, ...] = ()
    artifact_plan_id: str = Field(min_length=1)
    provider_assumptions: tuple[str, ...] = ()
    validation_status: ValidationStatus
    unresolved_requirements: tuple[str, ...] = ()
    master_port: int = Field(ge=1024, le=65535)
    rendezvous_address_source: str = Field(min_length=1)
    experiment_placement_policy: str = Field(min_length=1)
    semantic_cross_node_requirement: bool = False
    control_endpoint: str | None = None
    transfer_endpoint: str | None = None
    transfer_user: str | None = None
    target_staging_root: str | None = None


class ProviderRenderResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: ValidationStatus
    script: str | None = None
    script_sha256: str | None = None
    validation_findings: tuple[str, ...] = ()
