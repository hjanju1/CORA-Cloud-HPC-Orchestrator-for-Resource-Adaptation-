"""Typed, sanitized Kubernetes source observations.

These models intentionally contain normalized facts rather than Kubernetes
client objects. Secret values are never represented; secret references are
opaque metadata only.
"""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from cora.core.models import CloudWorkloadSnapshot


class _ValueEnum(str, Enum):
    def __str__(self) -> str:
        return self.value


class KubernetesWorkloadKind(_ValueEnum):
    JOB = "Job"
    CRON_JOB = "CronJob"
    STATEFUL_SET = "StatefulSet"
    DEPLOYMENT = "Deployment"
    POD = "Pod"


class KubernetesDiscoveryRequest(BaseModel):
    """A bounded, explicit source discovery selector."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    namespace: str = Field(min_length=1)
    workload_kind: KubernetesWorkloadKind
    workload_name: str | None = Field(default=None, min_length=1)
    label_selector: str | None = Field(default=None, min_length=1)
    include_events: bool = False
    include_configmaps: bool = True
    max_configmap_bytes: int = Field(default=131072, ge=0, le=1048576)

    def model_post_init(self, __context: Any) -> None:
        if self.workload_name is None and self.label_selector is None:
            raise ValueError("discovery requires workload_name or label_selector")


class KubernetesObjectProvenance(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    api_version: str
    kind: str
    namespace: str
    name: str
    object_digest: str
    uid: str | None = None
    resource_version: str | None = None
    generation: int | None = None


class KubernetesContainerTerminationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    restart_count: int = Field(ge=0)
    state: str
    exit_code: int | None = None
    reason: str | None = None


class KubernetesCredentialReference(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: str = "kubernetes-secret"
    name: str
    key: str | None = None


class KubernetesConfigMapReference(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    key: str | None = None


class KubernetesContainerEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    image: str | None = None
    command: tuple[str, ...] = ()
    args: tuple[str, ...] = ()
    environment: dict[str, str] = Field(default_factory=dict)
    credential_references: tuple[KubernetesCredentialReference, ...] = ()
    configmap_references: tuple[KubernetesConfigMapReference, ...] = ()
    field_references: tuple[str, ...] = ()
    resource_requests: dict[str, str] = Field(default_factory=dict)
    resource_limits: dict[str, str] = Field(default_factory=dict)
    volume_mounts: tuple[str, ...] = ()


class KubernetesVolumeEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    source_type: str
    source_name: str | None = None
    read_only: bool = False


class KubernetesPodEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    namespace: str
    node_name: str | None = None
    phase: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)
    ordinal: int | None = Field(default=None, ge=0)
    owner_references: tuple[str, ...] = ()
    owner_reference_uids: tuple[str, ...] = ()
    indexed_task_index: int | None = Field(default=None, ge=0)
    restart_count: int = Field(default=0, ge=0)
    container_statuses: tuple[KubernetesContainerTerminationEvidence, ...] = ()
    containers: tuple[KubernetesContainerEvidence, ...] = ()
    volumes: tuple[KubernetesVolumeEvidence, ...] = ()
    provenance: KubernetesObjectProvenance


class KubernetesServiceEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    namespace: str
    cluster_ip: str | None = None
    publish_not_ready_addresses: bool = False
    selector: dict[str, str] = Field(default_factory=dict)
    ports: tuple[str, ...] = ()
    provenance: KubernetesObjectProvenance


class KubernetesConfigMapEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    namespace: str
    referenced_keys: tuple[str, ...] = ()
    content_digests: dict[str, str] = Field(default_factory=dict)
    content_sizes: dict[str, int] = Field(default_factory=dict)
    bounded_content: dict[str, str] = Field(default_factory=dict)
    provenance: KubernetesObjectProvenance


class KubernetesControllerEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: KubernetesWorkloadKind
    name: str
    namespace: str
    api_version: str
    replicas: int | None = Field(default=None, ge=0)
    completions: int | None = Field(default=None, ge=0)
    parallelism: int | None = Field(default=None, ge=0)
    pod_management_policy: str | None = None
    service_name: str | None = None
    selector: dict[str, str] = Field(default_factory=dict)
    template_labels: dict[str, str] = Field(default_factory=dict)
    containers: tuple[KubernetesContainerEvidence, ...] = ()
    volumes: tuple[KubernetesVolumeEvidence, ...] = ()
    placement_constraints: tuple[str, ...] = ()
    restart_policy: str | None = None
    indexed_completion_mode: str | None = None
    completed_indexes: tuple[int, ...] = ()
    failed_indexes: tuple[int, ...] = ()
    owner_references: tuple[str, ...] = ()
    provenance: KubernetesObjectProvenance


class KubernetesSourceFacts(BaseModel):
    """Bounded source evidence carried alongside a normalized snapshot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    controller: KubernetesControllerEvidence
    pods: tuple[KubernetesPodEvidence, ...] = ()
    services: tuple[KubernetesServiceEvidence, ...] = ()
    config_maps: tuple[KubernetesConfigMapEvidence, ...] = ()
    provenance: tuple[KubernetesObjectProvenance, ...] = ()


class KubernetesDiscoveryResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    snapshot: CloudWorkloadSnapshot
    facts: KubernetesSourceFacts
