"""Read-only Kubernetes discovery and normalization."""

from .adapter import KubernetesSourceAdapter
from .client import FixtureKubernetesReadClient, KubernetesReadClient, OfficialKubernetesReadClient
from .models import (
    KubernetesDiscoveryRequest,
    KubernetesDiscoveryResult,
    KubernetesWorkloadKind,
)
from .indexed import (
    KubernetesIndexedJobObserver,
    IndexedObservationError,
    IndexedHandoffReadiness,
    IndexedKubernetesObservation,
    IndexedTaskInputBinding,
    IndexedTaskObservation,
    IndexedTaskScientificStatus,
    build_indexed_task_bindings,
)

__all__ = [
    "KubernetesDiscoveryRequest",
    "KubernetesDiscoveryResult",
    "KubernetesReadClient",
    "KubernetesSourceAdapter",
    "KubernetesWorkloadKind",
    "OfficialKubernetesReadClient",
    "FixtureKubernetesReadClient",
    "KubernetesIndexedJobObserver",
    "IndexedObservationError",
    "IndexedHandoffReadiness",
    "IndexedKubernetesObservation",
    "IndexedTaskInputBinding",
    "IndexedTaskObservation",
    "IndexedTaskScientificStatus",
    "build_indexed_task_bindings",
]
