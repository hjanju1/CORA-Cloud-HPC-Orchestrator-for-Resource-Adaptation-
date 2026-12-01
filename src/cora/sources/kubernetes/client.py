"""Kubernetes read API abstraction.

The adapter depends on this deliberately small read-only surface. The official
client wrapper is optional and is imported only when a live client is created.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import copy
from typing import Any, Protocol, runtime_checkable

from .models import KubernetesWorkloadKind


class KubernetesSourceError(RuntimeError):
    """A source read failed or returned an unusable object."""


class FixtureKubernetesReadClient:
    """Explicit offline read-only client for serialized Kubernetes objects."""

    def __init__(self, payload: Mapping[str, Any]) -> None:
        objects = payload.get("objects")
        if not isinstance(objects, Sequence) or isinstance(objects, (str, bytes)):
            raise KubernetesSourceError("fixture must contain an objects sequence")
        self.objects = tuple(copy.deepcopy(item) for item in objects if isinstance(item, Mapping))

    def read_namespace(self, namespace: str) -> Mapping[str, Any]:
        return {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}}

    def get_workload(self, namespace: str, kind: KubernetesWorkloadKind, name: str):
        return next(
            (
                item for item in self.objects
                if item.get("kind") == kind.value
                and item.get("metadata", {}).get("namespace") == namespace
                and item.get("metadata", {}).get("name") == name
            ),
            None,
        )

    def list_workloads(self, namespace: str, kind: KubernetesWorkloadKind, label_selector: str | None = None):
        return tuple(
            item for item in self.objects
            if item.get("kind") == kind.value
            and item.get("metadata", {}).get("namespace") == namespace
            and _matches_selector(item.get("metadata", {}).get("labels", {}), label_selector)
        )

    def list_pods(self, namespace: str, label_selector: str | None = None):
        return tuple(
            item for item in self.objects
            if item.get("kind") == "Pod"
            and item.get("metadata", {}).get("namespace") == namespace
            and _matches_selector(item.get("metadata", {}).get("labels", {}), label_selector)
        )

    def list_services(self, namespace: str, label_selector: str | None = None):
        return tuple(
            item for item in self.objects
            if item.get("kind") == "Service"
            and item.get("metadata", {}).get("namespace") == namespace
            and _matches_selector(item.get("spec", {}).get("selector", {}), label_selector)
        )

    def read_config_map(self, namespace: str, name: str):
        return next(
            (
                item for item in self.objects
                if item.get("kind") == "ConfigMap"
                and item.get("metadata", {}).get("namespace") == namespace
                and item.get("metadata", {}).get("name") == name
            ),
            None,
        )


def _matches_selector(labels: Mapping[str, Any], selector: str | None) -> bool:
    if not selector:
        return True
    expected = dict(part.split("=", 1) for part in selector.split(",") if "=" in part)
    return all(str(labels.get(key)) == value for key, value in expected.items())


@runtime_checkable
class KubernetesReadClient(Protocol):
    """Only read/list operations needed by CORA-01."""

    def read_namespace(self, namespace: str) -> Mapping[str, Any]:
        ...

    def get_workload(
        self,
        namespace: str,
        kind: KubernetesWorkloadKind,
        name: str,
    ) -> Mapping[str, Any] | None:
        ...

    def list_workloads(
        self,
        namespace: str,
        kind: KubernetesWorkloadKind,
        label_selector: str | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        ...

    def list_pods(
        self,
        namespace: str,
        label_selector: str | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        ...

    def list_services(
        self,
        namespace: str,
        label_selector: str | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        ...

    def read_config_map(
        self,
        namespace: str,
        name: str,
    ) -> Mapping[str, Any] | None:
        ...


class OfficialKubernetesReadClient:
    """Thin read-only wrapper around the official Kubernetes Python client."""

    def __init__(self, core_api: Any, apps_api: Any, batch_api: Any, api_client: Any) -> None:
        self._core_api = core_api
        self._apps_api = apps_api
        self._batch_api = batch_api
        self._api_client = api_client

    @classmethod
    def from_kube_config(cls, *, in_cluster: bool = False) -> "OfficialKubernetesReadClient":
        try:
            from kubernetes import client, config
        except ImportError as error:  # pragma: no cover - optional dependency path
            raise KubernetesSourceError(
                "install the kubernetes optional dependency for live discovery"
            ) from error

        if in_cluster:
            config.load_incluster_config()
        else:
            config.load_kube_config()
        api_client = client.ApiClient()
        return cls(
            core_api=client.CoreV1Api(api_client),
            apps_api=client.AppsV1Api(api_client),
            batch_api=client.BatchV1Api(api_client),
            api_client=api_client,
        )

    def _serialize(self, value: Any) -> Mapping[str, Any]:
        return self._api_client.sanitize_for_serialization(value)

    def _read(self, operation: Any, **kwargs: Any) -> Mapping[str, Any] | None:
        try:
            return self._serialize(operation(**kwargs))
        except Exception as error:  # Kubernetes ApiException is optional at import time.
            if getattr(error, "status", None) == 404:
                return None
            raise KubernetesSourceError(f"Kubernetes read failed: {error}") from error

    def read_namespace(self, namespace: str) -> Mapping[str, Any]:
        result = self._read(self._core_api.read_namespace, name=namespace)
        if result is None:
            raise KubernetesSourceError(f"namespace not found: {namespace}")
        return result

    def get_workload(
        self,
        namespace: str,
        kind: KubernetesWorkloadKind,
        name: str,
    ) -> Mapping[str, Any] | None:
        operations = {
            KubernetesWorkloadKind.JOB: self._batch_api.read_namespaced_job,
            KubernetesWorkloadKind.CRON_JOB: self._batch_api.read_namespaced_cron_job,
            KubernetesWorkloadKind.STATEFUL_SET: self._apps_api.read_namespaced_stateful_set,
            KubernetesWorkloadKind.DEPLOYMENT: self._apps_api.read_namespaced_deployment,
            KubernetesWorkloadKind.POD: self._core_api.read_namespaced_pod,
        }
        return self._read(operations[kind], name=name, namespace=namespace)

    def list_workloads(
        self,
        namespace: str,
        kind: KubernetesWorkloadKind,
        label_selector: str | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        operations = {
            KubernetesWorkloadKind.JOB: self._batch_api.list_namespaced_job,
            KubernetesWorkloadKind.CRON_JOB: self._batch_api.list_namespaced_cron_job,
            KubernetesWorkloadKind.STATEFUL_SET: self._apps_api.list_namespaced_stateful_set,
            KubernetesWorkloadKind.DEPLOYMENT: self._apps_api.list_namespaced_deployment,
            KubernetesWorkloadKind.POD: self._core_api.list_namespaced_pod,
        }
        kwargs: dict[str, Any] = {"namespace": namespace}
        if label_selector is not None:
            kwargs["label_selector"] = label_selector
        result = operations[kind](**kwargs)
        return tuple(self._serialize(item) for item in result.items)

    def list_pods(
        self,
        namespace: str,
        label_selector: str | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        kwargs: dict[str, Any] = {"namespace": namespace}
        if label_selector is not None:
            kwargs["label_selector"] = label_selector
        result = self._core_api.list_namespaced_pod(**kwargs)
        return tuple(self._serialize(item) for item in result.items)

    def list_services(
        self,
        namespace: str,
        label_selector: str | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        kwargs: dict[str, Any] = {"namespace": namespace}
        if label_selector is not None:
            kwargs["label_selector"] = label_selector
        result = self._core_api.list_namespaced_service(**kwargs)
        return tuple(self._serialize(item) for item in result.items)

    def read_config_map(
        self,
        namespace: str,
        name: str,
    ) -> Mapping[str, Any] | None:
        return self._read(
            self._core_api.read_namespaced_config_map,
            name=name,
            namespace=namespace,
        )
