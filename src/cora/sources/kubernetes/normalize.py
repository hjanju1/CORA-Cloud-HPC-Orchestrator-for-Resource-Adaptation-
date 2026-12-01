"""Normalize Kubernetes API dictionaries into sanitized CORA source facts."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from cora.core.canonical import sha256_digest

from .models import (
    KubernetesConfigMapEvidence,
    KubernetesConfigMapReference,
    KubernetesContainerEvidence,
    KubernetesControllerEvidence,
    KubernetesContainerTerminationEvidence,
    KubernetesCredentialReference,
    KubernetesObjectProvenance,
    KubernetesPodEvidence,
    KubernetesServiceEvidence,
    KubernetesSourceFacts,
    KubernetesVolumeEvidence,
    KubernetesWorkloadKind,
)


_SENSITIVE_NAME_PARTS = ("PASSWORD", "PASSWD", "TOKEN", "SECRET", "API_KEY", "PRIVATE_KEY")
_VOLATILE_METADATA = {"resourceVersion", "uid", "generation", "creationTimestamp", "managedFields"}


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _metadata(obj: Mapping[str, Any]) -> Mapping[str, Any]:
    return _mapping(obj.get("metadata"))


def _name(obj: Mapping[str, Any]) -> str:
    name = _metadata(obj).get("name")
    if not isinstance(name, str) or not name:
        raise ValueError("Kubernetes object has no metadata.name")
    return name


def _namespace(obj: Mapping[str, Any], default: str) -> str:
    value = _metadata(obj).get("namespace", default)
    return value if isinstance(value, str) and value else default


def _labels(value: Any) -> dict[str, str]:
    return {str(key): str(item) for key, item in _mapping(value).items()}


def _stable_object_payload(obj: Mapping[str, Any], *, include_data: bool = False) -> dict[str, Any]:
    metadata = _metadata(obj)
    stable_metadata = {
        key: metadata[key]
        for key in ("namespace", "name", "labels", "annotations", "ownerReferences")
        if key in metadata
    }
    payload: dict[str, Any] = {
        "apiVersion": obj.get("apiVersion"),
        "kind": obj.get("kind"),
        "metadata": stable_metadata,
        "spec": obj.get("spec", {}),
    }
    if obj.get("kind") == "Pod":
        status = _mapping(obj.get("status"))
        payload["status"] = {
            key: status[key]
            for key in ("phase", "conditions")
            if key in status
        }
    if include_data:
        payload["data"] = obj.get("data", {})
    return payload


def object_digest(obj: Mapping[str, Any], *, include_data: bool = False) -> str:
    """Digest semantic source fields while excluding Kubernetes volatility."""

    return sha256_digest(_stable_object_payload(obj, include_data=include_data))


def _provenance(obj: Mapping[str, Any], namespace: str, *, include_data: bool = False) -> KubernetesObjectProvenance:
    metadata = _metadata(obj)
    generation = metadata.get("generation")
    return KubernetesObjectProvenance(
        api_version=str(obj.get("apiVersion", "")),
        kind=str(obj.get("kind", "")),
        namespace=_namespace(obj, namespace),
        name=_name(obj),
        object_digest=object_digest(obj, include_data=include_data),
        uid=str(metadata["uid"]) if metadata.get("uid") is not None else None,
        resource_version=str(metadata["resourceVersion"]) if metadata.get("resourceVersion") is not None else None,
        generation=int(generation) if generation is not None else None,
    )


def _sensitive_name(name: str) -> bool:
    upper = name.upper()
    return any(part in upper for part in _SENSITIVE_NAME_PARTS)


def _credential_reference(value: Mapping[str, Any]) -> KubernetesCredentialReference:
    return KubernetesCredentialReference(
        name=str(value.get("name", "")),
        key=str(value["key"]) if value.get("key") is not None else None,
    )


def _container(container: Mapping[str, Any]) -> KubernetesContainerEvidence:
    environment: dict[str, str] = {}
    credentials: list[KubernetesCredentialReference] = []
    configmaps: list[KubernetesConfigMapReference] = []
    field_references: list[str] = []

    for entry in container.get("env", ()) or ():
        item = _mapping(entry)
        name = str(item.get("name", ""))
        if not name:
            continue
        if "value" in item:
            environment[name] = "[REDACTED_LITERAL]" if _sensitive_name(name) else str(item["value"])
            continue
        value_from = _mapping(item.get("valueFrom"))
        secret_ref = value_from.get("secretKeyRef")
        configmap_ref = value_from.get("configMapKeyRef")
        field_ref = value_from.get("fieldRef")
        if isinstance(secret_ref, Mapping):
            reference = _credential_reference(secret_ref)
            credentials.append(reference)
            environment[name] = f"credential_reference:{reference.kind}/{reference.name}/{reference.key or ''}"
        elif isinstance(configmap_ref, Mapping):
            reference = KubernetesConfigMapReference(
                name=str(configmap_ref.get("name", "")),
                key=str(configmap_ref["key"]) if configmap_ref.get("key") is not None else None,
            )
            configmaps.append(reference)
            environment[name] = f"configmap_reference:{reference.name}/{reference.key or ''}"
        elif isinstance(field_ref, Mapping):
            path = str(field_ref.get("fieldPath", ""))
            field_references.append(path)
            environment[name] = f"field_reference:{path}"

    for entry in container.get("envFrom", ()) or ():
        source = _mapping(entry)
        if isinstance(source.get("secretRef"), Mapping):
            reference = _credential_reference(source["secretRef"])
            credentials.append(reference)
        if isinstance(source.get("configMapRef"), Mapping):
            configmaps.append(
                KubernetesConfigMapReference(name=str(source["configMapRef"].get("name", "")))
            )

    resources = _mapping(container.get("resources"))
    mounts = tuple(str(_mapping(item).get("name")) for item in container.get("volumeMounts", ()) or ())
    return KubernetesContainerEvidence(
        name=str(container.get("name", "")),
        image=str(container["image"]) if container.get("image") is not None else None,
        command=tuple(str(item) for item in container.get("command", ()) or ()),
        args=tuple(str(item) for item in container.get("args", ()) or ()),
        environment=environment,
        credential_references=tuple(credentials),
        configmap_references=tuple(configmaps),
        field_references=tuple(field_references),
        resource_requests={str(key): str(value) for key, value in _mapping(resources.get("requests")).items()},
        resource_limits={str(key): str(value) for key, value in _mapping(resources.get("limits")).items()},
        volume_mounts=mounts,
    )


def _volumes(pod_spec: Mapping[str, Any]) -> tuple[KubernetesVolumeEvidence, ...]:
    result: list[KubernetesVolumeEvidence] = []
    for item in pod_spec.get("volumes", ()) or ():
        volume = _mapping(item)
        name = str(volume.get("name", ""))
        source_keys = [key for key in ("configMap", "secret", "persistentVolumeClaim", "emptyDir", "projected", "hostPath") if key in volume]
        source_type = source_keys[0] if source_keys else "unknown"
        source = _mapping(volume.get(source_type))
        if source_type == "persistentVolumeClaim":
            # Kubernetes uses claimName for this source, not name.  Preserve
            # None when the API object is malformed or incomplete; callers
            # must not infer a claim from the volume name.
            source_name = source.get("claimName")
        elif source_type == "secret":
            # Secret volumes use secretName; SecretKeyRef uses name and is
            # handled separately by container environment normalization.
            source_name = source.get("secretName")
        elif source_type in {"emptyDir", "projected"}:
            source_name = None
        else:
            source_name = source.get("name")
        result.append(
            KubernetesVolumeEvidence(
                name=name,
                source_type=source_type,
                source_name=str(source_name) if source_name is not None else None,
                read_only=bool(source.get("readOnly", False)),
            )
        )
    return tuple(result)


def _placement(pod_spec: Mapping[str, Any]) -> tuple[str, ...]:
    values: list[str] = []
    for key, value in _labels(pod_spec.get("nodeSelector")).items():
        values.append(f"nodeSelector:{key}={value}")
    if pod_spec.get("affinity") is not None:
        values.append("affinity:" + json.dumps(pod_spec["affinity"], sort_keys=True, separators=(",", ":")))
    if pod_spec.get("tolerations") is not None:
        values.append("tolerations:" + json.dumps(pod_spec["tolerations"], sort_keys=True, separators=(",", ":")))
    return tuple(values)


def _template(controller: Mapping[str, Any]) -> Mapping[str, Any]:
    kind = str(controller.get("kind", ""))
    if kind == "Pod":
        return controller
    return _mapping(_mapping(controller.get("spec")).get("template"))


def _selector(controller: Mapping[str, Any], template: Mapping[str, Any]) -> dict[str, str]:
    spec = _mapping(controller.get("spec"))
    selector = _mapping(spec.get("selector"))
    match_labels = selector.get("matchLabels", selector)
    if match_labels:
        return _labels(match_labels)
    return _labels(_metadata(template).get("labels"))


def _owner_names(obj: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(
        str(_mapping(item).get("name"))
        for item in _metadata(obj).get("ownerReferences", ()) or ()
        if _mapping(item).get("name")
    )


def _owner_uids(obj: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(
        str(_mapping(item).get("uid"))
        for item in _metadata(obj).get("ownerReferences", ()) or ()
        if _mapping(item).get("uid")
    )


def _indexed_task_index(obj: Mapping[str, Any]) -> int | None:
    labels = _labels(_metadata(obj).get("labels"))
    values = [
        labels[key]
        for key in ("batch.kubernetes.io/job-completion-index", "controller.kubernetes.io/job-completion-index")
        if key in labels
    ]
    if not values:
        return None
    if len(set(values)) != 1:
        raise ValueError("Pod has contradictory Indexed Job completion-index labels")
    try:
        index = int(values[0])
    except ValueError as error:
        raise ValueError("Pod completion-index label is not an integer") from error
    if index < 0:
        raise ValueError("Pod completion-index label must be non-negative")
    return index


def _container_statuses(status: Mapping[str, Any]) -> tuple[KubernetesContainerTerminationEvidence, ...]:
    values: list[KubernetesContainerTerminationEvidence] = []
    for item in status.get("containerStatuses", ()) or ():
        entry = _mapping(item)
        state_map = _mapping(entry.get("state"))
        state_name = next(iter(state_map), "UNKNOWN")
        state = _mapping(state_map.get(state_name))
        values.append(
            KubernetesContainerTerminationEvidence(
                name=str(entry.get("name", "")),
                restart_count=int(entry.get("restartCount", 0)),
                state=state_name,
                exit_code=int(state["exitCode"]) if state.get("exitCode") is not None else None,
                reason=str(state["reason"]) if state.get("reason") is not None else None,
            )
        )
    return tuple(values)


def _index_list(value: Any) -> tuple[int, ...]:
    """Parse the Kubernetes Job comma/range index representation."""

    if value in (None, ""):
        return ()
    if not isinstance(value, str):
        raise ValueError("Kubernetes indexed completion status must be a string")
    result: set[int] = set()
    for raw in value.split(","):
        part = raw.strip()
        if not part:
            raise ValueError("Kubernetes indexed completion status contains an empty index")
        if "-" in part:
            start_text, end_text = part.split("-", 1)
            try:
                start, end = int(start_text), int(end_text)
            except ValueError as error:
                raise ValueError("Kubernetes indexed completion status contains an invalid range") from error
            if start < 0 or end < start or end - start > 100000:
                raise ValueError("Kubernetes indexed completion range is invalid")
            result.update(range(start, end + 1))
        else:
            try:
                index = int(part)
            except ValueError as error:
                raise ValueError("Kubernetes indexed completion status contains an invalid index") from error
            if index < 0:
                raise ValueError("Kubernetes indexed completion index must be non-negative")
            result.add(index)
    return tuple(sorted(result))


def normalize_controller(controller: Mapping[str, Any], namespace: str) -> KubernetesControllerEvidence:
    kind = KubernetesWorkloadKind(str(controller.get("kind")))
    spec = _mapping(controller.get("spec"))
    template = _template(controller)
    template_spec = _mapping(template.get("spec"))
    status = _mapping(controller.get("status"))
    replicas = spec.get("replicas")
    if replicas is None and kind == KubernetesWorkloadKind.POD:
        replicas = 1
    return KubernetesControllerEvidence(
        kind=kind,
        name=_name(controller),
        namespace=_namespace(controller, namespace),
        api_version=str(controller.get("apiVersion", "")),
        replicas=int(replicas) if replicas is not None else None,
        completions=int(spec["completions"]) if spec.get("completions") is not None else None,
        parallelism=int(spec["parallelism"]) if spec.get("parallelism") is not None else None,
        pod_management_policy=str(spec["podManagementPolicy"]) if spec.get("podManagementPolicy") else None,
        service_name=str(spec["serviceName"]) if spec.get("serviceName") else None,
        selector=_selector(controller, template),
        template_labels=_labels(_metadata(template).get("labels")),
        containers=tuple(_container(item) for item in template_spec.get("containers", ()) or ()),
        volumes=_volumes(template_spec),
        placement_constraints=_placement(template_spec),
        restart_policy=str(template_spec["restartPolicy"]) if template_spec.get("restartPolicy") else None,
        indexed_completion_mode=(
            str(spec["completionMode"]) if spec.get("completionMode") is not None else None
        ),
        completed_indexes=_index_list(status.get("completedIndexes")),
        failed_indexes=_index_list(status.get("failedIndexes")),
        owner_references=_owner_names(controller),
        provenance=_provenance(controller, namespace),
    )


def normalize_pod(pod: Mapping[str, Any], namespace: str) -> KubernetesPodEvidence:
    spec = _mapping(pod.get("spec"))
    status = _mapping(pod.get("status"))
    name = _name(pod)
    match = re.search(r"-(\d+)$", name)
    return KubernetesPodEvidence(
        name=name,
        namespace=_namespace(pod, namespace),
        node_name=str(spec["nodeName"]) if spec.get("nodeName") else None,
        phase=str(status["phase"]) if status.get("phase") else None,
        labels=_labels(_metadata(pod).get("labels")),
        ordinal=int(match.group(1)) if match else None,
        owner_references=_owner_names(pod),
        owner_reference_uids=_owner_uids(pod),
        indexed_task_index=_indexed_task_index(pod),
        restart_count=sum(item.restart_count for item in _container_statuses(status)),
        container_statuses=_container_statuses(status),
        containers=tuple(_container(item) for item in spec.get("containers", ()) or ()),
        volumes=_volumes(spec),
        provenance=_provenance(pod, namespace),
    )


def normalize_service(service: Mapping[str, Any], namespace: str) -> KubernetesServiceEvidence:
    spec = _mapping(service.get("spec"))
    ports = tuple(
        f"{_mapping(item).get('name', '')}:{_mapping(item).get('port', '')}/{_mapping(item).get('protocol', 'TCP')}"
        for item in spec.get("ports", ()) or ()
    )
    return KubernetesServiceEvidence(
        name=_name(service),
        namespace=_namespace(service, namespace),
        cluster_ip=str(spec["clusterIP"]) if spec.get("clusterIP") not in (None, "None") else None,
        publish_not_ready_addresses=bool(spec.get("publishNotReadyAddresses", False)),
        selector=_labels(spec.get("selector")),
        ports=ports,
        provenance=_provenance(service, namespace),
    )


def _referenced_configmaps(controller: KubernetesControllerEvidence) -> dict[str, set[str]]:
    refs: dict[str, set[str]] = {}
    for container in controller.containers:
        for reference in container.configmap_references:
            refs.setdefault(reference.name, set()).add(reference.key or "")
    for volume in controller.volumes:
        if volume.source_type == "configMap" and volume.source_name:
            refs.setdefault(volume.source_name, set())
    return refs


def normalize_config_map(
    config_map: Mapping[str, Any],
    namespace: str,
    referenced_keys: set[str],
    max_bytes: int,
) -> KubernetesConfigMapEvidence:
    data = _mapping(config_map.get("data"))
    digests: dict[str, str] = {}
    sizes: dict[str, int] = {}
    bounded: dict[str, str] = {}
    for key, value in data.items():
        text = str(value)
        digests[str(key)] = hashlib.sha256(text.encode("utf-8")).hexdigest()
        sizes[str(key)] = len(text.encode("utf-8"))
        if (not referenced_keys or str(key) in referenced_keys) and sizes[str(key)] <= max_bytes:
            bounded[str(key)] = text
    return KubernetesConfigMapEvidence(
        name=_name(config_map),
        namespace=_namespace(config_map, namespace),
        referenced_keys=tuple(sorted(key for key in referenced_keys if key)),
        content_digests=digests,
        content_sizes=sizes,
        bounded_content=bounded,
        provenance=_provenance(config_map, namespace, include_data=True),
    )


def normalize_source_facts(
    controller: Mapping[str, Any],
    pods: Sequence[Mapping[str, Any]],
    services: Sequence[Mapping[str, Any]],
    config_maps: Sequence[tuple[Mapping[str, Any], set[str]]],
    namespace: str,
    max_configmap_bytes: int,
) -> KubernetesSourceFacts:
    normalized_controller = normalize_controller(controller, namespace)
    normalized_configmaps = tuple(
        normalize_config_map(item, namespace, keys, max_configmap_bytes)
        for item, keys in config_maps
    )
    provenance = (
        normalized_controller.provenance,
        *(item.provenance for item in normalized_configmaps),
        *(normalize_service(item, namespace).provenance for item in services),
        *(normalize_pod(item, namespace).provenance for item in pods),
    )
    return KubernetesSourceFacts(
        controller=normalized_controller,
        pods=tuple(normalize_pod(item, namespace) for item in pods),
        services=tuple(normalize_service(item, namespace) for item in services),
        config_maps=normalized_configmaps,
        provenance=provenance,
    )
