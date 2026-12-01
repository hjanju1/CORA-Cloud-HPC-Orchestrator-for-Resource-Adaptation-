"""Evidence-ranked workload inventory for offline fixtures and read adapters."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence


@dataclass(frozen=True)
class WorkloadInventoryItem:
    namespace: str
    kind: str
    name: str
    uid: str
    phase: str
    pod_count: int
    semantic_family: str
    ai_classification: str
    evidence: tuple[str, ...]
    reason: str
    controller_status: str = "UNVERIFIED"
    pod_names: tuple[str, ...] = ()


def _objects(payload: Mapping[str, Any]) -> Sequence[Mapping[str, Any]]:
    values = payload.get("objects", ())
    return tuple(item for item in values if isinstance(item, Mapping))


def _classify(controller: Mapping[str, Any], evidence: Mapping[str, Any]) -> tuple[str, str, tuple[str, ...]]:
    metadata = controller.get("metadata", {})
    spec = controller.get("spec", {})
    kind = str(controller.get("kind", "UNKNOWN"))
    labels = metadata.get("labels", {}) if isinstance(metadata, Mapping) else {}
    explicit = evidence.get(str(metadata.get("name", "")), {})
    if isinstance(explicit, Mapping) and explicit.get("classification"):
        return (
            str(explicit["classification"]),
            str(explicit.get("family", "UNKNOWN")),
            tuple(str(item) for item in explicit.get("reasons", ())),
        )
    if kind == "Job" and str(spec.get("completionMode", "")) == "Indexed":
        return "AI_CANDIDATE", "FIXED_INDEPENDENT", ("indexed completion mode observed", "scientific contract not yet verified")
    if kind == "Job" and str(spec.get("completionMode", "")) != "Indexed":
        return "NEEDS_EVIDENCE", "DYNAMIC_OR_UNKNOWN", ("NonIndexed Job observed", "queue/claim protocol is not present in Kubernetes metadata")
    env = str(labels.get("cora.semantic.family", ""))
    if env == "COORDINATED_MULTI_RANK":
        return "AI_VERIFIED", env, ("corroborated semantic evidence supplied",)
    return "UNKNOWN", "UNKNOWN", ("no validated scientific semantics supplied",)


def _metadata(value: Mapping[str, Any]) -> Mapping[str, Any]:
    metadata = value.get("metadata", {})
    return metadata if isinstance(metadata, Mapping) else {}


def _owner_references(value: Mapping[str, Any]) -> tuple[Mapping[str, Any], ...]:
    references = _metadata(value).get("ownerReferences", ())
    return tuple(item for item in references if isinstance(item, Mapping))


def _selector_matches(selector: Any, labels: Mapping[str, Any]) -> bool:
    if not isinstance(selector, Mapping) or not selector:
        return False
    return all(str(labels.get(key)) == str(value) for key, value in selector.items())


def _pod_controller_key(
    pod: Mapping[str, Any],
    controllers: Mapping[tuple[str, str, str], Mapping[str, Any]],
    controllers_by_uid: Mapping[tuple[str, str], tuple[str, str, str]],
) -> tuple[str, str, str] | None:
    """Resolve a Pod to one observed selectable controller.

    Direct controller owner references are authoritative.  Deployment Pods
    are commonly owned by a ReplicaSet, so a unique Deployment selector match
    is accepted as the validated higher-level controller relationship.  No
    relationship is inferred from names alone.
    """

    pod_metadata = _metadata(pod)
    namespace = str(pod_metadata.get("namespace", "UNKNOWN"))
    for owner in _owner_references(pod):
        if owner.get("controller") is False:
            continue
        owner_uid = owner.get("uid")
        if owner_uid is not None:
            direct = controllers_by_uid.get((namespace, str(owner_uid)))
            if direct is not None:
                return direct
        direct = (namespace, str(owner.get("kind", "UNKNOWN")), str(owner.get("name", "UNKNOWN")))
        if direct in controllers:
            return direct

    labels = pod_metadata.get("labels", {})
    if not isinstance(labels, Mapping):
        labels = {}
    matches = []
    for key, controller in controllers.items():
        if key[0] != namespace or key[1] not in {"Deployment", "StatefulSet"}:
            continue
        spec = controller.get("spec", {})
        spec = spec if isinstance(spec, Mapping) else {}
        selector = spec.get("selector", {})
        if isinstance(selector, Mapping) and "matchLabels" in selector:
            selector = selector.get("matchLabels")
        if _selector_matches(selector, labels):
            matches.append(key)
    return matches[0] if len(matches) == 1 else None


def discover_fixture_inventory(
    payload: Mapping[str, Any],
    *,
    semantic_evidence: Mapping[str, Any] | None = None,
) -> tuple[WorkloadInventoryItem, ...]:
    """Group controllers with their Pods without counting Pods as workloads."""

    objects = _objects(payload)
    selectable_kinds = {"Deployment", "StatefulSet", "Job", "CronJob"}
    controllers = {
        (
            str(_metadata(item).get("namespace", "UNKNOWN")),
            str(item.get("kind", "UNKNOWN")),
            str(_metadata(item).get("name", "UNKNOWN")),
        ): item
        for item in objects
        if item.get("kind") in selectable_kinds
    }
    controllers_by_uid = {
        (key[0], str(_metadata(item).get("uid"))): key
        for key, item in controllers.items()
        if _metadata(item).get("uid") is not None
    }
    evidence = semantic_evidence or {}
    pods_by_owner: dict[tuple[str, str, str], list[Mapping[str, Any]]] = {}
    for pod in objects:
        if pod.get("kind") != "Pod":
            continue
        key = _pod_controller_key(pod, controllers, controllers_by_uid)
        if key is not None:
            pods_by_owner.setdefault(key, []).append(pod)
    results: list[WorkloadInventoryItem] = []
    for controller in objects:
        kind = str(controller.get("kind", "UNKNOWN"))
        if kind == "Pod" or kind not in selectable_kinds:
            continue
        metadata = _metadata(controller)
        namespace = str(metadata.get("namespace", "UNKNOWN"))
        name = str(metadata.get("name", "UNKNOWN"))
        classification, family, reasons = _classify(controller, evidence)
        pods = pods_by_owner.get((namespace, kind, name), [])
        status = controller.get("status", {})
        phase = "SUCCEEDED" if status.get("succeeded") or status.get("completionTime") else "OBSERVED"
        if any(str(pod.get("status", {}).get("phase", "")) == "Running" for pod in pods):
            phase = "RUNNING"
        if any(str(pod.get("status", {}).get("phase", "")) == "Failed" for pod in pods):
            phase = "FAILED"
        results.append(WorkloadInventoryItem(
            namespace=namespace,
            kind=kind,
            name=name,
            uid=str(metadata.get("uid", "UNVERIFIED")),
            phase=phase,
            pod_count=len(pods),
            semantic_family=family,
            ai_classification=classification,
            evidence=reasons,
            reason="; ".join(reasons),
            controller_status="OBSERVED",
            pod_names=tuple(sorted(str(_metadata(pod).get("name", "UNKNOWN")) for pod in pods)),
        ))
    return tuple(sorted(results, key=lambda item: (item.namespace, item.kind, item.name)))

