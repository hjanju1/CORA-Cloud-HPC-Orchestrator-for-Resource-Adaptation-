"""Read-only Kubernetes source adapter for CORA-01."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from cora.core.canonical import canonical_json_bytes
from cora.core.enums import (
    CoordinationType,
    DecompositionKind,
    SynchronizationType,
)
from cora.core.models import (
    CloudWorkloadSnapshot,
    ExecutionObjectObservation,
    ParallelismDescriptor,
    ResourceCapability,
    SourceCapabilityPassport,
)

from .client import KubernetesReadClient, KubernetesSourceError
from .models import KubernetesDiscoveryRequest, KubernetesDiscoveryResult
from .normalize import _referenced_configmaps, normalize_controller, normalize_source_facts


class KubernetesSourceAdapter:
    """Discover one explicitly selected Kubernetes workload without mutation."""

    ADAPTER_VERSION = "cora.kubernetes-source/v1"

    def __init__(self, client: KubernetesReadClient, *, adapter_version: str = ADAPTER_VERSION) -> None:
        self._client = client
        self._adapter_version = adapter_version

    def discover(self, scope: KubernetesDiscoveryRequest | str | None = None) -> CloudWorkloadSnapshot:
        return self.discover_with_evidence(self._request(scope)).snapshot

    def discover_with_evidence(
        self,
        request: KubernetesDiscoveryRequest,
    ) -> KubernetesDiscoveryResult:
        if request.include_events:
            raise KubernetesSourceError("event discovery is not part of the CORA-01 read contract")

        self._client.read_namespace(request.namespace)
        if request.workload_name is not None:
            controller = self._client.get_workload(
                request.namespace,
                request.workload_kind,
                request.workload_name,
            )
            controllers = [controller] if controller is not None else []
        else:
            controllers = list(
                self._client.list_workloads(
                    request.namespace,
                    request.workload_kind,
                    request.label_selector,
                )
            )
        if not controllers:
            raise KubernetesSourceError("selected Kubernetes workload was not found")
        if len(controllers) != 1:
            raise KubernetesSourceError(
                "bounded discovery must resolve exactly one workload; refine the selector"
            )
        controller = controllers[0]
        if not isinstance(controller, dict) and not hasattr(controller, "get"):
            raise KubernetesSourceError("client returned a non-mapping workload")

        normalized_controller = normalize_controller(controller, request.namespace)
        selector = ",".join(
            f"{key}={value}" for key, value in sorted(normalized_controller.selector.items())
        ) or request.label_selector
        if normalized_controller.kind.value == "Pod":
            pods = [controller]
        else:
            pods = list(self._client.list_pods(request.namespace, selector))
        services = list(self._client.list_services(request.namespace, selector))

        config_maps: list[tuple[dict[str, Any], set[str]]] = []
        if request.include_configmaps:
            for name, keys in _referenced_configmaps(normalized_controller).items():
                config_map = self._client.read_config_map(request.namespace, name)
                if config_map is not None:
                    config_maps.append((dict(config_map), keys))

        captured_at = datetime.now(timezone.utc)
        facts = normalize_source_facts(
            controller=controller,
            pods=pods,
            services=services,
            config_maps=config_maps,
            namespace=request.namespace,
            max_configmap_bytes=request.max_configmap_bytes,
        )
        snapshot = self._snapshot(facts, captured_at, request)
        return KubernetesDiscoveryResult(snapshot=snapshot, facts=facts)

    def capabilities(self) -> SourceCapabilityPassport:
        """Return source-side read/discovery facts only, never target facts."""

        return SourceCapabilityPassport(
            passport_id="kubernetes-source-read-only/v1",
            platform="kubernetes",
            captured_at=datetime.now(timezone.utc),
            compute=ResourceCapability(available=None, metadata={"observation": "source-only"}),
            networking=ResourceCapability(available=True, metadata={"observation": "service-and-pod-network-facts"}),
            storage=ResourceCapability(available=True, metadata={"observation": "volume-reference-facts"}),
            provider_metadata={
                "adapter_version": self._adapter_version,
                "access_mode": "READ_ONLY",
                "supported_controller_types": "Job,CronJob,StatefulSet,Deployment,Pod",
            },
        )

    @staticmethod
    def _request(scope: KubernetesDiscoveryRequest | str | None) -> KubernetesDiscoveryRequest:
        if isinstance(scope, KubernetesDiscoveryRequest):
            return scope
        if isinstance(scope, str):
            parts = scope.split("/", 2)
            if len(parts) == 3:
                namespace, kind, name = parts
                return KubernetesDiscoveryRequest(
                    namespace=namespace,
                    workload_kind=kind,
                    workload_name=name,
                )
        raise ValueError("discover requires KubernetesDiscoveryRequest or namespace/kind/name scope")

    def _snapshot(
        self,
        facts: Any,
        captured_at: datetime,
        request: KubernetesDiscoveryRequest,
    ) -> CloudWorkloadSnapshot:
        controller = facts.controller
        containers = controller.containers
        for pod in facts.pods:
            containers = containers + pod.containers
        images = tuple(sorted({item.image for item in containers if item.image}))
        commands = tuple(
            sorted(
                {
                    " ".join(item.command)
                    for item in containers
                    if item.command
                }
            )
        )
        arguments = tuple(
            sorted({" ".join(item.args) for item in containers if item.args})
        )
        environment: dict[str, str] = {}
        requests: dict[str, str] = {}
        limits: dict[str, str] = {}
        for container in containers:
            for key, value in container.environment.items():
                environment.setdefault(key, value)
            for key, value in container.resource_requests.items():
                requests[f"{container.name}/{key}"] = value
            for key, value in container.resource_limits.items():
                limits[f"{container.name}/{key}"] = value

        volumes = tuple(
            sorted(
                {
                    f"{item.name}:{item.source_type}:{item.source_name or ''}"
                    for item in controller.volumes
                }
            )
        )
        placement = controller.placement_constraints
        service_names = tuple(sorted(item.name for item in facts.services))
        execution_objects = (
            ExecutionObjectObservation(
                kind=controller.kind.value,
                name=controller.name,
                metadata={"namespace": controller.namespace},
            ),
            *(
                ExecutionObjectObservation(
                    kind="Pod",
                    name=item.name,
                    metadata={
                        "namespace": item.namespace,
                        "node_name": item.node_name or "",
                        "phase": item.phase or "",
                    },
                )
                for item in facts.pods
            ),
        )
        parallelism_hints = self._parallelism_hints(facts, environment, commands, arguments)
        source_metadata = {
            "normalization_version": "cora.kubernetes-normalization/v1",
            "controller_kind": controller.kind.value,
            "controller_name": controller.name,
            "kubernetes_facts": canonical_json_bytes(facts.model_dump(mode="python")).decode("utf-8"),
            "capture_selector": json.dumps(
                {
                    "namespace": request.namespace,
                    "kind": request.workload_kind.value,
                    "name": request.workload_name,
                    "label_selector": request.label_selector,
                },
                sort_keys=True,
                separators=(",", ":"),
            ),
        }
        return CloudWorkloadSnapshot(
            snapshot_id=f"kubernetes:{controller.namespace}:{controller.kind.value}:{controller.name}",
            source_platform="kubernetes",
            source_adapter=self._adapter_version,
            captured_at=captured_at,
            workload_identity=controller.name,
            namespace_or_scope=controller.namespace,
            execution_objects=execution_objects,
            container_images=images,
            commands=commands,
            arguments=arguments,
            environment_metadata=environment,
            resource_requests=requests,
            resource_limits=limits,
            volumes=volumes,
            services_or_endpoints=service_names,
            placement_constraints=placement,
            parallelism_hints=parallelism_hints,
            artifact_references=tuple(sorted(item.name for item in facts.config_maps)),
            source_metadata=source_metadata,
        )

    @staticmethod
    def _parallelism_hints(
        facts: Any,
        environment: dict[str, str],
        commands: tuple[str, ...],
        arguments: tuple[str, ...],
    ) -> ParallelismDescriptor | None:
        world_size = _integer(environment.get("WORLD_SIZE"))
        has_rank = "RANK" in environment or any("RANK=" in item for item in arguments + commands)
        has_rendezvous = "MASTER_ADDR" in environment and "MASTER_PORT" in environment
        has_collective_signal = bool(
            environment.get("TORCH_DISTRIBUTED_BACKEND")
            or environment.get("BACKEND")
            or any(token in " ".join(commands + arguments).lower() for token in ("torch.distributed", "torchrun", "mpirun", "mpiexec"))
        )
        if world_size is None or world_size < 2 or not has_rank:
            return None
        return ParallelismDescriptor(
            decomposition_kind=DecompositionKind.RANK_TOPOLOGY,
            cardinality_known=True,
            fixture_or_observed_cardinality=world_size,
            rank_topology_required=True,
            coordinated_startup_required=has_rendezvous,
            collective_communication_required=has_collective_signal,
            coordination_type=CoordinationType.COLLECTIVE if has_collective_signal else CoordinationType.NONE,
            synchronization_type=SynchronizationType.NONE,
        )


def _integer(value: str | None) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None
