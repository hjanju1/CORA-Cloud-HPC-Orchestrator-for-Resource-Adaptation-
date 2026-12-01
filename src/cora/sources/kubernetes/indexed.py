"""Read-only Indexed Job observation and source-handoff assessment.

The observer consumes the existing Kubernetes source adapter and hands its
validated evidence to the W2-A1 indexed planner. It never mutates Kubernetes
and never authorizes or submits target work.
"""

from __future__ import annotations

from enum import Enum
import hashlib
from typing import Iterable, Sequence

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from cora.core.canonical import canonical_json_bytes

from cora.orchestration import (
    IndexedCompletionRecord,
    IndexedCompletionStatus,
    IndexedTaskPlan,
    IndexedTaskSpec,
    IndexedWorkloadContract,
    build_indexed_task_plan,
    indexed_contract_hash,
    verify_indexed_results,
)

from .adapter import KubernetesSourceAdapter
from .models import (
    KubernetesDiscoveryRequest,
    KubernetesDiscoveryResult,
    KubernetesWorkloadKind,
)


class IndexedObservationError(RuntimeError):
    """Raised when Indexed Job evidence cannot be safely normalized."""


class IndexedTaskScientificStatus(str, Enum):
    VALIDATED_COMPLETED = "VALIDATED_COMPLETED"
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    FAILED = "FAILED"
    RETRYABLE = "RETRYABLE"
    UNKNOWN = "UNKNOWN"


class IndexedTaskInputBinding(BaseModel):
    """Explicit source input and expected-output identity for one task."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    task_index: int = Field(ge=0)
    logical_task_id: str = Field(min_length=1)
    input_identity: str = Field(min_length=1)
    input_reference: str = Field(min_length=1)
    expected_output_identity: str = Field(min_length=1)
    output_relative_path: str = Field(min_length=1)

    @field_validator("input_reference")
    @classmethod
    def _absolute_input_reference(cls, value: str) -> str:
        if not value.startswith("/") or ".." in value.split("/"):
            raise ValueError("input_reference must be a safe absolute target path")
        if any(char in value for char in ("\x00", ";", "|", "&", "`", "\\", "\n", "\r", " ", ":")):
            raise ValueError("input_reference contains unsafe path characters")
        return value

    @field_validator("output_relative_path")
    @classmethod
    def _relative_output_path(cls, value: str) -> str:
        if value.startswith("/") or ".." in value.split("/"):
            raise ValueError("output_relative_path must be safe and relative")
        if any(char in value for char in ("\x00", ";", "|", "&", "`", "\\", "\n", "\r", " ", ":")):
            raise ValueError("output_relative_path contains unsafe characters")
        return value


class IndexedTaskObservation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    task_index: int = Field(ge=0)
    logical_task_id: str = Field(min_length=1)
    input_identity: str = Field(min_length=1)
    expected_output_identity: str = Field(min_length=1)
    kubernetes_state: str = Field(min_length=1)
    scientific_status: IndexedTaskScientificStatus
    pod_names: tuple[str, ...] = ()
    pod_uids: tuple[str, ...] = ()
    active_kubernetes_owner: bool = False
    ownership_verified: bool = False
    controller_completed_index: bool = False
    controller_failed_index: bool = False
    findings: tuple[str, ...] = ()


class IndexedHandoffReadiness(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str
    validated_completed_indexes: tuple[int, ...] = ()
    eligible_target_indexes: tuple[int, ...] = ()
    active_kubernetes_indexes: tuple[int, ...] = ()
    uncertain_ownership_indexes: tuple[int, ...] = ()
    scientific_unknown_indexes: tuple[int, ...] = ()
    findings: tuple[str, ...] = ()


class IndexedKubernetesObservation(BaseModel):
    """Complete source observation handed to the generic indexed planner."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora-kubernetes-indexed-observation-v1"
    run_id: str = Field(min_length=1)
    cluster_identity: str = Field(min_length=1)
    discovery: KubernetesDiscoveryResult
    contract: IndexedWorkloadContract
    task_observations: tuple[IndexedTaskObservation, ...]
    completion_records: tuple[IndexedCompletionRecord, ...] = ()
    task_plan: IndexedTaskPlan
    handoff: IndexedHandoffReadiness
    evidence_findings: tuple[str, ...] = ()
    evidence_hash: str = Field(min_length=64, max_length=64)

    @model_validator(mode="after")
    def _bind_run(self) -> "IndexedKubernetesObservation":
        if self.contract.run_id != self.run_id or self.task_plan.run_id != self.run_id:
            raise ValueError("indexed observation run bindings are inconsistent")
        return self


def build_indexed_task_bindings(
    bindings: Sequence[IndexedTaskInputBinding],
    *,
    cardinality: int,
) -> tuple[IndexedTaskInputBinding, ...]:
    """Require explicit, complete task-to-input evidence."""

    if cardinality < 1:
        raise IndexedObservationError("Indexed Job cardinality must be positive")
    ordered = tuple(sorted(bindings, key=lambda item: item.task_index))
    indexes = tuple(item.task_index for item in ordered)
    if indexes != tuple(range(cardinality)):
        raise IndexedObservationError("task-to-input evidence must cover every logical index exactly once")
    if len({item.logical_task_id for item in ordered}) != cardinality:
        raise IndexedObservationError("logical task IDs must be unique")
    if len({item.input_identity for item in ordered}) != cardinality:
        raise IndexedObservationError("input identities must be unique")
    if len({item.expected_output_identity for item in ordered}) != cardinality:
        raise IndexedObservationError("expected output identities must be unique")
    return ordered


class KubernetesIndexedJobObserver:
    """Observe one explicitly selected Indexed Job through the existing adapter."""

    def __init__(self, adapter: KubernetesSourceAdapter) -> None:
        self._adapter = adapter

    def observe(
        self,
        request: KubernetesDiscoveryRequest,
        *,
        run_id: str,
        cluster_identity: str = "UNVERIFIED",
        task_bindings: Sequence[IndexedTaskInputBinding],
        container_reference: str,
        dataset_identity: str,
        model_identity: str,
        source_contract_hash: str,
        output_root: str,
        completion_records: Sequence[IndexedCompletionRecord] = (),
        retryable_indexes: Iterable[int] = (),
        expected_controller_uid: str | None = None,
        expected_controller_generation: int | None = None,
        expected_controller_resource_version: str | None = None,
    ) -> IndexedKubernetesObservation:
        discovery = self._adapter.discover_with_evidence(request)
        controller = discovery.facts.controller
        if controller.kind is not KubernetesWorkloadKind.JOB:
            raise IndexedObservationError("selected workload is not a Kubernetes Job")
        if controller.indexed_completion_mode != "Indexed":
            raise IndexedObservationError("Kubernetes Job does not declare completionMode=Indexed")
        if controller.completions is None or controller.completions < 1:
            raise IndexedObservationError("Indexed Job completions are unresolved")
        if controller.parallelism is not None and controller.parallelism < 1:
            raise IndexedObservationError("Indexed Job parallelism is invalid")
        expected_indexes = set(range(controller.completions))
        completed_indexes = set(controller.completed_indexes)
        failed_indexes = set(controller.failed_indexes)
        if not completed_indexes <= expected_indexes or not failed_indexes <= expected_indexes:
            raise IndexedObservationError("Kubernetes Job completion indexes are outside the declared cardinality")
        if completed_indexes & failed_indexes:
            raise IndexedObservationError("Kubernetes Job completedIndexes and failedIndexes overlap")
        provenance = controller.provenance
        self._validate_expected_identity(
            provenance.uid,
            provenance.generation,
            provenance.resource_version,
            expected_controller_uid,
            expected_controller_generation,
            expected_controller_resource_version,
        )
        cardinality = controller.completions
        bindings = build_indexed_task_bindings(task_bindings, cardinality=cardinality)
        task_specs = tuple(
            IndexedTaskSpec(
                task_index=item.task_index,
                logical_task_id=item.logical_task_id,
                input_identity=item.input_identity,
                input_reference=item.input_reference,
                output_relative_path=item.output_relative_path,
                metadata={
                    "input_identity": item.input_identity,
                    "expected_output_identity": item.expected_output_identity,
                },
            )
            for item in bindings
        )
        contract = IndexedWorkloadContract(
            run_id=run_id,
            workload_id=controller.name,
            namespace_or_scope=controller.namespace,
            controller_kind=controller.kind.value,
            controller_name=controller.name,
            task_cardinality=cardinality,
            tasks=task_specs,
            container_reference=container_reference,
            dataset_identity=dataset_identity,
            model_identity=model_identity,
            source_contract_hash=source_contract_hash,
            cpu_request=self._resource(controller, "requests", "cpu"),
            memory_request=self._resource(controller, "requests", "memory"),
            cpu_limit=self._resource(controller, "limits", "cpu"),
            memory_limit=self._resource(controller, "limits", "memory"),
            output_root=output_root,
            source_evidence_references=(
                f"kubernetes:{controller.namespace}:{controller.kind.value}:{controller.name}",
            ),
        )
        contract_hash = indexed_contract_hash(contract)
        source_records = tuple(completion_records)
        findings: set[str] = set()
        valid_records: list[IndexedCompletionRecord] = []
        for record in source_records:
            if record.execution_origin.value != "KUBERNETES_SOURCE":
                findings.add(f"NON_SOURCE_COMPLETION_RECORD:{record.task_index}")
                continue
            if record.contract_hash != contract_hash:
                findings.add(f"COMPLETION_CONTRACT_HASH_MISMATCH:{record.task_index}")
                continue
            check = verify_indexed_results(contract, (record,), required_indexes=(record.task_index,))
            if check.status == "PASS":
                valid_records.append(record)
            else:
                findings.update(check.findings)

        task_plan = build_indexed_task_plan(contract, source_records)
        findings.update(task_plan.findings)
        retryable = set(retryable_indexes)
        if not retryable <= set(range(cardinality)):
            findings.add("RETRYABLE_INDEX_OUT_OF_DOMAIN")

        observations: list[IndexedTaskObservation] = []
        active: set[int] = set()
        uncertain: set[int] = set()
        scientific_unknown: set[int] = set()
        valid_by_index = {record.task_index: record for record in valid_records}
        pods_by_index: dict[int, list[object]] = {}
        for pod in discovery.facts.pods:
            if pod.indexed_task_index is None:
                uncertain.update(range(cardinality))
                findings.add(f"POD_INDEX_UNRESOLVED:{pod.name}")
                continue
            pods_by_index.setdefault(pod.indexed_task_index, []).append(pod)
            if pod.indexed_task_index >= cardinality:
                findings.add(f"POD_INDEX_OUT_OF_DOMAIN:{pod.indexed_task_index}")
                uncertain.add(pod.indexed_task_index)
                continue
            if (
                controller.provenance.uid is None
                or controller.provenance.uid not in pod.owner_reference_uids
                or controller.name not in pod.owner_references
            ):
                uncertain.add(pod.indexed_task_index)
                findings.add(f"POD_OWNER_MISMATCH:{pod.name}")

        for binding in bindings:
            pods = pods_by_index.get(binding.task_index, [])
            if len(pods) > 1:
                uncertain.add(binding.task_index)
                findings.add(f"DUPLICATE_PODS_FOR_INDEX:{binding.task_index}")
            phases = {pod.phase for pod in pods}
            if phases & {"Pending", "Running", "Unknown", None}:
                active.add(binding.task_index)
            if binding.task_index in valid_by_index:
                scientific = IndexedTaskScientificStatus.VALIDATED_COMPLETED
            elif binding.task_index in active:
                scientific = IndexedTaskScientificStatus.RUNNING if "Running" in phases else IndexedTaskScientificStatus.PENDING
            elif binding.task_index in controller.failed_indexes or "Failed" in phases:
                scientific = IndexedTaskScientificStatus.RETRYABLE if binding.task_index in retryable else IndexedTaskScientificStatus.FAILED
            elif binding.task_index in controller.completed_indexes or "Succeeded" in phases:
                scientific = IndexedTaskScientificStatus.UNKNOWN
                scientific_unknown.add(binding.task_index)
                findings.add(f"SCIENTIFIC_COMPLETION_UNVERIFIED:{binding.task_index}")
            else:
                scientific = IndexedTaskScientificStatus.PENDING
            observations.append(
                IndexedTaskObservation(
                    task_index=binding.task_index,
                    logical_task_id=binding.logical_task_id,
                    input_identity=binding.input_identity,
                    expected_output_identity=binding.expected_output_identity,
                    kubernetes_state=("SUCCEEDED" if binding.task_index in controller.completed_indexes or "Succeeded" in phases else next(iter(phases), "PENDING")),
                    scientific_status=scientific,
                    pod_names=tuple(pod.name for pod in pods),
                    pod_uids=tuple(pod.provenance.uid for pod in pods if pod.provenance.uid),
                    active_kubernetes_owner=binding.task_index in active,
                    ownership_verified=binding.task_index not in uncertain,
                    controller_completed_index=binding.task_index in controller.completed_indexes,
                    controller_failed_index=binding.task_index in controller.failed_indexes,
                    findings=tuple(sorted(item for item in findings if item.endswith(str(binding.task_index)))),
                )
            )

        blocked_indexes = active | uncertain | scientific_unknown
        if active:
            findings.add("ACTIVE_KUBERNETES_OWNERSHIP")
        if uncertain:
            findings.add("UNCERTAIN_KUBERNETES_OWNERSHIP")
        if scientific_unknown:
            findings.add("SCIENTIFIC_COMPLETION_EVIDENCE_REQUIRED")
        eligible = tuple(
            index for index in task_plan.remaining_indexes
            if index not in blocked_indexes
        )
        if findings or task_plan.status != "PLANNED":
            task_plan = task_plan.model_copy(update={
                "status": "BLOCKED",
                "findings": tuple(sorted(findings)),
            })
        handoff = IndexedHandoffReadiness(
            status="READY" if not blocked_indexes and not findings else "BLOCKED",
            validated_completed_indexes=task_plan.validated_completed_indexes,
            eligible_target_indexes=eligible,
            active_kubernetes_indexes=tuple(sorted(active)),
            uncertain_ownership_indexes=tuple(sorted(uncertain)),
            scientific_unknown_indexes=tuple(sorted(scientific_unknown)),
            findings=tuple(sorted(findings)),
        )
        evidence_hash = hashlib.sha256(
            canonical_json_bytes({
                "run_id": run_id,
                "controller": controller.model_dump(mode="python"),
                "tasks": [item.model_dump(mode="python") for item in observations],
                "completion_records": [item.model_dump(mode="python") for item in source_records],
                "handoff": handoff.model_dump(mode="python"),
            })
        ).hexdigest()
        return IndexedKubernetesObservation(
            run_id=run_id,
            cluster_identity=cluster_identity,
            discovery=discovery,
            contract=contract,
            task_observations=tuple(observations),
            completion_records=source_records,
            task_plan=task_plan,
            handoff=handoff,
            evidence_findings=tuple(sorted(findings)),
            evidence_hash=evidence_hash,
        )

    @staticmethod
    def _validate_expected_identity(
        uid: str | None,
        generation: int | None,
        resource_version: str | None,
        expected_uid: str | None,
        expected_generation: int | None,
        expected_resource_version: str | None,
    ) -> None:
        if expected_uid is not None and uid != expected_uid:
            raise IndexedObservationError("controller UID changed since the approved source evidence")
        if expected_generation is not None and generation != expected_generation:
            raise IndexedObservationError("controller generation changed since the approved source evidence")
        if expected_resource_version is not None and resource_version != expected_resource_version:
            raise IndexedObservationError("controller resourceVersion changed since the approved source evidence")

    @staticmethod
    def _resource(controller, kind: str, name: str) -> str:
        for container in controller.containers:
            value = getattr(container, f"resource_{kind}", {}).get(name)
            if value is not None:
                return value
        return "UNRESOLVED"
