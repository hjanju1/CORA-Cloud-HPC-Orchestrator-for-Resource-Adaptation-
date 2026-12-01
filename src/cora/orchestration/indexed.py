"""Generic fixed-independent task contracts and verification.

The contracts in this module model logical task identity independently of
Kubernetes pod names and Slurm array IDs.  They are intentionally workload
neutral: a fixed cardinality is supplied by validated source evidence and is
never assumed to be a particular benchmark size.
"""

from __future__ import annotations

from enum import Enum
import hashlib
import json
from pathlib import Path
import re
from typing import Any, Iterable, Mapping, Sequence

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.models import CloudWorkloadSnapshot


INDEXED_ORCHESTRATION_SCHEMA = "cora-indexed-independent-orchestration-v1"
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_SAFE_PATH_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._/-+@=")
_COMMAND_PLACEHOLDERS = {
    "{input_path}",
    "{output_path}",
    "{task_index}",
    "{logical_task_id}",
    "{retry_identity}",
}


class IndexedContractError(ValueError):
    """Raised when fixed-independent evidence cannot be safely normalized."""


class IndexedCompletionStatus(str, Enum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    RETRYABLE = "RETRYABLE"
    UNKNOWN = "UNKNOWN"


class IndexedExecutionOrigin(str, Enum):
    KUBERNETES_SOURCE = "KUBERNETES_SOURCE"
    SLURM_ARRAY = "SLURM_ARRAY"


def _sha256(value: str | None) -> str | None:
    if value is None:
        return None
    if not _SHA256.fullmatch(value):
        raise ValueError("value must be a lowercase SHA-256 digest")
    return value


def _safe_path(value: str, *, absolute: bool = True) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("path must be a non-empty string")
    if absolute and not value.startswith("/"):
        raise ValueError("path must be absolute")
    if "\x00" in value or any(char not in _SAFE_PATH_CHARS for char in value):
        raise ValueError("path contains unsafe characters")
    parts = value.split("/")
    if ".." in parts:
        raise ValueError("path traversal is not permitted")
    return value


def _safe_relative_path(value: str) -> str:
    if not isinstance(value, str) or not value or value.startswith("/"):
        raise ValueError("task output path must be non-empty and relative")
    return _safe_path(value, absolute=False)


class IndexedTaskSpec(BaseModel):
    """One source logical task and its deterministic input/output identity."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    task_index: int = Field(ge=0)
    logical_task_id: str = Field(min_length=1)
    input_identity: str | None = None
    input_reference: str = Field(min_length=1)
    output_relative_path: str = Field(min_length=1)
    metadata: dict[str, str] = Field(default_factory=dict)

    _input_reference = field_validator("input_reference")(_safe_path)
    _output_relative_path = field_validator("output_relative_path")(_safe_relative_path)


class IndexedWorkloadContract(BaseModel):
    """Evidence-backed source contract for a fixed independent workload."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = INDEXED_ORCHESTRATION_SCHEMA
    run_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    namespace_or_scope: str = Field(min_length=1)
    controller_kind: str = Field(min_length=1)
    controller_name: str = Field(min_length=1)
    task_cardinality: int = Field(ge=1)
    tasks: tuple[IndexedTaskSpec, ...]
    container_reference: str = Field(min_length=1)
    container_sha256: str | None = None
    dataset_identity: str = Field(min_length=1)
    model_identity: str = Field(min_length=1)
    source_contract_hash: str = Field(min_length=64, max_length=64)
    cpu_request: str = Field(min_length=1)
    memory_request: str = Field(min_length=1)
    cpu_limit: str | None = None
    memory_limit: str | None = None
    output_root: str = Field(min_length=1)
    aggregation_required: bool = False
    completion_criteria: tuple[str, ...] = ("RESULT_STATUS_PASS", "RESULT_IDENTITY_MATCH")
    application_command_template: tuple[str, ...] = (
        "python",
        "-m",
        "app.worker",
        "{input_path}",
        "{output_path}",
        "{task_index}",
    )
    input_container_path: str = "/input"
    output_container_path: str = "/outputs"
    source_evidence_references: tuple[str, ...] = ()

    _container_sha256 = field_validator("container_sha256")(_sha256)
    _source_contract_hash = field_validator("source_contract_hash")(_sha256)
    _output_root = field_validator("output_root")(_safe_path)
    _input_container_path = field_validator("input_container_path")(_safe_path)
    _output_container_path = field_validator("output_container_path")(_safe_path)

    @field_validator("application_command_template")
    @classmethod
    def _validate_command_template(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value or any(not isinstance(token, str) or not token for token in value):
            raise ValueError("application command template must contain non-empty tokens")
        for token in value:
            if "{" in token or "}" in token:
                if token not in _COMMAND_PLACEHOLDERS:
                    raise ValueError(f"unsupported command placeholder: {token}")
        return value

    @model_validator(mode="after")
    def _validate_task_domain(self) -> "IndexedWorkloadContract":
        indexes = [task.task_index for task in self.tasks]
        expected = list(range(self.task_cardinality))
        if indexes != expected:
            raise ValueError("tasks must cover the complete zero-based logical index domain in order")
        ids = [task.logical_task_id for task in self.tasks]
        if len(ids) != len(set(ids)):
            raise ValueError("logical task IDs must be unique")
        return self


def build_indexed_contract_from_snapshot(
    snapshot: CloudWorkloadSnapshot,
    *,
    run_id: str | None = None,
    tasks: Sequence[IndexedTaskSpec],
    container_reference: str,
    dataset_identity: str,
    model_identity: str,
    source_contract_hash: str,
    output_root: str,
    completion_criteria: Sequence[str] = ("RESULT_STATUS_PASS", "RESULT_IDENTITY_MATCH"),
    application_command_template: Sequence[str] = (
        "python",
        "-m",
        "app.worker",
        "{input_path}",
        "{output_path}",
        "{task_index}",
    ),
) -> IndexedWorkloadContract:
    """Build the indexed contract from a captured Kubernetes snapshot.

    Task identities and scientific dependencies remain explicit inputs because
    a Pod phase alone is not sufficient completion evidence.
    """

    if snapshot.source_platform.lower() != "kubernetes":
        raise IndexedContractError("indexed source contract requires a Kubernetes snapshot")
    hints = snapshot.parallelism_hints
    if hints is None or hints.fixture_or_observed_cardinality is None:
        raise IndexedContractError("fixed-independent cardinality is not present in source evidence")
    decomposition = getattr(hints.decomposition_kind, "value", hints.decomposition_kind)
    if decomposition not in {"FIXED_PARTITIONS", "FIXED_INDEPENDENT"}:
        raise IndexedContractError("source evidence is not a fixed-independent workload")
    cardinality = int(hints.fixture_or_observed_cardinality)
    if len(tasks) != cardinality:
        raise IndexedContractError("explicit task evidence does not match source cardinality")
    controller = snapshot.execution_objects[0] if snapshot.execution_objects else None
    if controller is None:
        raise IndexedContractError("source controller identity is missing")
    return IndexedWorkloadContract(
        run_id=run_id or snapshot.snapshot_id,
        workload_id=snapshot.workload_identity,
        namespace_or_scope=snapshot.namespace_or_scope or "UNKNOWN",
        controller_kind=controller.kind,
        controller_name=controller.name,
        task_cardinality=cardinality,
        tasks=tuple(tasks),
        container_reference=container_reference,
        dataset_identity=dataset_identity,
        model_identity=model_identity,
        source_contract_hash=source_contract_hash,
        cpu_request=snapshot.resource_requests.get("worker/cpu", "UNRESOLVED"),
        memory_request=snapshot.resource_requests.get("worker/memory", "UNRESOLVED"),
        cpu_limit=snapshot.resource_limits.get("worker/cpu"),
        memory_limit=snapshot.resource_limits.get("worker/memory"),
        output_root=output_root,
        completion_criteria=tuple(completion_criteria),
        application_command_template=tuple(application_command_template),
        source_evidence_references=(snapshot.snapshot_id,),
    )


class IndexedCompletionRecord(BaseModel):
    """One completion observation, including its scientific result binding."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    task_index: int = Field(ge=0)
    logical_task_id: str = Field(min_length=1)
    status: IndexedCompletionStatus
    execution_origin: IndexedExecutionOrigin
    result_path: str | None = None
    result_sha256: str | None = None
    expected_output_identity: str | None = None
    input_identity: str = Field(min_length=1)
    dataset_identity: str = Field(min_length=1)
    model_identity: str = Field(min_length=1)
    contract_hash: str = Field(min_length=64, max_length=64)
    verified: bool = False
    authoritative: bool = True
    attempt: int = Field(default=1, ge=1)
    evidence_reference: str = Field(min_length=1)

    @field_validator("result_path")
    @classmethod
    def _validate_result_path(cls, value: str | None) -> str | None:
        return _safe_path(value) if value is not None else None

    _result_sha256 = field_validator("result_sha256")(_sha256)
    _contract_hash = field_validator("contract_hash")(_sha256)


class IndexedTaskPlan(BaseModel):
    """The source-completed/target-remaining partition for one run."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = INDEXED_ORCHESTRATION_SCHEMA
    run_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    contract_hash: str = Field(min_length=64, max_length=64)
    required_indexes: tuple[int, ...]
    validated_completed_indexes: tuple[int, ...] = ()
    remaining_indexes: tuple[int, ...] = ()
    failed_indexes: tuple[int, ...] = ()
    retryable_indexes: tuple[int, ...] = ()
    task_to_input: dict[str, str] = Field(default_factory=dict)
    task_to_output: dict[str, str] = Field(default_factory=dict)
    task_to_retry_identity: dict[str, str] = Field(default_factory=dict)
    status: str = "PLANNED"
    findings: tuple[str, ...] = ()
    completion_evidence_references: tuple[str, ...] = ()

    _contract_hash = field_validator("contract_hash")(_sha256)

    @model_validator(mode="after")
    def _validate_partition(self) -> "IndexedTaskPlan":
        required = set(self.required_indexes)
        completed = set(self.validated_completed_indexes)
        remaining = set(self.remaining_indexes)
        if completed & remaining:
            raise ValueError("validated completed and remaining task sets must be disjoint")
        if completed | remaining != required:
            raise ValueError("required tasks must equal validated completed union remaining")
        if not all(index >= 0 for index in required):
            raise ValueError("task indexes must be non-negative")
        if not set(self.retryable_indexes) <= remaining:
            raise ValueError("retryable tasks must be a subset of remaining tasks")
        if not set(self.failed_indexes) <= remaining:
            raise ValueError("failed tasks must be a subset of remaining tasks")
        return self


class IndexedScientificVerification(BaseModel):
    """Fail-closed scientific coverage and identity verification result."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = INDEXED_ORCHESTRATION_SCHEMA
    run_id: str = Field(min_length=1)
    workload_id: str = Field(min_length=1)
    contract_hash: str = Field(min_length=64, max_length=64)
    status: str
    required_indexes: tuple[int, ...]
    source_completed_indexes: tuple[int, ...] = ()
    hpc_completed_indexes: tuple[int, ...] = ()
    missing_indexes: tuple[int, ...] = ()
    duplicate_indexes: tuple[int, ...] = ()
    failed_indexes: tuple[int, ...] = ()
    findings: tuple[str, ...] = ()
    aggregate_status: str = "NOT_APPLICABLE"
    verified_result_hashes: dict[str, str] = Field(default_factory=dict)

    _contract_hash = field_validator("contract_hash")(_sha256)


def indexed_contract_hash(contract: IndexedWorkloadContract) -> str:
    """Hash the source contract without adding a self-referential field."""

    return sha256_digest(contract.model_dump(mode="python", exclude={"schema"}))


def indexed_task_plan_hash(plan: IndexedTaskPlan) -> str:
    return sha256_digest(plan.model_dump(mode="python"))


def build_indexed_task_plan(
    contract: IndexedWorkloadContract,
    completion_records: Sequence[IndexedCompletionRecord],
) -> IndexedTaskPlan:
    """Resolve source-completed work and target-eligible work.

    A retryable failure may coexist with a later verified completion.  Two
    accepted verified completions for one logical task are contradictory and
    block planning rather than being silently deduplicated.
    """

    contract_hash = indexed_contract_hash(contract)
    by_index: dict[int, list[IndexedCompletionRecord]] = {}
    findings: set[str] = set()
    task_by_index = {task.task_index: task for task in contract.tasks}
    for record in completion_records:
        by_index.setdefault(record.task_index, []).append(record)
        expected = task_by_index.get(record.task_index)
        if record.run_id != contract.run_id or record.workload_id != contract.workload_id:
            findings.add("CROSS_RUN_COMPLETION_EVIDENCE")
        if expected is None:
            findings.add("COMPLETION_INDEX_OUT_OF_DOMAIN")
            continue
        expected_input_identity = expected.input_identity or expected.input_reference
        if record.logical_task_id != expected.logical_task_id or record.input_identity != expected_input_identity:
            findings.add(f"TASK_IDENTITY_MISMATCH:{record.task_index}")
        if record.contract_hash != contract_hash:
            findings.add("SOURCE_CONTRACT_HASH_MISMATCH")
        if record.dataset_identity != contract.dataset_identity or record.model_identity != contract.model_identity:
            findings.add(f"SCIENTIFIC_IDENTITY_MISMATCH:{record.task_index}")
        expected_output_identity = expected.metadata.get("expected_output_identity")
        if expected_output_identity is not None and record.expected_output_identity != expected_output_identity:
            findings.add(f"OUTPUT_IDENTITY_MISMATCH:{record.task_index}")
        if record.status is IndexedCompletionStatus.COMPLETED and (
            not record.verified or record.result_path is None or record.result_sha256 is None
        ):
            findings.add(f"UNVERIFIED_COMPLETION:{record.task_index}")
        if record.status is IndexedCompletionStatus.UNKNOWN:
            findings.add(f"UNKNOWN_COMPLETION:{record.task_index}")

    completed: list[int] = []
    failed: list[int] = []
    retryable: list[int] = []
    for index in range(contract.task_cardinality):
        records = by_index.get(index, [])
        accepted = [
            record for record in records
            if record.status is IndexedCompletionStatus.COMPLETED and record.verified and record.authoritative
        ]
        if len(accepted) > 1:
            findings.add(f"DUPLICATE_ACCEPTED_COMPLETION:{index}")
        if len(accepted) == 1 and not any(
            record.authoritative and record.status is IndexedCompletionStatus.UNKNOWN for record in records
        ):
            completed.append(index)
        elif any(record.status is IndexedCompletionStatus.FAILED for record in records):
            failed.append(index)
        elif any(record.status is IndexedCompletionStatus.RETRYABLE for record in records):
            retryable.append(index)

    required = tuple(range(contract.task_cardinality))
    completed_set = set(completed)
    remaining = tuple(index for index in required if index not in completed_set)
    status = "BLOCKED" if findings else "PLANNED"
    return IndexedTaskPlan(
        run_id=contract.run_id,
        workload_id=contract.workload_id,
        contract_hash=contract_hash,
        required_indexes=required,
        validated_completed_indexes=tuple(completed),
        remaining_indexes=remaining,
        failed_indexes=tuple(index for index in failed if index in remaining),
        retryable_indexes=tuple(index for index in retryable if index in remaining),
        task_to_input={str(task.task_index): task.input_reference for task in contract.tasks},
        task_to_output={
            str(task.task_index): f"{contract.output_root.rstrip('/')}/{task.output_relative_path}"
            for task in contract.tasks
        },
        task_to_retry_identity={
            str(index): f"{contract.run_id}:{index}:attempt-{max((record.attempt for record in by_index.get(index, ())), default=0) + 1}"
            for index in remaining
        },
        status=status,
        findings=tuple(sorted(findings)),
        completion_evidence_references=tuple(sorted(record.evidence_reference for record in completion_records)),
    )


def verify_indexed_results(
    contract: IndexedWorkloadContract,
    result_records: Sequence[IndexedCompletionRecord],
    *,
    required_indexes: Iterable[int] | None = None,
    aggregate_path: str | None = None,
    aggregate_sha256: str | None = None,
    aggregate_indexes: Iterable[int] | None = None,
) -> IndexedScientificVerification:
    """Verify actual local result files without reading private input data."""

    required = tuple(sorted(set(required_indexes if required_indexes is not None else range(contract.task_cardinality))))
    contract_hash = indexed_contract_hash(contract)
    findings: set[str] = set()
    by_index: dict[int, list[IndexedCompletionRecord]] = {}
    source: set[int] = set()
    hpc: set[int] = set()
    failed: set[int] = set()
    hashes: dict[str, str] = {}
    task_by_index = {task.task_index: task for task in contract.tasks}

    for record in result_records:
        by_index.setdefault(record.task_index, []).append(record)
        expected = task_by_index.get(record.task_index)
        if record.run_id != contract.run_id or record.workload_id != contract.workload_id:
            findings.add("CROSS_RUN_RESULT_EVIDENCE")
        if expected is None:
            findings.add(f"RESULT_INDEX_OUT_OF_DOMAIN:{record.task_index}")
            continue
        expected_input_identity = expected.input_identity or expected.input_reference
        if record.logical_task_id != expected.logical_task_id or record.input_identity != expected_input_identity:
            findings.add(f"RESULT_TASK_IDENTITY_MISMATCH:{record.task_index}")
        if record.contract_hash != contract_hash:
            findings.add("RESULT_CONTRACT_HASH_MISMATCH")
        if record.dataset_identity != contract.dataset_identity or record.model_identity != contract.model_identity:
            findings.add(f"RESULT_SCIENTIFIC_IDENTITY_MISMATCH:{record.task_index}")
        expected_output_identity = expected.metadata.get("expected_output_identity")
        if expected_output_identity is not None and record.expected_output_identity != expected_output_identity:
            findings.add(f"RESULT_OUTPUT_IDENTITY_MISMATCH:{record.task_index}")
        if record.status is not IndexedCompletionStatus.COMPLETED or not record.verified:
            failed.add(record.task_index)
            findings.add(f"RESULT_NOT_VERIFIED:{record.task_index}")
            continue
        if record.result_path is None or record.result_sha256 is None:
            findings.add(f"RESULT_FILE_BINDING_MISSING:{record.task_index}")
            continue
        path = Path(record.result_path)
        try:
            if path.is_symlink() or not path.is_file():
                findings.add(f"RESULT_FILE_NOT_REGULAR:{record.task_index}")
                continue
            actual = _file_sha256(path)
        except OSError:
            findings.add(f"RESULT_FILE_UNREADABLE:{record.task_index}")
            continue
        if actual != record.result_sha256:
            findings.add(f"RESULT_HASH_MISMATCH:{record.task_index}")
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            findings.add(f"RESULT_PAYLOAD_INVALID:{record.task_index}")
            continue
        if not _result_payload_matches(payload, contract, record):
            findings.add(f"RESULT_PAYLOAD_IDENTITY_MISMATCH:{record.task_index}")
            continue
        hashes[str(record.task_index)] = actual
        (source if record.execution_origin is IndexedExecutionOrigin.KUBERNETES_SOURCE else hpc).add(record.task_index)

    duplicates = tuple(sorted(index for index, values in by_index.items() if len(values) > 1))
    if duplicates:
        findings.update(f"DUPLICATE_RESULT:{index}" for index in duplicates)
    missing = tuple(index for index in required if index not in source | hpc)
    if missing:
        findings.add("REQUIRED_RESULT_COVERAGE_INCOMPLETE")

    aggregate_status = "NOT_APPLICABLE"
    if aggregate_path is not None or aggregate_sha256 is not None or aggregate_indexes is not None:
        aggregate_status = "BLOCKED"
        if aggregate_path is None or aggregate_sha256 is None or aggregate_indexes is None:
            findings.add("AGGREGATION_BINDING_INCOMPLETE")
        else:
            aggregate_file = Path(aggregate_path)
            if aggregate_file.is_symlink() or not aggregate_file.is_file():
                findings.add("AGGREGATE_FILE_NOT_REGULAR")
            else:
                try:
                    actual_aggregate = _file_sha256(aggregate_file)
                except OSError:
                    actual_aggregate = None
                if actual_aggregate != aggregate_sha256:
                    findings.add("AGGREGATE_HASH_MISMATCH")
                if tuple(sorted(set(aggregate_indexes))) != required:
                    findings.add("AGGREGATE_TASK_COVERAGE_MISMATCH")
                if actual_aggregate == aggregate_sha256 and tuple(sorted(set(aggregate_indexes))) == required:
                    aggregate_status = "PASS"
    elif contract.aggregation_required:
        aggregate_status = "BLOCKED"
        findings.add("AGGREGATION_EVIDENCE_REQUIRED")

    return IndexedScientificVerification(
        run_id=contract.run_id,
        workload_id=contract.workload_id,
        contract_hash=contract_hash,
        status="PASS" if not findings else "BLOCKED",
        required_indexes=required,
        source_completed_indexes=tuple(sorted(source)),
        hpc_completed_indexes=tuple(sorted(hpc)),
        missing_indexes=missing,
        duplicate_indexes=duplicates,
        failed_indexes=tuple(sorted(failed)),
        findings=tuple(sorted(findings)),
        aggregate_status=aggregate_status,
        verified_result_hashes=hashes,
    )


def _result_payload_matches(
    payload: Any,
    contract: IndexedWorkloadContract,
    record: IndexedCompletionRecord,
) -> bool:
    expected_output_identity = record.expected_output_identity
    required = (
        ("expected_output_identity", expected_output_identity),
    ) if expected_output_identity is not None else ()
    return isinstance(payload, Mapping) and all(
        payload.get(key) == expected
        for key, expected in (
            ("status", "PASS"),
            ("run_id", contract.run_id),
            ("workload_id", contract.workload_id),
            ("task_index", record.task_index),
            ("logical_task_id", record.logical_task_id),
            ("input_identity", record.input_identity),
            ("dataset_identity", contract.dataset_identity),
            ("model_identity", contract.model_identity),
            ("contract_hash", indexed_contract_hash(contract)),
        ) + required
    )


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
