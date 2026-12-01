"""Generic dynamic-independent input and worker assignment contracts.

This module materializes runtime cardinality from a verified input artifact.
It intentionally does not implement queue claiming or work stealing: the
assignment is deterministic and each worker receives an explicit disjoint
subset of logical inputs.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any, Mapping, Sequence

from pydantic import Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.errors import CORAValidationError
from cora.core.models import FrozenModel
from cora.evaluation.assignment import AssignmentMetadata, build_assignment_metadata, validate_assignment_metadata
from cora.evaluation.union import RecordValidator, UnionVerification, verify_union
from cora.planning.partition import LogicalWorkUnit, PartitionPlanMode, WorkPartitionPlan
from cora.planning.validation import validate_work_partition_plan
from cora.analysis.semantic import SemanticAnalysisResult
from cora.core.enums import DecompositionKind, DependencyType
from cora.planning.requirements import resolved_semantic_values


class DynamicInputItem(FrozenModel):
    logical_index: int = Field(ge=0)
    input_identity: str = Field(min_length=1)
    expected_output_identity: str = Field(min_length=1)


class DynamicInputManifest(FrozenModel):
    manifest_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    input_reference: str = Field(min_length=1)
    input_sha256: str = Field(min_length=64, max_length=64)
    items: tuple[DynamicInputItem, ...] = Field(min_length=1)
    model_identity: str | None = None
    model_revision: str | None = None
    scientific_contract_id: str | None = None
    scientific_contract_hash: str | None = None
    created_at: datetime
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _sha256 = field_validator("input_sha256", "scientific_contract_hash", "canonical_hash")
    def _digest(cls, value: str | None) -> str | None:
        if value is None:
            return value
        if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
            raise ValueError("dynamic manifest digests must be lowercase SHA-256 values")
        return value

    _utc = field_validator("created_at")
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("dynamic manifest timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


class DynamicWorkerAssignment(FrozenModel):
    worker_index: int = Field(ge=0)
    worker_count: int = Field(ge=1)
    item_ids: tuple[str, ...] = ()
    assignment_hash: str = Field(min_length=64, max_length=64)
    assignment_version: str = Field(min_length=1)
    input_manifest_hash: str = Field(min_length=64, max_length=64)


class DynamicAssignmentManifest(FrozenModel):
    manifest_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    input_manifest_id: str = Field(min_length=1)
    input_manifest_hash: str = Field(min_length=64, max_length=64)
    worker_count: int = Field(ge=1)
    workers: tuple[DynamicWorkerAssignment, ...] = Field(min_length=1)
    assignment_strategy: str = "ORDINAL_MODULO"
    created_at: datetime
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _sha256 = field_validator("input_manifest_hash", "canonical_hash")
    def _digest(cls, value: str | None) -> str | None:
        if value is None:
            return value
        if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
            raise ValueError("assignment manifest digests must be lowercase SHA-256 values")
        return value

    _utc = field_validator("created_at")
    def _time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("assignment manifest timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


def dynamic_input_manifest_hash(manifest: DynamicInputManifest) -> str:
    return sha256_digest(manifest.model_dump(mode="python", exclude={"canonical_hash"}))


def dynamic_assignment_manifest_hash(manifest: DynamicAssignmentManifest) -> str:
    return sha256_digest(manifest.model_dump(mode="python", exclude={"canonical_hash"}))


def materialize_jsonl_input(
    source: str | Path | bytes,
    *,
    run_id: str,
    source_snapshot_id: str,
    input_reference: str,
    expected_sha256: str | None = None,
    item_id_field: str = "id",
    expected_output_id_field: str | None = None,
    model_identity: str | None = None,
    model_revision: str | None = None,
    scientific_contract_id: str | None = None,
    scientific_contract_hash: str | None = None,
    created_at: datetime | None = None,
) -> DynamicInputManifest:
    """Materialize IDs/cardinality from exact JSONL bytes.

    ``expected_output_id_field`` is explicit because an arbitrary JSONL input
    cannot establish its output identity by itself.  Application adapters may
    supply the field defined by their scientific contract.
    """

    raw = Path(source).read_bytes() if isinstance(source, (str, Path)) else bytes(source)
    if not expected_output_id_field:
        raise CORAValidationError("expected output identity mapping is required")
    items: list[DynamicInputItem] = []
    seen: set[str] = set()
    for line_number, raw_line in enumerate(raw.splitlines(), start=1):
        if not raw_line.strip():
            raise CORAValidationError(f"blank JSONL input line at {line_number}")
        try:
            payload = json.loads(raw_line.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CORAValidationError(f"invalid JSONL input at line {line_number}") from exc
        if not isinstance(payload, Mapping):
            raise CORAValidationError(f"JSONL input line {line_number} is not an object")
        item_id = payload.get(item_id_field)
        output_id = payload.get(expected_output_id_field)
        if not isinstance(item_id, str) or not item_id:
            raise CORAValidationError(f"missing input identity at line {line_number}")
        if not isinstance(output_id, str) or not output_id:
            raise CORAValidationError(f"missing expected output identity at line {line_number}")
        if item_id in seen:
            raise CORAValidationError(f"duplicate input identity: {item_id}")
        seen.add(item_id)
        items.append(DynamicInputItem(
            logical_index=len(items),
            input_identity=item_id,
            expected_output_identity=output_id,
        ))
    if not items:
        raise CORAValidationError("dynamic input contains no items")
    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None and digest != expected_sha256:
        raise CORAValidationError(
            f"dynamic input SHA-256 mismatch: expected {expected_sha256}, got {digest}"
        )
    manifest = DynamicInputManifest(
        manifest_id="dynamic-input-" + sha256_digest({
            "run_id": run_id,
            "source_snapshot_id": source_snapshot_id,
            "input_reference": input_reference,
            "input_sha256": digest,
            "items": [item.model_dump(mode="python") for item in items],
        })[:24],
        run_id=run_id,
        source_snapshot_id=source_snapshot_id,
        input_reference=input_reference,
        input_sha256=digest,
        items=tuple(items),
        model_identity=model_identity,
        model_revision=model_revision,
        scientific_contract_id=scientific_contract_id,
        scientific_contract_hash=scientific_contract_hash,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return manifest.model_copy(update={"canonical_hash": dynamic_input_manifest_hash(manifest)})


def materialize_dynamic_partition(
    result: SemanticAnalysisResult,
    input_manifest: DynamicInputManifest,
    *,
    created_at: datetime | None = None,
) -> WorkPartitionPlan:
    values = resolved_semantic_values(result)
    if values.get("decomposition.kind") != DecompositionKind.DYNAMIC_ITEMS.value:
        raise CORAValidationError("dynamic materialization requires DYNAMIC_ITEMS semantics")
    if values.get("dependency.type") != DependencyType.INDEPENDENT.value:
        raise CORAValidationError("dynamic worker materialization requires independent dependencies")
    if values.get("requirements.independent_partitionability") is not True:
        raise CORAValidationError("dynamic worker materialization requires resolved independence")
    base = __import__("cora.planning.partition", fromlist=["plan_work_partitions"]).plan_work_partitions(
        result, created_at=created_at
    )
    units = tuple(
        LogicalWorkUnit(
            unit_id=f"dynamic-{item.logical_index:06d}-{item.input_identity}",
            logical_index=item.logical_index,
            input_reference=item.input_identity,
            metadata={"expected_output_identity": item.expected_output_identity},
        )
        for item in input_manifest.items
    )
    plan = base.model_copy(update={
        "plan_id": f"dynamic-partition-{input_manifest.manifest_id}",
        "mode": PartitionPlanMode.INDEPENDENT_UNITS,
        "cardinality_known": False,
        "observed_or_fixture_cardinality": len(units),
        "logical_units": units,
        "blocking_reasons": (),
        "created_at": created_at or base.created_at,
        "planner_version": "cora.work-partition/dynamic-materialization-v1",
    })
    validate_work_partition_plan(plan)
    return plan


def build_dynamic_assignment_manifest(
    input_manifest: DynamicInputManifest,
    *,
    worker_count: int,
    assignment_strategy: str = "ORDINAL_MODULO",
    created_at: datetime | None = None,
) -> DynamicAssignmentManifest:
    if type(worker_count) is not int or worker_count <= 0:
        raise CORAValidationError("worker_count must be positive")
    if assignment_strategy not in {"ORDINAL_MODULO", "CONTIGUOUS_GROUPS"}:
        raise CORAValidationError("unsupported dynamic assignment strategy")
    item_ids = tuple(item.input_identity for item in input_manifest.items)
    workers = tuple(
        _contiguous_worker_assignment(
            item_ids,
            input_manifest.input_sha256,
            worker_count,
            worker_index,
        )
        if assignment_strategy == "CONTIGUOUS_GROUPS"
        else _worker_assignment(build_assignment_metadata(
            item_ids,
            input_manifest.input_sha256,
            worker_count,
            worker_index,
        ))
        for worker_index in range(worker_count)
    )
    manifest = DynamicAssignmentManifest(
        manifest_id="dynamic-assignment-" + sha256_digest({
            "input_manifest": input_manifest.manifest_id,
            "input_hash": input_manifest.input_sha256,
            "worker_count": worker_count,
            "assignment_strategy": assignment_strategy,
            "workers": [worker.model_dump(mode="python") for worker in workers],
        })[:24],
        run_id=input_manifest.run_id,
        source_snapshot_id=input_manifest.source_snapshot_id,
        input_manifest_id=input_manifest.manifest_id,
        input_manifest_hash=input_manifest.input_sha256,
        worker_count=worker_count,
        workers=workers,
        assignment_strategy=assignment_strategy,
        created_at=created_at or datetime.now(timezone.utc),
    )
    return manifest.model_copy(update={"canonical_hash": dynamic_assignment_manifest_hash(manifest)})


def validate_dynamic_assignment_manifest(
    input_manifest: DynamicInputManifest,
    assignment_manifest: DynamicAssignmentManifest,
) -> None:
    if assignment_manifest.run_id != input_manifest.run_id or assignment_manifest.source_snapshot_id != input_manifest.source_snapshot_id:
        raise CORAValidationError("dynamic assignment is bound to a different run or source snapshot")
    if assignment_manifest.input_manifest_id != input_manifest.manifest_id:
        raise CORAValidationError("dynamic assignment input manifest mismatch")
    if assignment_manifest.input_manifest_hash != input_manifest.input_sha256:
        raise CORAValidationError("dynamic assignment input SHA-256 mismatch")
    if assignment_manifest.canonical_hash is not None and assignment_manifest.canonical_hash != dynamic_assignment_manifest_hash(assignment_manifest):
        raise CORAValidationError("dynamic assignment canonical hash mismatch")
    if len(assignment_manifest.workers) != assignment_manifest.worker_count:
        raise CORAValidationError("dynamic assignment worker set is incomplete")
    if assignment_manifest.assignment_strategy not in {"ORDINAL_MODULO", "CONTIGUOUS_GROUPS"}:
        raise CORAValidationError("unsupported dynamic assignment strategy")
    item_ids = tuple(item.input_identity for item in input_manifest.items)
    seen: set[int] = set()
    for worker in assignment_manifest.workers:
        if worker.worker_index in seen:
            raise CORAValidationError("duplicate dynamic worker index")
        seen.add(worker.worker_index)
        if assignment_manifest.assignment_strategy == "ORDINAL_MODULO":
            metadata = AssignmentMetadata(
                assignment_version=worker.assignment_version,
                input_manifest_hash=worker.input_manifest_hash,
                worker_count=worker.worker_count,
                worker_index=worker.worker_index,
                item_ids=worker.item_ids,
                assignment_hash=worker.assignment_hash,
            )
            try:
                validate_assignment_metadata(metadata, item_ids, input_manifest.input_sha256)
            except ValueError as exc:
                raise CORAValidationError(str(exc)) from exc
        else:
            expected = _contiguous_worker_assignment(
                item_ids,
                input_manifest.input_sha256,
                worker.worker_count,
                worker.worker_index,
            )
            if worker != expected:
                raise CORAValidationError("contiguous dynamic assignment does not match input or worker")
    if seen != set(range(assignment_manifest.worker_count)):
        raise CORAValidationError("dynamic assignment worker indexes are not contiguous")


def verify_dynamic_worker_results(
    input_manifest: DynamicInputManifest,
    assignment_manifest: DynamicAssignmentManifest,
    worker_manifests: tuple[Mapping[str, Any], ...] | list[Mapping[str, Any]],
    *,
    item_id_field: str = "id",
    record_validator: RecordValidator | None = None,
) -> UnionVerification:
    """Verify complete disjoint dynamic results using the shared union gate."""

    validate_dynamic_assignment_manifest(input_manifest, assignment_manifest)
    if assignment_manifest.assignment_strategy == "CONTIGUOUS_GROUPS":
        return _verify_contiguous_worker_results(
            input_manifest,
            assignment_manifest,
            worker_manifests,
            item_id_field=item_id_field,
            record_validator=record_validator,
        )
    return verify_union(
        tuple(item.input_identity for item in input_manifest.items),
        worker_manifests,
        input_manifest_hash=input_manifest.input_sha256,
        worker_count=assignment_manifest.worker_count,
        item_id_field=item_id_field,
        record_validator=record_validator,
    )


def _verify_contiguous_worker_results(
    input_manifest: DynamicInputManifest,
    assignment_manifest: DynamicAssignmentManifest,
    worker_manifests: tuple[Mapping[str, Any], ...] | list[Mapping[str, Any]],
    *,
    item_id_field: str,
    record_validator: RecordValidator | None,
) -> UnionVerification:
    """Verify results against the already validated contiguous assignment.

    ``verify_union`` intentionally validates the ordinal-modulo assignment
    metadata it was originally designed for.  Contiguous groups are equally
    generic, but their assignment hash and item boundaries are produced by
    CORA's contiguous planner, so the verifier must compare each result set to
    that immutable manifest rather than reconstructing modulo metadata.
    """

    expected_ids = tuple(item.input_identity for item in input_manifest.items)
    errors: list[str] = []
    if len(worker_manifests) != assignment_manifest.worker_count:
        errors.append("missing or extra worker result manifest")

    expected_by_index = {worker.worker_index: worker for worker in assignment_manifest.workers}
    seen_workers: set[int] = set()
    seen_items: list[str] = []
    for manifest_number, manifest in enumerate(worker_manifests):
        try:
            raw_assignment = manifest["assignment"]
            worker_index = raw_assignment["worker_index"]
            results = manifest["results"]
            if not isinstance(worker_index, int) or not isinstance(results, Sequence) or isinstance(results, (str, bytes)):
                raise ValueError("malformed worker manifest")
        except (KeyError, TypeError, ValueError):
            errors.append(f"worker manifest {manifest_number} is malformed")
            continue

        if worker_index in seen_workers:
            errors.append(f"duplicate worker result for index {worker_index}")
        seen_workers.add(worker_index)
        expected_worker = expected_by_index.get(worker_index)
        if expected_worker is None:
            errors.append(f"worker index {worker_index} is out of range")
            continue

        if (
            tuple(raw_assignment.get("item_ids", ())) != expected_worker.item_ids
            or raw_assignment.get("assignment_hash") != expected_worker.assignment_hash
            or raw_assignment.get("worker_count") != expected_worker.worker_count
            or raw_assignment.get("input_manifest_hash") != expected_worker.input_manifest_hash
        ):
            errors.append(f"worker {worker_index} assignment does not match immutable manifest")

        assigned = set(expected_worker.item_ids)
        result_ids: list[str] = []
        for result_number, result in enumerate(results):
            if not isinstance(result, Mapping):
                errors.append(f"worker {worker_index} result {result_number} is not an object")
                continue
            item_id = result.get(item_id_field)
            if not isinstance(item_id, str) or not item_id:
                errors.append(f"worker {worker_index} result {result_number} has invalid item ID")
                continue
            result_ids.append(item_id)
            if record_validator is not None:
                try:
                    valid = bool(record_validator(result))
                except Exception:
                    valid = False
                if not valid:
                    errors.append(f"worker {worker_index} result {item_id} failed scientific validation")
        if len(result_ids) != len(set(result_ids)):
            errors.append(f"worker {worker_index} contains duplicate result items")
        if set(result_ids) != assigned:
            errors.append(f"worker {worker_index} result set does not match assignment")
        seen_items.extend(result_ids)

    if seen_workers != set(expected_by_index):
        errors.append("worker result manifest set is incomplete")
    if len(seen_items) != len(set(seen_items)):
        errors.append("union contains duplicate item IDs")
    if set(seen_items) != set(expected_ids):
        errors.append("union has missing or unexpected item IDs")
    return UnionVerification(
        "PASS" if not errors else "FAIL",
        len(expected_ids),
        len(seen_items),
        assignment_manifest.worker_count,
        tuple(errors),
    )


def _worker_assignment(
    metadata: AssignmentMetadata,
    *,
    assignment_strategy: str = "ORDINAL_MODULO",
) -> DynamicWorkerAssignment:
    return DynamicWorkerAssignment(
        worker_index=metadata.worker_index,
        worker_count=metadata.worker_count,
        item_ids=metadata.item_ids,
        assignment_hash=metadata.assignment_hash,
        assignment_version=(
            "cora-evaluation-assignment-contiguous-v1"
            if assignment_strategy == "CONTIGUOUS_GROUPS"
            else metadata.assignment_version
        ),
        input_manifest_hash=metadata.input_manifest_hash,
    )


def _contiguous_worker_assignment(
    item_ids: tuple[str, ...],
    input_manifest_hash: str,
    worker_count: int,
    worker_index: int,
) -> DynamicWorkerAssignment:
    """Build one deterministic contiguous group for ordered result assembly."""

    if not 0 <= worker_index < worker_count:
        raise CORAValidationError("dynamic worker index is outside the assignment")
    group_size = (len(item_ids) + worker_count - 1) // worker_count
    start = worker_index * group_size
    assigned = item_ids[start : min(start + group_size, len(item_ids))]
    payload = {
        "assignment_version": "cora-evaluation-assignment-contiguous-v1",
        "input_manifest_hash": input_manifest_hash,
        "worker_count": worker_count,
        "worker_index": worker_index,
        "item_ids": list(assigned),
    }
    assignment_hash = hashlib.sha256(json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")).hexdigest()
    return DynamicWorkerAssignment(
        worker_index=worker_index,
        worker_count=worker_count,
        item_ids=assigned,
        assignment_hash=assignment_hash,
        assignment_version="cora-evaluation-assignment-contiguous-v1",
        input_manifest_hash=input_manifest_hash,
    )
