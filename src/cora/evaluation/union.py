"""Fail-closed union verification for deterministic independent workers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Mapping, Sequence

from .assignment import AssignmentMetadata, build_assignment_metadata


RecordValidator = Callable[[Mapping[str, Any]], bool]


@dataclass(frozen=True)
class UnionVerification:
    status: str
    expected_item_count: int
    observed_item_count: int
    worker_count: int
    errors: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return self.status == "PASS"

    def to_mapping(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "union_verification": self.status,
            "expected_item_count": self.expected_item_count,
            "observed_item_count": self.observed_item_count,
            "worker_count": self.worker_count,
            "errors": list(self.errors),
        }


def _fail(expected: int, worker_count: int, errors: list[str], observed: int = 0) -> UnionVerification:
    return UnionVerification("FAIL", expected, observed, worker_count, tuple(errors))


def verify_union(
    expected_item_ids: Sequence[str],
    worker_manifests: Sequence[Mapping[str, Any]],
    *,
    input_manifest_hash: str,
    worker_count: int,
    item_id_field: str = "id",
    record_validator: RecordValidator | None = None,
) -> UnionVerification:
    """Verify complete, disjoint worker output manifests.

    The verifier intentionally does not know a workload ID. Scientific field
    validation is supplied by ``record_validator`` so the same union contract
    can be used for arbitrary independent item workloads.
    """

    errors: list[str] = []
    try:
        expected = tuple(expected_item_ids)
        if not expected or len(set(expected)) != len(expected):
            errors.append("expected item IDs are empty or duplicated")
        if type(worker_count) is not int or worker_count <= 0:
            errors.append("worker_count must be positive")
        if not isinstance(item_id_field, str) or not item_id_field:
            errors.append("item_id_field must be non-empty")
        if len(worker_manifests) != worker_count:
            errors.append("missing or extra worker result manifest")
    except (TypeError, ValueError):
        return _fail(0, worker_count if isinstance(worker_count, int) else 0, ["invalid union inputs"])
    if errors:
        return _fail(len(expected), worker_count, errors)

    seen_workers: set[int] = set()
    seen_items: list[str] = []
    for manifest_number, manifest in enumerate(worker_manifests):
        try:
            raw_assignment = manifest["assignment"]
            metadata = AssignmentMetadata(
                assignment_version=raw_assignment["assignment_version"],
                input_manifest_hash=raw_assignment["input_manifest_hash"],
                worker_count=raw_assignment["worker_count"],
                worker_index=raw_assignment["worker_index"],
                item_ids=tuple(raw_assignment["item_ids"]),
                assignment_hash=raw_assignment["assignment_hash"],
            )
            results = manifest["results"]
            if not isinstance(results, Sequence) or isinstance(results, (str, bytes)):
                raise ValueError("results must be a sequence")
        except (KeyError, TypeError, ValueError):
            errors.append(f"worker manifest {manifest_number} is malformed")
            continue
        if metadata.worker_index in seen_workers:
            errors.append(f"duplicate worker result for index {metadata.worker_index}")
        seen_workers.add(metadata.worker_index)
        if metadata.worker_index < 0 or metadata.worker_index >= worker_count:
            errors.append(f"worker index {metadata.worker_index} is out of range")
            continue
        try:
            expected_metadata = build_assignment_metadata(
                expected, input_manifest_hash, worker_count, metadata.worker_index,
                assignment_version=metadata.assignment_version,
            )
        except ValueError:
            errors.append(f"worker {metadata.worker_index} assignment inputs are invalid")
            continue
        if metadata != expected_metadata:
            if metadata.input_manifest_hash != input_manifest_hash:
                errors.append(f"worker {metadata.worker_index} input manifest mismatch")
            if metadata.assignment_hash != expected_metadata.assignment_hash:
                errors.append(f"worker {metadata.worker_index} assignment hash mismatch")
            if metadata.item_ids != expected_metadata.item_ids:
                errors.append(f"worker {metadata.worker_index} assigned item set mismatch")
            if metadata.worker_count != worker_count:
                errors.append(f"worker {metadata.worker_index} worker count mismatch")
        assigned = set(metadata.item_ids)
        result_ids: list[str] = []
        for result_number, result in enumerate(results):
            if not isinstance(result, Mapping):
                errors.append(f"worker {metadata.worker_index} result {result_number} is not an object")
                continue
            item_id = result.get(item_id_field)
            if not isinstance(item_id, str) or not item_id:
                errors.append(f"worker {metadata.worker_index} result {result_number} has invalid item ID")
                continue
            result_ids.append(item_id)
            if record_validator is not None:
                try:
                    valid = bool(record_validator(result))
                except Exception:
                    valid = False
                if not valid:
                    errors.append(f"worker {metadata.worker_index} result {item_id} failed scientific validation")
        if len(result_ids) != len(set(result_ids)):
            errors.append(f"worker {metadata.worker_index} contains duplicate result items")
        if set(result_ids) != assigned:
            errors.append(f"worker {metadata.worker_index} result set does not match assignment")
        seen_items.extend(result_ids)

    if seen_workers != set(range(worker_count)):
        errors.append("worker result manifest set is incomplete")
    if len(seen_items) != len(set(seen_items)):
        errors.append("union contains duplicate item IDs")
    if set(seen_items) != set(expected):
        errors.append("union has missing or unexpected item IDs")
    return UnionVerification(
        "PASS" if not errors else "FAIL", len(expected), len(seen_items), worker_count, tuple(errors)
    )
