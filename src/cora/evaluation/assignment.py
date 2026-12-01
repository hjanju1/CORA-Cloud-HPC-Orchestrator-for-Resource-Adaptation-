"""Deterministic, workload-agnostic multi-worker assignment metadata."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Any, Sequence

from cora.core.canonical import canonical_json_bytes


ASSIGNMENT_VERSION = "cora-evaluation-assignment-v1"


def _sha256_text(value: str) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _validated_item_ids(item_ids: Sequence[str]) -> tuple[str, ...]:
    if isinstance(item_ids, (str, bytes)):
        raise ValueError("item_ids must be a sequence of non-empty strings")
    values = tuple(item_ids)
    if not values or any(not isinstance(item, str) or not item.strip() for item in values):
        raise ValueError("item_ids must contain at least one non-empty string")
    if len(set(values)) != len(values):
        raise ValueError("item_ids must be unique")
    return values


def assign_items(item_ids: Sequence[str], worker_count: int, worker_index: int) -> tuple[str, ...]:
    """Assign input ordinals to one worker using stable ordinal modulo N."""

    values = _validated_item_ids(item_ids)
    if type(worker_count) is not int or worker_count <= 0:
        raise ValueError("worker_count must be a positive integer")
    if type(worker_index) is not int or not 0 <= worker_index < worker_count:
        raise ValueError("worker_index must be in [0, worker_count)")
    return tuple(item for ordinal, item in enumerate(values) if ordinal % worker_count == worker_index)


def _assignment_payload(
    *, assignment_version: str, input_manifest_hash: str, worker_count: int,
    worker_index: int, item_ids: Sequence[str],
) -> dict[str, Any]:
    return {
        "assignment_version": assignment_version,
        "input_manifest_hash": input_manifest_hash,
        "worker_count": worker_count,
        "worker_index": worker_index,
        "item_ids": list(item_ids),
    }


@dataclass(frozen=True)
class AssignmentMetadata:
    assignment_version: str
    input_manifest_hash: str
    worker_count: int
    worker_index: int
    item_ids: tuple[str, ...]
    assignment_hash: str

    def to_mapping(self) -> dict[str, Any]:
        return {
            "assignment_version": self.assignment_version,
            "input_manifest_hash": self.input_manifest_hash,
            "worker_count": self.worker_count,
            "worker_index": self.worker_index,
            "item_ids": list(self.item_ids),
            "assignment_hash": self.assignment_hash,
        }


def build_assignment_metadata(
    item_ids: Sequence[str], input_manifest_hash: str, worker_count: int, worker_index: int,
    *, assignment_version: str = ASSIGNMENT_VERSION,
) -> AssignmentMetadata:
    """Build a self-hashed manifest for one deterministic worker assignment."""

    values = _validated_item_ids(item_ids)
    if not _sha256_text(input_manifest_hash):
        raise ValueError("input_manifest_hash must be a lowercase SHA-256 digest")
    assigned = assign_items(values, worker_count, worker_index)
    if not isinstance(assignment_version, str) or not assignment_version:
        raise ValueError("assignment_version must be non-empty")
    payload = _assignment_payload(
        assignment_version=assignment_version,
        input_manifest_hash=input_manifest_hash,
        worker_count=worker_count,
        worker_index=worker_index,
        item_ids=assigned,
    )
    assignment_hash = hashlib.sha256(canonical_json_bytes(payload)).hexdigest()
    return AssignmentMetadata(
        assignment_version=assignment_version,
        input_manifest_hash=input_manifest_hash,
        worker_count=worker_count,
        worker_index=worker_index,
        item_ids=assigned,
        assignment_hash=assignment_hash,
    )


def validate_assignment_metadata(
    metadata: AssignmentMetadata, input_item_ids: Sequence[str], input_manifest_hash: str,
) -> None:
    """Fail closed when a manifest is not the assignment for its input and worker."""

    expected = build_assignment_metadata(
        input_item_ids, input_manifest_hash, metadata.worker_count, metadata.worker_index,
        assignment_version=metadata.assignment_version,
    )
    if metadata != expected:
        raise ValueError("assignment metadata does not match input, worker, or hash")
