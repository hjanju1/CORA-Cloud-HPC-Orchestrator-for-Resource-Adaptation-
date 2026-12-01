from __future__ import annotations

from cora.evaluation.assignment import assign_items, build_assignment_metadata
from cora.evaluation.union import verify_union


HASH = "a" * 64


def _manifests(items: list[str], worker_count: int) -> list[dict]:
    manifests = []
    for worker_index in range(worker_count):
        assignment = build_assignment_metadata(items, HASH, worker_count, worker_index)
        manifests.append({
            "assignment": assignment.to_mapping(),
            "results": [{"id": item, "status": "completed"} for item in assignment.item_ids],
        })
    return manifests


def test_assignment_is_deterministic_and_disjoint_for_multiple_worker_counts() -> None:
    items = [f"item-{index}" for index in range(17)]
    for worker_count in (1, 2, 4, 8):
        assignments = [set(assign_items(items, worker_count, index)) for index in range(worker_count)]
        assert set.union(*assignments) == set(items)
        assert sum((len(value) for value in assignments), 0) == len(items)
        assert assignments == [set(assign_items(items, worker_count, index)) for index in range(worker_count)]


def test_union_verifier_passes_generic_valid_manifests() -> None:
    items = [f"item-{index}" for index in range(17)]
    for worker_count in (1, 2, 4, 8):
        result = verify_union(
            items, _manifests(items, worker_count), input_manifest_hash=HASH,
            worker_count=worker_count,
            record_validator=lambda record: record.get("status") == "completed",
        )
        assert result.to_mapping()["union_verification"] == "PASS"


def test_union_verifier_rejects_duplicate_missing_unexpected_and_scientific_invalid_items() -> None:
    items = [f"item-{index}" for index in range(8)]
    cases = []
    duplicate = _manifests(items, 4)
    duplicate[0]["results"].append(dict(duplicate[0]["results"][0]))
    cases.append(duplicate)
    missing = _manifests(items, 4)
    missing[0]["results"] = missing[0]["results"][1:]
    cases.append(missing)
    unexpected = _manifests(items, 4)
    unexpected[0]["results"][0]["id"] = "not-an-input"
    cases.append(unexpected)
    invalid = _manifests(items, 4)
    invalid[0]["results"][0]["status"] = "failed"
    cases.append(invalid)
    for manifests in cases:
        assert not verify_union(
            items, manifests, input_manifest_hash=HASH, worker_count=4,
            record_validator=lambda record: record.get("status") == "completed",
        ).passed


def test_union_verifier_rejects_wrong_worker_index_count_hash_and_manifest_set() -> None:
    items = [f"item-{index}" for index in range(8)]
    wrong_index = _manifests(items, 2)
    wrong_index[0]["assignment"]["worker_index"] = 2
    wrong_count = _manifests(items, 2)
    wrong_count[0]["assignment"]["worker_count"] = 4
    wrong_hash = _manifests(items, 2)
    wrong_hash[0]["assignment"]["assignment_hash"] = "b" * 64
    wrong_input_hash = _manifests(items, 2)
    wrong_input_hash[0]["assignment"]["input_manifest_hash"] = "c" * 64
    duplicate_worker = _manifests(items, 2)
    duplicate_worker[1]["assignment"] = dict(duplicate_worker[0]["assignment"])
    for manifests in (wrong_index, wrong_count, wrong_hash, wrong_input_hash, duplicate_worker):
        assert not verify_union(items, manifests, input_manifest_hash=HASH, worker_count=2).passed
    assert not verify_union(items, _manifests(items, 2)[:1], input_manifest_hash=HASH, worker_count=2).passed
