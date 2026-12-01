from __future__ import annotations

import math

import pytest
from pydantic import ValidationError

from cora.core.canonical import (
    assert_blueprint_hash,
    blueprint_hash,
    canonical_json_bytes,
    sha256_digest,
)
from cora.core.errors import PlanIntegrityError
from cora.core.enums import ExecutionMode
from cora.core.models import ExecutionBlueprint


def test_canonical_serialization_is_stable_for_mapping_insertion_order():
    left = {"alpha": 1, "nested": {"z": 2, "a": 3}}
    right = {"nested": {"a": 3, "z": 2}, "alpha": 1}
    assert canonical_json_bytes(left) == canonical_json_bytes(right)
    assert sha256_digest(left) == sha256_digest(right)


def test_blueprint_hash_is_stable_and_excludes_its_own_hash(blueprint):
    first = blueprint_hash(blueprint)
    second = blueprint_hash(blueprint.model_copy(update={"canonical_hash": "0" * 64}))
    assert first == second == blueprint.canonical_hash
    assert_blueprint_hash(blueprint)


def test_blueprint_hash_changes_when_semantic_plan_payload_changes(blueprint):
    changed_candidate = blueprint.selected_candidate.model_copy(update={"rank_count": 2})
    changed_candidate_blueprint = blueprint.model_copy(update={"selected_candidate": changed_candidate})
    assert blueprint_hash(changed_candidate_blueprint) != blueprint_hash(blueprint)

    changed_artifact = blueprint.model_copy(update={"artifact_manifest_id": "different-manifest"})
    assert blueprint_hash(changed_artifact) != blueprint_hash(blueprint)

    changed_mode = blueprint.model_copy(update={"execution_mode": ExecutionMode.ADVISORY})
    assert blueprint_hash(changed_mode) != blueprint_hash(blueprint)


def test_hash_mismatch_is_typed_failure(blueprint):
    tampered = blueprint.model_copy(update={"canonical_hash": "f" * 64})
    with pytest.raises(PlanIntegrityError):
        assert_blueprint_hash(tampered)


def test_non_finite_numbers_are_rejected():
    with pytest.raises(ValueError):
        canonical_json_bytes({"value": math.nan})
    with pytest.raises(ValueError):
        canonical_json_bytes({"value": math.inf})


def test_governance_hash_fields_require_lowercase_sha256(blueprint, timestamp):
    with pytest.raises(ValidationError):
        ExecutionBlueprint.model_validate(
            blueprint.model_dump(exclude={"canonical_hash"})
            | {"canonical_hash": "not-a-hash"}
        )
