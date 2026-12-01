from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator


ROOT = Path(__file__).parents[2]
CONTRACT_DIR = ROOT / "contracts" / "semantic" / "v1"
FORBIDDEN_PLATFORM_KEYS = {
    "kubernetes_pod_count",
    "kubernetes_pod_name",
    "statefulset_name",
    "slurm_array_size",
    "sbatch_script",
}
FORBIDDEN_RUNTIME_TEXT = (
    "/" + "home/" + "operator/Desktop/" + "cloud" + "-HPC/cloud" + "-HPC" + "-orchestration",
    "cloud" + "-HPC" + "-" + "orchestration",
)


def _by_fixture(contracts: list[dict], fixture_id: str) -> dict:
    return next(contract for contract in contracts if contract["workload"]["fixture_id"] == fixture_id)


def _semantic_projection(contract: dict) -> dict:
    projected = copy.deepcopy(contract)
    projected.pop("workload", None)
    projected.pop("fixture_metadata", None)
    projected.pop("provenance", None)
    return projected


def _keys(value):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key
            yield from _keys(child)
    elif isinstance(value, list):
        for child in value:
            yield from _keys(child)


def test_all_three_contracts_validate_against_schema(schema, contracts) -> None:
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    assert len(contracts) == 3
    for contract in contracts:
        errors = sorted(validator.iter_errors(contract), key=lambda error: list(error.path))
        assert not errors, "\n".join(error.message for error in errors)


def test_schema_version_is_cora_semantic_v1(contracts) -> None:
    assert {contract["schema_version"] for contract in contracts} == {"cora.semantic/v1"}


def test_fixture_ids_are_unique(contracts) -> None:
    fixture_ids = [contract["workload"]["fixture_id"] for contract in contracts]
    assert sorted(fixture_ids) == ["P0-A", "P0-B", "P0-C"]
    assert len(fixture_ids) == len(set(fixture_ids))


def test_semantic_classes_are_distinct(contracts) -> None:
    classes = [contract["workload"]["semantic_class"] for contract in contracts]
    assert sorted(classes) == ["DYNAMIC_INDEPENDENT", "FIXED_INDEPENDENT", "STATIC_COLLECTIVE"]


def test_p0a_is_fixed_independent(contracts) -> None:
    contract = _by_fixture(contracts, "P0-A")
    assert contract["workload"]["semantic_class"] == "FIXED_INDEPENDENT"
    assert contract["decomposition"]["kind"] == "FIXED_PARTITIONS"
    assert contract["decomposition"]["fixture_cardinality"] == 32
    assert contract["dependency"]["type"] == "INDEPENDENT"
    assert contract["coordination"]["type"] == "NONE"
    assert contract["requirements"]["independent_partitionability"] is True


def test_p0b_is_dynamic_independent(contracts) -> None:
    contract = _by_fixture(contracts, "P0-B")
    assert contract["workload"]["semantic_class"] == "DYNAMIC_INDEPENDENT"
    assert contract["decomposition"]["kind"] == "DYNAMIC_ITEMS"
    assert contract["decomposition"]["fixture_cardinality"] is None
    assert contract["decomposition"]["cardinality_semantics"] == "INTRINSICALLY_DYNAMIC"
    assert contract["dependency"]["type"] == "INDEPENDENT"
    assert contract["coordination"]["type"] == "NONE"
    assert contract["requirements"]["collective_communication"] is False


def test_p0c_is_static_collective(contracts) -> None:
    contract = _by_fixture(contracts, "P0-C")
    assert contract["workload"]["semantic_class"] == "STATIC_COLLECTIVE"
    assert contract["decomposition"]["kind"] == "RANK_TOPOLOGY"
    assert contract["dependency"]["type"] == "DEPENDENT"
    assert contract["coordination"] == {"type": "COLLECTIVE", "backend": "GLOO"}
    assert contract["synchronization"]["type"] == "STEP_SYNCHRONIZED"
    assert contract["requirements"]["rank_topology"] is True
    assert contract["requirements"]["coordinated_startup"] is True
    assert contract["requirements"]["collective_communication"] is True


def test_fixture_cardinality_is_not_a_global_constant(contracts) -> None:
    assert _by_fixture(contracts, "P0-A")["decomposition"]["fixture_cardinality"] == 32
    assert _by_fixture(contracts, "P0-B")["decomposition"]["fixture_cardinality"] is None
    assert _by_fixture(contracts, "P0-C")["decomposition"]["fixture_cardinality"] == 2
    assert all("global_constants" not in contract for contract in contracts)


def test_p0c_world_size_is_fixture_metadata_but_rank_topology_is_semantic(contracts) -> None:
    contract = _by_fixture(contracts, "P0-C")
    assert contract["fixture_metadata"]["world_size_fixture"] == 2
    assert contract["requirements"]["rank_topology"] is True
    assert contract["decomposition"]["cardinality_semantics"] == "TOPOLOGY_FIXTURE"


def test_independent_fixtures_require_no_collective(contracts) -> None:
    for fixture_id in ("P0-A", "P0-B"):
        contract = _by_fixture(contracts, fixture_id)
        assert contract["coordination"]["type"] == "NONE"
        assert contract["synchronization"]["type"] == "NONE"
        assert contract["requirements"]["collective_communication"] is False
        assert contract["hpc_semantic_constraints"]["coordinated_multi_rank_execution"] == "NOT_REQUIRED"


def test_collective_fixture_requires_rank_topology(contracts) -> None:
    contract = _by_fixture(contracts, "P0-C")
    assert contract["requirements"]["rank_topology"] is True
    assert contract["requirements"]["coordinated_startup"] is True
    assert contract["hpc_semantic_constraints"]["independent_scheduler_units"] == "SEMANTICALLY_INFEASIBLE"


def test_platform_specific_runtime_fields_are_absent_from_semantic_core(contracts) -> None:
    for contract in contracts:
        assert not FORBIDDEN_PLATFORM_KEYS.intersection(set(_keys(contract)))
        serialized = json.dumps(contract)
        assert "kubernetes" not in serialized.lower()
        assert "slurm" not in serialized.lower()
        assert "statefulset" not in serialized.lower()


def test_contracts_contain_no_absolute_runtime_dependency_on_old_repository(contracts) -> None:
    serialized = json.dumps(contracts)
    assert all(text not in serialized for text in FORBIDDEN_RUNTIME_TEXT)


def test_workload_identity_is_metadata_not_semantic_dispatch(contracts) -> None:
    for contract in contracts:
        renamed = copy.deepcopy(contract)
        renamed["workload"]["fixture_id"] = "RENAMED-FIXTURE"
        renamed["workload"]["name"] = "Renamed fixture"
        assert _semantic_projection(renamed) == _semantic_projection(contract)


@pytest.mark.parametrize("path_name", [
    "p0a_msmarco_minilm.yaml",
    "p0b_llm_batch_inference.yaml",
    "p0c_distributed_llm_training.yaml",
])
def test_expected_contract_files_exist(path_name: str) -> None:
    assert (CONTRACT_DIR / path_name).is_file()
