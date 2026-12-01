from __future__ import annotations

from pathlib import Path

import yaml

from cora.core.enums import CoordinationType, DecompositionKind, DependencyType
from cora.core.validation import workload_ir_from_semantic_contract


CONTRACT_DIR = Path(__file__).parents[2] / "contracts" / "semantic" / "v1"
SOURCE_DIR = Path(__file__).parents[2] / "src" / "cora"


def test_all_p0d_contracts_are_loaded_by_one_generic_boundary():
    contracts = [
        yaml.safe_load(path.read_text(encoding="utf-8"))
        for path in sorted(CONTRACT_DIR.glob("p0*.yaml"))
    ]
    irs = [workload_ir_from_semantic_contract(contract) for contract in contracts]
    assert {ir.semantic_class for ir in irs} == {
        "FIXED_INDEPENDENT",
        "DYNAMIC_INDEPENDENT",
        "STATIC_COLLECTIVE",
    }
    assert {ir.dependency for ir in irs} == {DependencyType.INDEPENDENT, DependencyType.DEPENDENT}
    assert any(ir.decomposition is DecompositionKind.RANK_TOPOLOGY for ir in irs)
    assert any(ir.coordination is CoordinationType.COLLECTIVE for ir in irs)


def test_production_core_has_no_fixture_name_dispatch_or_old_runtime_path():
    forbidden = ("MS MARCO", "MiniLM", "Qwen", "SmolLM", "p0a", "p0b", "p0c")
    old_path = "<HISTORICAL_WORKSPACE_PATH>"
    for path in SOURCE_DIR.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert old_path not in text
        for value in forbidden:
            assert value not in text
