from __future__ import annotations

import copy
import json
from pathlib import Path

import yaml

from tests.cora.sources.kubernetes.fixture_client import RecordingReadClient

from cora.analysis import analyze_snapshot, compare_to_ground_truth
from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter


ROOT = Path(__file__).parents[3]


def _p0c_snapshot():
    client = RecordingReadClient.from_file("p0c_statefulset.json")
    return KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="StatefulSet", workload_name="p0c-distributed-llm")
    )


def test_analysis_code_has_no_ground_truth_contract_import_or_path():
    source = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (ROOT / "src" / "cora" / "analysis").rglob("*.py")
    )
    assert "contracts/semantic" not in source
    assert "semantic_contract" not in source
    assert "yaml" not in source


def test_changing_workload_identity_does_not_change_inference():
    snapshot = _p0c_snapshot()
    changed = snapshot.model_copy(update={"workload_identity": "renamed-source-object", "snapshot_id": "renamed-snapshot"})
    first = analyze_snapshot(snapshot)
    second = analyze_snapshot(changed)
    assert first.semantic_class == second.semantic_class
    assert first.evidence == second.evidence
    assert first.unresolved_properties == second.unresolved_properties


def test_ground_truth_comparison_is_separate_and_can_change_without_reanalysis():
    snapshot = _p0c_snapshot()
    result = analyze_snapshot(snapshot)
    contract = yaml.safe_load(
        (ROOT / "contracts" / "semantic" / "v1" / "p0c_distributed_llm_training.yaml").read_text(encoding="utf-8")
    )
    altered = copy.deepcopy(contract)
    altered["requirements"]["rank_topology"] = False
    original_report = compare_to_ground_truth(result, contract)
    altered_report = compare_to_ground_truth(result, altered)
    assert result.semantic_class == "STATIC_COLLECTIVE"
    assert original_report.matched_resolved_dimensions > altered_report.matched_resolved_dimensions
    assert analyze_snapshot(snapshot).model_dump(mode="json") == result.model_dump(mode="json")


def test_contract_files_are_evaluation_inputs_only():
    paths = sorted((ROOT / "contracts" / "semantic" / "v1").glob("p0*.yaml"))
    assert len(paths) == 3
    assert all("semantic_contract" not in path.name for path in paths)
