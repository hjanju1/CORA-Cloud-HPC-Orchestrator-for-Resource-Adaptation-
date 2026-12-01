from __future__ import annotations

import json
from pathlib import Path

import pytest

from cora.verification.portable import (
    RankTopologyEvidence,
    build_rank_topology_evidence,
    portable_scientific_verification,
    portable_topology_check,
)


DATASET_SHA = "d" * 64
MODEL_REVISION = "9" * 40


def _summary(rank: int, worker: str, *, backend: str = "gloo", world_size: int = 2) -> dict:
    return {
        "rank": rank,
        "world_size": world_size,
        "hostname": worker,
        "kubernetes_node": worker,
        "pod_name": worker,
        "backend": backend,
    }


def _topology(summaries: list[dict], field: str = "hostname") -> RankTopologyEvidence:
    return build_rank_topology_evidence(summaries, worker_field=field, evidence_source=("test",))


def _full_results(path: Path, summaries: list[dict]) -> None:
    path.mkdir()
    enriched = []
    for summary in summaries:
        enriched.append({
            **summary,
            "device": "cpu",
            "model_revision": MODEL_REVISION,
            "dataset_sha256": DATASET_SHA,
            "max_steps": 12,
            "completed_steps": 12,
            "initial_loss": 4.0,
            "final_loss": 3.0,
            "status": "COMPLETED",
            "gradient_sync": {"passed": True, "max_difference": 0.0},
            "parameter_sync": {"passed": True, "max_difference": 0.0},
        })
    for summary in enriched:
        (path / f"rank_{summary['rank']}_summary.json").write_text(json.dumps(summary), encoding="utf-8")
    (path / "training_summary.json").write_text(json.dumps({
        "status": "PASS",
        "scientific_status": "COMPLETED",
        "world_size": 2,
        "backend": "gloo",
        "max_steps": 12,
        "completed_steps": 12,
        "gradient_sync_passed": True,
        "parameter_sync_passed": True,
        "ranks": enriched,
    }), encoding="utf-8")


def _frozen_pass_verifier(results_dir: Path, **_: object) -> dict:
    return {"status": "PASS", "checks": [{"name": "rank_topology", "passed": True, "status": "PASS"}]}


def test_mn5_topology_normalizes_hostnames_without_kubernetes_suffix() -> None:
    topology = _topology([_summary(0, "mn5-worker-a"), _summary(1, "mn5-worker-b")])
    result = portable_topology_check(topology)
    assert result["passed"] is True
    assert topology.one_rank_per_worker is True


def test_kubernetes_topology_adapter_normalizes_pod_workers() -> None:
    topology = _topology(
        [_summary(0, "k8s-worker1"), _summary(1, "k8s-worker2")],
        field="kubernetes_node",
    )
    assert portable_topology_check(topology)["passed"] is True


def test_mn5_single_node_topology_is_allowed_when_target_policy_disables_cross_node() -> None:
    topology = _topology([_summary(0, "mn5-worker-a"), _summary(1, "mn5-worker-a")])
    assert topology.placement_relation == "SINGLE_NODE"
    assert portable_topology_check(topology, require_cross_node=True)["passed"] is False
    assert portable_topology_check(topology, require_cross_node=False)["passed"] is True


@pytest.mark.parametrize(
    "summaries, expected",
    [
        ([_summary(0, "a")], False),
        ([_summary(0, "a"), _summary(1, "a")], False),
        ([_summary(0, "a", backend="nccl"), _summary(1, "b", backend="nccl")], False),
    ],
)
def test_portable_topology_rejects_invalid_backend_or_placement(summaries: list[dict], expected: bool) -> None:
    if len(summaries) == 1:
        with pytest.raises(ValueError):
            _topology(summaries)
        return
    assert portable_topology_check(_topology(summaries))["passed"] is expected


def test_portable_topology_rejects_world_size_mismatch() -> None:
    topology = _topology([
        _summary(0, "a", world_size=3),
        _summary(1, "b", world_size=3),
        _summary(2, "c", world_size=3),
    ])
    assert portable_topology_check(topology)["passed"] is False


def test_portable_topology_rejects_duplicate_or_incomplete_mapping() -> None:
    with pytest.raises(ValueError):
        RankTopologyEvidence(
            world_size=2,
            ranks=(0, 0),
            worker_identities=("a",),
            rank_to_worker={0: "a"},
            unique_rank_count=1,
            unique_worker_count=1,
            placement_relation="SINGLE_NODE",
            coordination_type="COLLECTIVE",
            backend="gloo",
            evidence_source=("test",),
        )
    with pytest.raises(ValueError):
        RankTopologyEvidence(
            world_size=2,
            ranks=(0, 1),
            worker_identities=("a", "b"),
            rank_to_worker={0: "a"},
            unique_rank_count=2,
            unique_worker_count=2,
            placement_relation="CROSS_NODE",
            coordination_type="COLLECTIVE",
            backend="gloo",
            evidence_source=("test",),
        )


def test_portable_verifier_replaces_only_topology_check(tmp_path: Path) -> None:
    results = tmp_path / "results"
    _full_results(results, [_summary(0, "mn5-worker-a"), _summary(1, "mn5-worker-b")])
    report = portable_scientific_verification(
        results,
        _topology([_summary(0, "mn5-worker-a"), _summary(1, "mn5-worker-b")]),
        _frozen_pass_verifier,
        expected_dataset_sha256=DATASET_SHA,
        expected_model_revision=MODEL_REVISION,
    )
    assert report["status"] == "PASS"
    assert report["scientific_criteria_changed"] is False
    assert report["evidence_representation_changed"] is True


def test_portable_verifier_accepts_approved_mn5_single_node_target(tmp_path: Path) -> None:
    results = tmp_path / "results"
    _full_results(results, [_summary(0, "mn5-worker-a"), _summary(1, "mn5-worker-a")])
    report = portable_scientific_verification(
        results,
        _topology([_summary(0, "mn5-worker-a"), _summary(1, "mn5-worker-a")]),
        _frozen_pass_verifier,
        expected_dataset_sha256=DATASET_SHA,
        expected_model_revision=MODEL_REVISION,
        require_cross_node=False,
    )
    assert report["status"] == "PASS"
    assert report["topology_evidence"]["placement_relation"] == "SINGLE_NODE"
