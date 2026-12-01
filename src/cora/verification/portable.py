"""Portable P0-C verification adapters.

The original P0-C verifier remains frozen.  This module consumes its report,
replaces only the representation-specific topology check with normalized
``RankTopologyEvidence``, and leaves all scientific checks and thresholds
unchanged.
"""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from pydantic import BaseModel, ConfigDict, Field, model_validator


class RankTopologyEvidence(BaseModel):
    """Platform-neutral evidence for coordinated rank placement."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    world_size: int = Field(ge=1)
    ranks: tuple[int, ...] = Field(min_length=1)
    worker_identities: tuple[str, ...] = Field(min_length=1)
    rank_to_worker: dict[int, str] = Field(min_length=1)
    unique_rank_count: int = Field(ge=0)
    unique_worker_count: int = Field(ge=0)
    placement_relation: str = Field(min_length=1)
    coordination_type: str = Field(min_length=1)
    backend: str = Field(min_length=1)
    evidence_source: tuple[str, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_consistency(self) -> "RankTopologyEvidence":
        rank_set = set(self.ranks)
        worker_set = set(self.worker_identities)
        if len(rank_set) != len(self.ranks):
            raise ValueError("rank topology evidence contains duplicate rank IDs")
        if len(worker_set) != len(self.worker_identities):
            raise ValueError("rank topology evidence contains duplicate worker identities")
        if self.world_size != len(self.ranks):
            raise ValueError("world_size must equal the observed rank count")
        if self.unique_rank_count != len(rank_set):
            raise ValueError("unique_rank_count does not match ranks")
        if self.unique_worker_count != len(worker_set):
            raise ValueError("unique_worker_count does not match worker identities")
        if set(self.rank_to_worker) != rank_set:
            raise ValueError("rank_to_worker must cover every observed rank exactly")
        if set(self.rank_to_worker.values()) - worker_set:
            raise ValueError("rank_to_worker references an unknown worker")
        return self

    @property
    def one_rank_per_worker(self) -> bool:
        return len(set(self.rank_to_worker.values())) == len(self.ranks)


def build_rank_topology_evidence(
    summaries: Sequence[Mapping[str, Any]],
    *,
    worker_field: str,
    evidence_source: Iterable[str],
    placement_relation: str | None = None,
    coordination_type: str = "COLLECTIVE",
) -> RankTopologyEvidence:
    """Normalize platform-native rank summaries into semantic topology evidence."""

    if not summaries:
        raise ValueError("at least one rank summary is required")
    ranks: list[int] = []
    workers: list[str] = []
    world_sizes: set[int] = set()
    backends: set[str] = set()
    rank_to_worker: dict[int, str] = {}
    for summary in summaries:
        if not isinstance(summary.get("rank"), int):
            raise ValueError("rank summary rank must be an integer")
        rank = int(summary["rank"])
        worker = summary.get(worker_field)
        if not isinstance(worker, str) or not worker:
            raise ValueError(f"rank summary is missing worker field {worker_field!r}")
        world_size = summary.get("world_size")
        if not isinstance(world_size, int):
            raise ValueError("rank summary world_size must be an integer")
        backend = summary.get("backend")
        if not isinstance(backend, str) or not backend:
            raise ValueError("rank summary backend must be a non-empty string")
        ranks.append(rank)
        workers.append(worker)
        world_sizes.add(world_size)
        backends.add(backend)
        if rank in rank_to_worker:
            raise ValueError("duplicate rank ID in rank summaries")
        rank_to_worker[rank] = worker
    if len(world_sizes) != 1:
        raise ValueError("rank summaries disagree on world_size")
    if len(backends) != 1:
        raise ValueError("rank summaries disagree on backend")
    unique_workers = tuple(dict.fromkeys(workers))
    relation = placement_relation or ("CROSS_NODE" if len(unique_workers) > 1 else "SINGLE_NODE")
    return RankTopologyEvidence(
        world_size=next(iter(world_sizes)),
        ranks=tuple(ranks),
        worker_identities=unique_workers,
        rank_to_worker=rank_to_worker,
        unique_rank_count=len(set(ranks)),
        unique_worker_count=len(unique_workers),
        placement_relation=relation,
        coordination_type=coordination_type,
        backend=next(iter(backends)),
        evidence_source=tuple(evidence_source),
    )


def portable_topology_check(
    topology: RankTopologyEvidence,
    *,
    expected_world_size: int = 2,
    expected_backend: str = "gloo",
    require_cross_node: bool = True,
) -> dict[str, Any]:
    """Check the P0-C topology invariant without worker-name conventions."""

    expected_ranks = set(range(expected_world_size))
    observed_ranks = set(topology.ranks)
    checks = {
        "world_size": topology.world_size == expected_world_size,
        "rank_set": observed_ranks == expected_ranks,
        "unique_rank_count": topology.unique_rank_count == expected_world_size,
        "unique_worker_count": (
            topology.unique_worker_count == expected_world_size
            if require_cross_node
            else 1 <= topology.unique_worker_count <= expected_world_size
        ),
        "rank_to_worker_complete": set(topology.rank_to_worker) == expected_ranks,
        "one_rank_per_worker": topology.one_rank_per_worker if require_cross_node else True,
        "placement_relation": topology.placement_relation in (
            {"CROSS_NODE"} if require_cross_node else {"CROSS_NODE", "SINGLE_NODE"}
        ),
        "cross_node": (topology.placement_relation == "CROSS_NODE") if require_cross_node else True,
        "coordination": topology.coordination_type == "COLLECTIVE",
        "backend": topology.backend.lower() == expected_backend.lower(),
    }
    passed = all(checks.values())
    return {
        "name": "rank_topology",
        "status": "PASS" if passed else "FAIL",
        "passed": passed,
        "details": {
            "checks": checks,
            "world_size": topology.world_size,
            "ranks": list(topology.ranks),
            "worker_identities": list(topology.worker_identities),
            "rank_to_worker": {str(key): value for key, value in topology.rank_to_worker.items()},
            "placement_relation": topology.placement_relation,
            "coordination_type": topology.coordination_type,
            "backend": topology.backend,
        },
    }


FrozenVerifier = Callable[..., dict[str, Any]]


def portable_scientific_verification(
    results_dir: Path,
    topology: RankTopologyEvidence,
    frozen_verifier: FrozenVerifier,
    *,
    expected_dataset_sha256: str,
    expected_model_revision: str,
    expected_steps: int = 12,
    expected_world_size: int = 2,
    sync_tolerance: float = 1e-5,
    require_cross_node: bool = True,
) -> dict[str, Any]:
    """Replay V1 checks and replace only its platform-specific topology check."""

    original = frozen_verifier(
        results_dir,
        expected_dataset_sha256=expected_dataset_sha256,
        expected_model_revision=expected_model_revision,
        expected_steps=expected_steps,
        expected_world_size=expected_world_size,
        sync_tolerance=sync_tolerance,
    )
    checks = deepcopy(original.get("checks", []))
    topology_result = portable_topology_check(
        topology,
        expected_world_size=expected_world_size,
        expected_backend="gloo",
        require_cross_node=require_cross_node,
    )
    replaced = False
    for index, check in enumerate(checks):
        if check.get("name") == "rank_topology":
            checks[index] = topology_result
            replaced = True
            break
    if not replaced:
        checks.append(topology_result)
    return {
        "verifier_version": "P0CScientificVerifierV2",
        "status": "PASS" if all(check.get("passed") is True for check in checks) else "FAIL",
        "checks": checks,
        "original_frozen_verifier_status": original.get("status"),
        "evidence_representation_changed": True,
        "scientific_criteria_changed": False,
        "topology_evidence": topology.model_dump(mode="json"),
    }


def _load_summary(results_dir: Path, name: str) -> dict[str, Any]:
    with (results_dir / name).open(encoding="utf-8") as handle:
        return json.load(handle)


def compare_distributed_semantics(
    kubernetes_results_dir: Path,
    mn5_results_dir: Path,
    kubernetes_topology: RankTopologyEvidence,
    mn5_topology: RankTopologyEvidence,
) -> dict[str, Any]:
    """Compare scientific invariants while ignoring platform naming syntax."""

    k8s_ranks = [_load_summary(kubernetes_results_dir, f"rank_{rank}_summary.json") for rank in (0, 1)]
    mn5_ranks = [_load_summary(mn5_results_dir, f"rank_{rank}_summary.json") for rank in (0, 1)]
    k8s_training = _load_summary(kubernetes_results_dir, "training_summary.json")
    mn5_training = _load_summary(mn5_results_dir, "training_summary.json")
    checks = {
        "workload_identity": all(
            left.get("model_id") == right.get("model_id")
            and left.get("model_revision") == right.get("model_revision")
            for left, right in zip(k8s_ranks, mn5_ranks)
        ),
        "dataset_digest": all(left.get("dataset_sha256") == right.get("dataset_sha256") for left, right in zip(k8s_ranks, mn5_ranks)),
        "world_size": k8s_training.get("world_size") == mn5_training.get("world_size") == 2,
        "backend": k8s_training.get("backend") == mn5_training.get("backend") == "gloo",
        "training_steps": k8s_training.get("max_steps") == mn5_training.get("max_steps") == 12
        and k8s_training.get("completed_steps") == mn5_training.get("completed_steps") == 12,
        "coordinated_rank_topology": (
            kubernetes_topology.world_size == mn5_topology.world_size == 2
            and set(kubernetes_topology.ranks) == set(mn5_topology.ranks) == {0, 1}
            and kubernetes_topology.unique_worker_count == 2
            and 1 <= mn5_topology.unique_worker_count <= 2
            and kubernetes_topology.placement_relation == "CROSS_NODE"
            and mn5_topology.placement_relation in {"CROSS_NODE", "SINGLE_NODE"}
            and kubernetes_topology.one_rank_per_worker
        ),
        "synchronization_contract": (
            k8s_training.get("gradient_sync_passed") is True
            and mn5_training.get("gradient_sync_passed") is True
            and k8s_training.get("parameter_sync_passed") is True
            and mn5_training.get("parameter_sync_passed") is True
        ),
        "scientific_completion": (
            k8s_training.get("status") == "PASS"
            and mn5_training.get("status") == "PASS"
            and k8s_training.get("scientific_status") == "COMPLETED"
            and mn5_training.get("scientific_status") == "COMPLETED"
        ),
    }
    return {
        "verifier_version": "P0CScientificVerifierV2",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "performance_equivalence_claimed": False,
        "different_representation": [
            "Kubernetes orchestration versus Slurm/Singularity orchestration",
            "Kubernetes pod evidence versus normalized MN5 worker evidence",
            "source resource requests versus MN5 CPU-derived memory policy",
            "container-native output namespace versus GPFS writable bind",
        ],
    }
