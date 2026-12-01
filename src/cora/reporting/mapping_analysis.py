"""Generic Kubernetes-to-Slurm semantic mapping analysis."""

from __future__ import annotations

from typing import Any, Mapping


def _first(mapping: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return default


def _source_nodes(source_snapshot: Mapping[str, Any]) -> list[str]:
    nodes: list[str] = []
    for item in source_snapshot.get("execution_objects", ()):
        if item.get("kind") == "Pod":
            node = item.get("metadata", {}).get("node_name")
            if node and node not in nodes:
                nodes.append(str(node))
    return nodes


def _candidate_from(candidate: Mapping[str, Any]) -> Mapping[str, Any]:
    nested = candidate.get("candidate")
    return nested if isinstance(nested, Mapping) else candidate


def analyze_mapping(
    source_snapshot: Mapping[str, Any],
    semantic_descriptor: Mapping[str, Any],
    candidate: Mapping[str, Any],
    target_plan: Mapping[str, Any],
    source_contract: Mapping[str, Any] | None = None,
    execution_result: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Describe source semantics, CORA's transformation, and target semantics.

    The function uses workload-family metadata and provider plan fields rather
    than identifying a workload by name.  Unknown values remain ``UNVERIFIED``.
    """

    selected = _candidate_from(candidate)
    family = str(_first(selected, "candidate_family", "workload_family", "family", default="UNVERIFIED"))
    source_hints = source_snapshot.get("parallelism_hints", {})
    source_nodes = _source_nodes(source_snapshot)
    source_rank_count = _first(
        source_hints,
        "fixture_or_observed_cardinality",
        "rank_count",
        default=_first(source_snapshot, "rank_count", default="UNVERIFIED"),
    )
    target_rank_count = _first(target_plan, "rank_count", "tasks", "workers", default="UNVERIFIED")
    target_nodes = _first(target_plan, "nodes", "node_count", default="UNVERIFIED")
    tasks_per_node = _first(target_plan, "tasks_per_node", default="UNVERIFIED")
    cpus_per_task = _first(target_plan, "cpus_per_task", default="UNVERIFIED")
    allocated_cpus = _first(target_plan, "allocated_cpus", "scheduler_allocated_cpus", default="UNVERIFIED")
    if allocated_cpus == "UNVERIFIED" and isinstance(target_plan.get("scheduler_metrics"), Mapping):
        allocated_cpus = _first(target_plan["scheduler_metrics"], "AllocCPUS", default="UNVERIFIED")

    if family == "FIXED_INDEPENDENT" or "FIXED" in family:
        transformation = "Kubernetes independent indexed tasks become a Slurm job array or equivalent indexed task set."
        target_semantics = "Independent Slurm array elements with per-index completion and failure accounting."
        strategy = "SLURM_ARRAY"
    elif family == "DYNAMIC_INDEPENDENT" or "DYNAMIC" in family:
        transformation = "Kubernetes dynamic worker distribution becomes a target-native worker pool with explicit work-claim or queue semantics."
        target_semantics = "Independent Slurm workers coordinated by the selected dynamic-distribution mechanism."
        strategy = "DYNAMIC_WORKER_POOL"
    elif family == "COORDINATED_MULTI_RANK" or "COLLECTIVE" in family:
        transformation = "Kubernetes coordinated ranks become one Slurm allocation with target-native rank launch and explicit rendezvous variables."
        target_semantics = "Collective multi-rank application tasks inside one coordinated allocation."
        strategy = "COORDINATED_ALLOCATION"
    else:
        transformation = "No generic transformation rule is established for the reported workload family."
        target_semantics = "UNVERIFIED"
        strategy = "UNVERIFIED"

    source_semantics = {
        "platform": source_snapshot.get("source_platform", "UNVERIFIED"),
        "controller": source_snapshot.get("execution_objects", []),
        "namespace_or_scope": source_snapshot.get("namespace_or_scope", "UNVERIFIED"),
        "parallelism": {
            "family": family,
            "decomposition": _first(source_hints, "decomposition_kind", default=semantic_descriptor.get("decomposition", "UNVERIFIED")),
            "rank_count_or_cardinality": source_rank_count,
            "coordinated_startup": _first(source_hints, "coordinated_startup_required", default=semantic_descriptor.get("coordinated_startup_requirement", "UNVERIFIED")),
            "collective_communication": _first(source_hints, "collective_communication_required", default=semantic_descriptor.get("collective_requirement", "UNVERIFIED")),
            "synchronization": _first(source_hints, "synchronization_type", default=semantic_descriptor.get("synchronization", "UNVERIFIED")),
        },
        "placement_nodes": source_nodes or ["UNVERIFIED"],
        "resource_requests": source_snapshot.get("resource_requests", {}),
        "resource_limits": source_snapshot.get("resource_limits", {}),
        "communication_endpoints": source_snapshot.get("services_or_endpoints", []),
    }
    target_semantics_data = {
        "platform": "MN5",
        "strategy": strategy,
        "nodes": target_nodes,
        "tasks_or_workers": target_rank_count,
        "tasks_per_node": tasks_per_node,
        "cpus_per_task": cpus_per_task,
        "allocated_cpus": allocated_cpus,
        "target_plan_validation": _first(target_plan, "validation_status", "status", default="UNVERIFIED"),
        "execution_result": execution_result or {},
    }
    invariants = [
        "logical workload family is preserved",
        "application model and dataset identities remain bound to the source contract",
        "scientific parameters and completion criteria remain bound to the execution specification",
    ]
    if source_contract:
        invariants.append("source training or inference contract is explicitly referenced")
    if family == "COORDINATED_MULTI_RANK" or "COLLECTIVE" in family:
        invariants.extend(("logical rank count is preserved", "collective synchronization requirement is preserved"))
    topology_changes = [
        "physical worker placement is target-specific and is not transparent live migration",
        "Kubernetes service discovery is replaced by the target launcher rendezvous mechanism",
    ]
    unresolved: list[str] = []
    if strategy == "UNVERIFIED":
        unresolved.append(f"no generic mapping strategy is established for workload family {family}")
    if not source_nodes:
        unresolved.append("source worker-node placement is unavailable")
    if target_nodes == "UNVERIFIED" or target_rank_count == "UNVERIFIED":
        unresolved.append("target allocation shape is unavailable")

    return {
        "source_semantics": source_semantics,
        "cora_transformation": {
            "description": transformation,
            "selected_strategy": strategy,
            "candidate_id": selected.get("candidate_id", "UNVERIFIED"),
            "candidate_family": family,
        },
        "target_semantics": target_semantics_data | {"description": target_semantics},
        "scientific_invariants_preserved": invariants,
        "topology_or_operational_differences": topology_changes,
        "unsupported_or_unresolved_semantics": unresolved,
        "resource_accounting": {
            "source_cpu_request": source_snapshot.get("resource_requests", {}).get("trainer/cpu", "UNVERIFIED"),
            "source_cpu_limit": source_snapshot.get("resource_limits", {}).get("trainer/cpu", "UNVERIFIED"),
            "target_cpus_per_task": cpus_per_task,
            "target_allocated_cpus": allocated_cpus,
            "interpretation": "requested task CPUs and scheduler whole-node allocation are reported separately",
        },
    }


def analyze_mapping_fixture(fixture: Mapping[str, Any]) -> dict[str, Any]:
    """Run the same mapping logic over a local generic-family fixture."""

    return analyze_mapping(
        fixture.get("source_snapshot", {}),
        fixture.get("semantic_descriptor", {}),
        fixture.get("candidate", {}),
        fixture.get("target_plan", {}),
        fixture.get("source_contract"),
        fixture.get("execution_result"),
    )
