from __future__ import annotations

from cora.analysis.comparison import ComparisonStatus, compare_to_ground_truth
from cora.analysis.semantic import analyze_snapshot
from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter


def test_comparison_reports_matches_and_unresolved_dimensions(p0c_client):
    snapshot = KubernetesSourceAdapter(p0c_client).discover(
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="StatefulSet", workload_name="p0c-distributed-llm")
    )
    result = analyze_snapshot(snapshot)
    contract = {
        "workload": {"semantic_class": "STATIC_COLLECTIVE"},
        "decomposition": {"kind": "RANK_TOPOLOGY", "cardinality_known_before_execution": True},
        "dependency": {"type": "DEPENDENT"},
        "coordination": {"type": "COLLECTIVE"},
        "synchronization": {"type": "STEP_SYNCHRONIZED"},
        "requirements": {
            "independent_partitionability": False,
            "rank_topology": True,
            "coordinated_startup": True,
            "collective_communication": True,
        },
    }
    report = compare_to_ground_truth(result, contract)
    statuses = {item.dimension: item.status for item in report.dimensions}
    assert statuses["decomposition.kind"] is ComparisonStatus.MATCH
    assert statuses["requirements.collective_communication"] is ComparisonStatus.MATCH
    assert statuses["synchronization.type"] is ComparisonStatus.UNRESOLVED
