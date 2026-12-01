from __future__ import annotations

import copy
import json

from tests.cora.sources.kubernetes.fixture_client import RecordingReadClient

from cora.analysis import SemanticProperty, analyze_snapshot, analyze_snapshots
from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter


FIXTURE_REQUEST = KubernetesDiscoveryRequest(
    namespace="cora-workloads",
    workload_kind="StatefulSet",
    workload_name="p0c-distributed-llm",
)


def _p0c_snapshot(p0c_client):
    return KubernetesSourceAdapter(p0c_client).discover(FIXTURE_REQUEST)


def test_p0c_source_evidence_supports_collective_topology_without_contract_lookup(p0c_client):
    result = analyze_snapshot(_p0c_snapshot(p0c_client))
    values = {record.property: record.inferred_value for record in result.evidence}
    assert result.semantic_class == "STATIC_COLLECTIVE"
    assert values[SemanticProperty.DECOMPOSITION_KIND.value] == "RANK_TOPOLOGY"
    assert values[SemanticProperty.OBSERVED_CARDINALITY.value] == 2
    assert values[SemanticProperty.DEPENDENCY_TYPE.value] == "DEPENDENT"
    assert values[SemanticProperty.COORDINATION_TYPE.value] == "COLLECTIVE"
    assert values[SemanticProperty.INDEPENDENT_PARTITIONABILITY.value] is False
    assert values[SemanticProperty.REQUIRES_RANK_TOPOLOGY.value] is True
    assert values[SemanticProperty.REQUIRES_COORDINATED_STARTUP.value] is True
    assert values[SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION.value] is True
    assert values[SemanticProperty.COORDINATION_BACKEND.value] == "GLOO"
    assert SemanticProperty.SYNCHRONIZATION_TYPE.value in result.unresolved_properties
    assert result.workload_ir is None


def test_replicas_alone_do_not_prove_collective_semantics():
    client = RecordingReadClient.from_file("statefulset_replicas_2_no_collective.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="test", workload_kind="StatefulSet", workload_name="replicated-service")
    )
    result = analyze_snapshot(snapshot)
    values = {record.property: record.inferred_value for record in result.evidence if record.inferred_value is not None}
    assert result.semantic_class == "UNRESOLVED"
    assert "coordination.type" in result.unresolved_properties
    assert "requirements.rank_topology" in result.unresolved_properties
    assert "dependency.type" in result.unresolved_properties
    assert values.get("decomposition.kind") is None


def test_world_size_without_rank_and_rendezvous_remains_unresolved():
    client = RecordingReadClient.from_file("job_world_size_2_missing_rank.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="test", workload_kind="Job", workload_name="world-size-only")
    )
    result = analyze_snapshot(snapshot)
    assert result.semantic_class == "UNRESOLVED"
    assert "requirements.rank_topology" in result.unresolved_properties
    assert "coordination.type" in result.unresolved_properties


def test_deployment_replica_count_is_not_rank_topology():
    client = RecordingReadClient.from_file("deployment_replicas_3.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="test", workload_kind="Deployment", workload_name="web-replicas")
    )
    result = analyze_snapshot(snapshot)
    assert result.semantic_class == "UNRESOLVED"
    assert "requirements.rank_topology" in result.unresolved_properties


def test_world_size_four_uses_generic_collective_logic():
    client = RecordingReadClient.from_file("collective_world_size_4.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="test", workload_kind="StatefulSet", workload_name="collective-four")
    )
    result = analyze_snapshot(snapshot)
    assert result.semantic_class == "STATIC_COLLECTIVE"
    assert result.status.value == "COMPLETE"
    assert result.workload_ir is not None
    assert result.workload_ir.parallelism_descriptor.fixture_or_observed_cardinality == 4
    assert result.workload_ir.synchronization.value == "STEP_SYNCHRONIZED"
    assert result.workload_ir.data_distribution.value == "DISTRIBUTED_SAMPLER"
    assert result.workload_ir.model_distribution.value == "REPLICATED_DISTRIBUTED_MODEL"


def test_p0b_variant_analysis_does_not_hardcode_137():
    first_client = RecordingReadClient.from_file("p0b_job_7.json")
    first = KubernetesSourceAdapter(first_client).discover(
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="Job", workload_name="cora-p0b-llm-dynamic-7")
    )

    payload = {"objects": copy.deepcopy(first_client.objects)}
    job = next(item for item in payload["objects"] if item["kind"] == "Job")
    job["metadata"]["name"] = "cora-p0b-llm-dynamic-137"
    job["spec"]["template"]["metadata"]["labels"]["job-name"] = "cora-p0b-llm-dynamic-137"
    job["spec"]["template"]["spec"]["volumes"][0]["configMap"]["name"] = "cora-p0b-input-137"
    job["spec"]["template"]["spec"]["containers"][0]["args"][1] = "/input/sample_prompts_137.jsonl"
    job["spec"]["template"]["spec"]["containers"][0]["args"][3] = "/workspace/results/dynamic-137/results.jsonl"
    config = next(item for item in payload["objects"] if item["kind"] == "ConfigMap")
    config["metadata"]["name"] = "cora-p0b-input-137"
    config["data"] = {
        "sample_prompts_137.jsonl": "".join(
            json.dumps({"id": f"p{i:04d}", "prompt": "bounded technical prompt"}) + "\n"
            for i in range(137)
        )
    }
    second = KubernetesSourceAdapter(RecordingReadClient(payload)).discover(
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="Job", workload_name="cora-p0b-llm-dynamic-137")
    )
    results = analyze_snapshots((first, second))
    assert {result.observed_cardinality for result in results} == {7, 137}
    assert all(
        any(
            record.property == SemanticProperty.DECOMPOSITION_KIND.value
            and record.inferred_value == "DYNAMIC_ITEMS"
            for record in result.evidence
        )
        for result in results
    )
    assert all(result.semantic_class == "UNRESOLVED" for result in results)
    assert all("137" not in json.dumps(result.model_dump(mode="json")) or result.observed_cardinality == 137 for result in results)
