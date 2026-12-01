from __future__ import annotations

import copy

from pathlib import Path

from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter


def test_discovery_uses_only_read_methods(p0c_client):
    adapter = KubernetesSourceAdapter(p0c_client)
    adapter.discover(
        KubernetesDiscoveryRequest(
            namespace="cora-workloads",
            workload_kind="StatefulSet",
            workload_name="p0c-distributed-llm",
        )
    )
    called = {name for name, _ in p0c_client.calls}
    assert called <= {"read_namespace", "get_workload", "list_pods", "list_services", "read_config_map"}
    assert not any(name in called for name in {"create", "replace", "patch", "delete", "exec", "attach", "scale", "evict", "apply"})


def test_secret_values_are_replaced_by_opaque_references(p0b_client):
    client = p0b_client
    job = next(item for item in client.objects if item["kind"] == "Job")
    container = job["spec"]["template"]["spec"]["containers"][0]
    container["env"] = [
        {"name": "API_TOKEN", "value": "never-persist-this-value"},
        {"name": "CONFIG_VALUE", "valueFrom": {"secretKeyRef": {"name": "credential-store", "key": "password"}}},
    ]
    result = KubernetesSourceAdapter(client).discover_with_evidence(
        KubernetesDiscoveryRequest(
            namespace="cora-workloads",
            workload_kind="Job",
            workload_name="cora-p0b-llm-dynamic-7",
        )
    )
    serialized = result.snapshot.source_metadata["kubernetes_facts"]
    assert "never-persist-this-value" not in serialized
    assert "credential-store" in serialized
    assert "password" in serialized
    assert "[REDACTED_LITERAL]" in serialized


def test_no_secret_api_is_needed_for_secret_references(p0b_client):
    p0b_client.objects = copy.deepcopy(p0b_client.objects)
    job = next(item for item in p0b_client.objects if item["kind"] == "Job")
    job["spec"]["template"]["spec"]["containers"][0]["envFrom"] = [
        {"secretRef": {"name": "credential-store"}}
    ]
    KubernetesSourceAdapter(p0b_client).discover(
        KubernetesDiscoveryRequest(
            namespace="cora-workloads",
            workload_kind="Job",
            workload_name="cora-p0b-llm-dynamic-7",
        )
    )
    assert all(name != "read_secret" for name, _ in p0b_client.calls)


def test_production_source_adapter_has_no_mutation_or_shell_path():
    source_root = Path(__file__).parents[4] / "src" / "cora" / "sources" / "kubernetes"
    text = "\n".join(path.read_text(encoding="utf-8") for path in source_root.glob("*.py"))
    for forbidden in ("create_", "delete_", "patch_", "replace_", "subprocess", "os.system", "kubectl"):
        assert forbidden not in text
