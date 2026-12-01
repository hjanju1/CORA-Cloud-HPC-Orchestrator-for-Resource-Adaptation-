from __future__ import annotations

import copy
import json

from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter
from cora.sources.kubernetes.normalize import normalize_source_facts, object_digest


def test_job_normalization_captures_bounded_configmap_evidence(p0b_client):
    result = KubernetesSourceAdapter(p0b_client).discover_with_evidence(
        KubernetesDiscoveryRequest(
            namespace="cora-workloads",
            workload_kind="Job",
            workload_name="cora-p0b-llm-dynamic-7",
        )
    )
    facts = result.facts
    assert facts.controller.kind.value == "Job"
    assert facts.controller.restart_policy == "Never"
    assert facts.config_maps[0].content_sizes["sample_prompts_7.jsonl"] > 0
    assert len(facts.config_maps[0].bounded_content["sample_prompts_7.jsonl"].splitlines()) == 7


def test_volatile_metadata_does_not_change_normalized_object_digest(p0c_client):
    controller = next(item for item in p0c_client.objects if item["kind"] == "StatefulSet")
    changed = copy.deepcopy(controller)
    changed["metadata"].update(
        {
            "resourceVersion": "999",
            "uid": "volatile-uid",
            "generation": 99,
            "creationTimestamp": "2030-01-01T00:00:00Z",
            "managedFields": [{"manager": "volatile"}],
        }
    )
    assert object_digest(controller) == object_digest(changed)


def test_snapshot_persists_provenance_and_no_raw_client_object(p0c_client):
    result = KubernetesSourceAdapter(p0c_client).discover_with_evidence(
        KubernetesDiscoveryRequest(
            namespace="cora-workloads",
            workload_kind="StatefulSet",
            workload_name="p0c-distributed-llm",
        )
    )
    payload = json.loads(result.snapshot.source_metadata["kubernetes_facts"])
    assert payload["provenance"]
    assert "resourceVersion" not in result.snapshot.source_metadata["kubernetes_facts"]


def _volume_facts(volumes):
    controller = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": "volume-workload", "namespace": "fixture"},
        "spec": {
            "template": {
                "metadata": {"labels": {"job": "volume-workload"}},
                "spec": {"containers": [], "volumes": volumes},
            }
        },
    }
    return normalize_source_facts(
        controller,
        pods=(),
        services=(),
        config_maps=(),
        namespace="fixture",
        max_configmap_bytes=1024,
    )


def test_volume_normalization_preserves_pvc_claim_name_and_other_source_names():
    facts = _volume_facts([
        {"name": "workspace", "persistentVolumeClaim": {"claimName": "claim-a"}},
        {"name": "settings", "configMap": {"name": "config-a"}},
        {"name": "credentials", "secret": {"secretName": "secret-a"}},
        {"name": "scratch", "emptyDir": {}},
    ])

    volumes = {item.name: item for item in facts.controller.volumes}
    assert volumes["workspace"].source_type == "persistentVolumeClaim"
    assert volumes["workspace"].source_name == "claim-a"
    assert volumes["settings"].source_type == "configMap"
    assert volumes["settings"].source_name == "config-a"
    assert volumes["credentials"].source_type == "secret"
    assert volumes["credentials"].source_name == "secret-a"
    assert volumes["scratch"].source_name is None


def test_malformed_pvc_reference_does_not_invent_claim_name():
    facts = _volume_facts([
        {"name": "missing-claim", "persistentVolumeClaim": {}},
        {"name": "wrong-shape", "persistentVolumeClaim": "claim-a"},
    ])

    assert all(item.source_name is None for item in facts.controller.volumes)
