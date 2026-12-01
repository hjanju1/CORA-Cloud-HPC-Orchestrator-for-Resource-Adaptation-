from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from cora.core import SourceCapabilityPassport
from cora.interfaces.source import SourceAdapter
from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter, KubernetesWorkloadKind
from cora.sources.kubernetes.client import KubernetesSourceError


def test_discovery_request_is_bounded():
    with pytest.raises(ValidationError):
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="Job")

    request = KubernetesDiscoveryRequest(
        namespace="cora-workloads",
        workload_kind="StatefulSet",
        workload_name="p0c-distributed-llm",
    )
    assert request.workload_kind is KubernetesWorkloadKind.STATEFUL_SET


def test_adapter_discovers_p0c_as_normalized_snapshot(p0c_client):
    adapter = KubernetesSourceAdapter(p0c_client)
    request = KubernetesDiscoveryRequest(
        namespace="cora-workloads",
        workload_kind="StatefulSet",
        workload_name="p0c-distributed-llm",
    )
    result = adapter.discover_with_evidence(request)
    snapshot = result.snapshot

    assert snapshot.source_platform == "kubernetes"
    assert snapshot.workload_identity == "p0c-distributed-llm"
    assert snapshot.container_images == ("cora-p0c-distributed-llm:0.1.0",)
    assert set(snapshot.services_or_endpoints) == {"p0c-distributed-llm"}
    assert snapshot.parallelism_hints.fixture_or_observed_cardinality == 2
    assert result.facts.controller.pod_management_policy == "Parallel"
    assert {pod.ordinal for pod in result.facts.pods} == {0, 1}
    assert json.loads(snapshot.source_metadata["kubernetes_facts"])["controller"]["kind"] == "StatefulSet"


def test_adapter_supports_source_protocol_and_source_only_capabilities(p0c_client):
    adapter = KubernetesSourceAdapter(p0c_client)
    assert isinstance(adapter, SourceAdapter)
    passport = adapter.capabilities()
    assert isinstance(passport, SourceCapabilityPassport)
    assert passport.platform == "kubernetes"
    assert passport.provider_metadata["access_mode"] == "READ_ONLY"


def test_pod_controller_kind_is_supported(p0c_client):
    adapter = KubernetesSourceAdapter(p0c_client)
    result = adapter.discover_with_evidence(
        KubernetesDiscoveryRequest(
            namespace="cora-workloads",
            workload_kind="Pod",
            workload_name="p0c-distributed-llm-0",
        )
    )
    assert result.facts.controller.kind is KubernetesWorkloadKind.POD
    assert result.facts.controller.name == "p0c-distributed-llm-0"


def test_include_events_fails_closed_until_event_reading_is_explicitly_supported(p0c_client):
    adapter = KubernetesSourceAdapter(p0c_client)
    request = KubernetesDiscoveryRequest(
        namespace="cora-workloads",
        workload_kind="StatefulSet",
        workload_name="p0c-distributed-llm",
        include_events=True,
    )
    with pytest.raises(KubernetesSourceError):
        adapter.discover(request)
