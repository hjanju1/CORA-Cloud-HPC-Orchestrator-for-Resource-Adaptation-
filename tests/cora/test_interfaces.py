from __future__ import annotations

from cora.interfaces.assurance import ExecutionMonitor, ProvenanceRecorder, ResultVerifier
from cora.interfaces.artifact import ArtifactStager
from cora.interfaces.hpc import HPCProvider
from cora.interfaces.source import SourceAdapter


def test_source_adapter_interface_contract():
    assert hasattr(SourceAdapter, "discover")
    assert hasattr(SourceAdapter, "capabilities")


def test_hpc_provider_interface_contract_is_declarative():
    for method in (
        "capabilities",
        "validate_plan",
        "prepare",
        "render",
        "submit",
        "status",
        "logs",
        "cancel",
        "collect_results",
        "collect_metrics",
    ):
        assert hasattr(HPCProvider, method)


def test_artifact_and_assurance_interfaces_exist_without_implementations():
    assert all(hasattr(ArtifactStager, method) for method in ("plan", "stage", "verify"))
    assert all(hasattr(ExecutionMonitor, method) for method in ("status", "logs", "metrics"))
    assert hasattr(ResultVerifier, "verify")
    assert hasattr(ProvenanceRecorder, "record")
