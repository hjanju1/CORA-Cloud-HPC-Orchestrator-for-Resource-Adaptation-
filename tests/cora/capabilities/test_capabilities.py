from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from cora.analysis import analyze_snapshot
from cora.capabilities import (
    CapabilityMatchStatus,
    CapabilityRequirementStatus,
    DeclaredTargetCapabilityProfile,
    derive_capability_requirements,
    load_declared_target_profile,
    match_capabilities,
    normalize_source_capability,
    normalize_target_capability,
)
from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter
from tests.cora.sources.kubernetes.fixture_client import RecordingReadClient


ROOT = Path(__file__).parents[3]
NOW = datetime(2026, 10, 26, 14, 0, tzinfo=timezone.utc)


def _p0c_result():
    client = RecordingReadClient.from_file("p0c_statefulset.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="StatefulSet", workload_name="p0c-distributed-llm")
    )
    return snapshot, analyze_snapshot(snapshot)


def _profile(name: str):
    return load_declared_target_profile(ROOT / "config" / "targets" / name)


def test_source_capability_passport_is_normalized_with_provenance():
    source = KubernetesSourceAdapter(RecordingReadClient.from_file("p0c_statefulset.json")).capabilities()
    envelope = normalize_source_capability(source)
    assert envelope.provenance.source.value == "LIVE_DISCOVERED"
    assert envelope.passport.verification_status == "VERIFIED"
    assert envelope.passport.provider_metadata["access_mode"] == "READ_ONLY"


def test_declared_profiles_preserve_provenance_and_unknown_resources():
    mn5 = normalize_target_capability(_profile("mn5_declared.yaml"), captured_at=NOW)
    generic = normalize_target_capability(_profile("generic_batch_hpc.yaml"), captured_at=NOW)
    assert mn5.provenance.source.value == "DECLARED_BY_OPERATOR"
    assert mn5.passport.verification_status == "DECLARED_NOT_LIVE_VERIFIED"
    assert mn5.passport.gpu.available is None
    assert "COORDINATED_MULTI_RANK" in mn5.passport.supported_parallelism
    assert generic.passport.platform == "GENERIC_HPC"
    assert generic.passport.passport_id != mn5.passport.passport_id


def test_contradictory_target_profile_is_rejected():
    with pytest.raises((ValidationError, ValueError)):
        DeclaredTargetCapabilityProfile(
            target_id="contradictory",
            profile_source="DECLARED_BY_OPERATOR",
            verification_status="DECLARED_NOT_LIVE_VERIFIED",
            platform_family="HPC",
            scheduler={"independent_units_supported": False},
            parallelism={"independent_units": True},
        )


def test_p0c_requirements_and_capability_match_are_primitive_not_feasibility():
    _, result = _p0c_result()
    requirements = derive_capability_requirements(result)
    by_name = {item.name: item for item in requirements.requirements}
    assert by_name["coordinated_multi_rank"].status is CapabilityRequirementStatus.REQUIRED
    assert by_name["collective_communication"].status is CapabilityRequirementStatus.REQUIRED
    assert by_name["independent_units"].status is CapabilityRequirementStatus.NOT_REQUIRED

    target = normalize_target_capability(_profile("mn5_declared.yaml"), captured_at=NOW).passport
    report = match_capabilities(requirements, target)
    assert report.overall_status is CapabilityMatchStatus.SATISFIED
    assert report.capability_match_is_not_feasibility is True


def test_p0b_unresolved_semantics_propagate_to_capability_requirements_and_match():
    client = RecordingReadClient.from_file("p0b_job_7.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(namespace="cora-workloads", workload_kind="Job", workload_name="cora-p0b-llm-dynamic-7")
    )
    result = analyze_snapshot(snapshot)
    requirements = derive_capability_requirements(result)
    by_name = {item.name: item for item in requirements.requirements}
    assert by_name["independent_units"].status is CapabilityRequirementStatus.UNRESOLVED
    target = normalize_target_capability(_profile("mn5_declared.yaml"), captured_at=NOW).passport
    report = match_capabilities(requirements, target)
    assert report.overall_status is CapabilityMatchStatus.UNRESOLVED


def test_unknown_target_capability_is_not_treated_as_unsupported():
    profile = DeclaredTargetCapabilityProfile(
        target_id="unknown-target",
        profile_source="UNKNOWN",
        verification_status="UNKNOWN",
        platform_family="UNKNOWN",
    )
    target = normalize_target_capability(profile, captured_at=NOW).passport
    _, result = _p0c_result()
    requirements = derive_capability_requirements(result)
    report = match_capabilities(requirements, target)
    assert report.overall_status is CapabilityMatchStatus.UNRESOLVED
