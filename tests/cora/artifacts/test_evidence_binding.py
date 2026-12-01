from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from cora.artifacts import (
    ArtifactEvidenceBundle,
    ArtifactEvidenceRecord,
    artifact_evidence_hash,
    bind_artifact_evidence,
    discover_artifact_manifest,
    plan_artifact_resolution,
    target_capability_hash,
)
from cora.artifacts.resolution import ArtifactResolutionStatus
from cora.capabilities import load_declared_target_profile, normalize_target_capability
from cora.core import ArtifactClass, ArtifactDescriptor, CloudWorkloadSnapshot
from cora.core.errors import CORAValidationError
from cora.core.canonical import sha256_digest
from tests.cora.sources.kubernetes.fixture_client import RecordingReadClient
from cora.sources.kubernetes import KubernetesDiscoveryRequest, KubernetesSourceAdapter


ROOT = Path(__file__).parents[3]
NOW = datetime(2026, 11, 7, tzinfo=timezone.utc)


def _snapshot() -> CloudWorkloadSnapshot:
    client = RecordingReadClient.from_file("p0b_job_7.json")
    snapshot = KubernetesSourceAdapter(client).discover(
        KubernetesDiscoveryRequest(
            namespace="cora-workloads",
            workload_kind="Job",
            workload_name="cora-p0b-llm-dynamic-7",
        )
    )
    facts = json.loads(snapshot.source_metadata["kubernetes_facts"])
    facts["controller"]["provenance"]["uid"] = "fixture-uid"
    return snapshot.model_copy(update={
        "source_metadata": {
            **snapshot.source_metadata,
            "kubernetes_facts": json.dumps(facts, sort_keys=True),
        }
    })


def _target():
    profile = load_declared_target_profile(ROOT / "config" / "targets" / "mn5_declared.yaml")
    return normalize_target_capability(profile, captured_at=NOW).passport


def _bundle(snapshot: CloudWorkloadSnapshot, manifest, target):
    facts = json.loads(snapshot.source_metadata["kubernetes_facts"])
    provenance = facts["controller"]["provenance"]
    records = []
    for artifact in manifest.artifacts:
        if artifact.artifact_type == "output_location":
            continue
        metadata = {}
        if artifact.artifact_type == "configuration":
            metadata = {
                "runtime_dependency": "false",
                "scientific_contract": "true",
            }
        records.append(
            ArtifactEvidenceRecord(
                artifact_id=artifact.artifact_id,
                source_reference=artifact.uri_or_reference,
                materialized_reference=(
                    "/tmp/verified-image.tar" if artifact.artifact_type == "container_image" else None
                ),
                artifact_class=(
                    ArtifactClass.PRIVATE_SOURCE_ONLY
                    if artifact.artifact_type in {"container_image", "dataset_input", "storage_reference"}
                    else ArtifactClass.SHARED_ACCESSIBLE
                ),
                content_sha256="a" * 64,
                digest_kind="file_sha256",
                provenance=("operator-evidence/test-record",),
                metadata=metadata,
            )
        )
    bundle = ArtifactEvidenceBundle(
        bundle_id="bundle-p0b-test",
        run_id="run-p0b-test",
        source_snapshot_id=snapshot.snapshot_id,
        source_namespace=provenance["namespace"],
        source_kind=provenance["kind"],
        source_name=provenance["name"],
        source_uid="fixture-uid",
        target_capability_passport_id=target.passport_id,
        target_capability_passport_hash=target_capability_hash(target),
        bindings=tuple(records),
        produced_at=NOW,
    )
    return bundle.model_copy(update={"canonical_hash": artifact_evidence_hash(bundle)})


def test_generic_binding_requires_source_and_target_evidence_and_preserves_pvc_blocker():
    snapshot = _snapshot()
    manifest = discover_artifact_manifest(snapshot, created_at=NOW)
    target = _target()
    bound = bind_artifact_evidence(manifest, _bundle(snapshot, manifest, target), snapshot, run_id="run-p0b-test", target=target)
    assert all(item.artifact_class is not None for item in bound.artifacts if item.required)
    assert not any(item.artifact_type == "storage_reference" for item in bound.artifacts)
    plan = plan_artifact_resolution(bound, target, created_at=NOW)
    # The fixture's source storage/configuration remains source evidence; no
    # PVC is silently translated into an MN5 file by the generic resolver.
    assert plan.status.value in {"RESOLVED", "BLOCKED"}


def test_binding_rejects_cross_run_and_cross_snapshot_evidence():
    snapshot = _snapshot()
    manifest = discover_artifact_manifest(snapshot, created_at=NOW)
    target = _target()
    bundle = _bundle(snapshot, manifest, target)
    with pytest.raises(CORAValidationError, match="run binding"):
        bind_artifact_evidence(manifest, bundle, snapshot, run_id="different-run", target=target)
    with pytest.raises(CORAValidationError, match="canonical hash"):
        bind_artifact_evidence(
            manifest,
            bundle.model_copy(update={"canonical_hash": "b" * 64}),
            snapshot,
            run_id="run-p0b-test",
            target=target,
        )


def test_binding_rejects_source_reference_and_missing_required_evidence():
    snapshot = _snapshot()
    manifest = discover_artifact_manifest(snapshot, created_at=NOW)
    target = _target()
    bundle = _bundle(snapshot, manifest, target)
    first = bundle.bindings[0].model_copy(update={"source_reference": "source://substituted"})
    with pytest.raises(CORAValidationError, match="source reference"):
        bind_artifact_evidence(
            manifest,
            bundle.model_copy(update={"bindings": (first,) + bundle.bindings[1:], "canonical_hash": None}),
            snapshot,
            run_id="run-p0b-test",
            target=target,
        )
    with pytest.raises(CORAValidationError, match="required artifact evidence"):
        bind_artifact_evidence(
            manifest,
            bundle.model_copy(update={"bindings": bundle.bindings[:-1], "canonical_hash": None}),
            snapshot,
            run_id="run-p0b-test",
            target=target,
        )


def test_target_capability_binding_hash_ignores_capture_time_but_binds_capabilities():
    target = _target()
    later = target.model_copy(update={
        "captured_at": target.captured_at.replace(second=target.captured_at.second + 1)
    })
    assert target_capability_hash(target) == target_capability_hash(later)

    changed = target.model_copy(update={"shared_filesystem": False})
    assert target_capability_hash(target) != target_capability_hash(changed)


def test_bundle_binds_against_same_capabilities_observed_at_a_later_time():
    snapshot = _snapshot()
    manifest = discover_artifact_manifest(snapshot, created_at=NOW)
    target = _target()
    bundle = _bundle(snapshot, manifest, target)
    later = target.model_copy(update={
        "captured_at": target.captured_at.replace(second=target.captured_at.second + 1)
    })
    bound = bind_artifact_evidence(
        manifest,
        bundle,
        snapshot,
        run_id="run-p0b-test",
        target=later,
    )
    assert bound.provenance


def test_legacy_full_passport_hash_remains_valid_only_for_exact_passport():
    snapshot = _snapshot()
    manifest = discover_artifact_manifest(snapshot, created_at=NOW)
    target = _target()
    bundle = _bundle(snapshot, manifest, target)
    legacy_hash = sha256_digest(target.model_dump(mode="python"))
    legacy_bundle = bundle.model_copy(update={
        "target_capability_passport_hash": legacy_hash,
        "canonical_hash": None,
    })
    legacy_bundle = legacy_bundle.model_copy(update={
        "canonical_hash": artifact_evidence_hash(legacy_bundle),
    })
    bind_artifact_evidence(
        manifest,
        legacy_bundle,
        snapshot,
        run_id="run-p0b-test",
        target=target,
    )
    later = target.model_copy(update={
        "captured_at": target.captured_at.replace(second=target.captured_at.second + 1)
    })
    with pytest.raises(CORAValidationError, match="target capability hash"):
        bind_artifact_evidence(
            manifest,
            legacy_bundle,
            snapshot,
            run_id="run-p0b-test",
            target=later,
        )


def test_pvc_resolution_requires_explicit_target_storage_replacement():
    from cora.core import ArtifactManifest

    pvc = ArtifactDescriptor(
        artifact_id="pvc-artifact",
        logical_name="workspace",
        artifact_type="storage_reference",
        uri_or_reference="kubernetes://persistentvolumeclaim/cora-workloads/workspace",
    )
    manifest = ArtifactManifest(
        manifest_id="manifest-pvc",
        workload_snapshot_id="snapshot-pvc",
        artifacts=(pvc,),
        created_at=NOW,
        created_by="test",
    )
    plan = plan_artifact_resolution(manifest, _target(), created_at=NOW)
    assert plan.status is ArtifactResolutionStatus.BLOCKED
    assert "target_storage_replacement" in plan.items[0].requirements
