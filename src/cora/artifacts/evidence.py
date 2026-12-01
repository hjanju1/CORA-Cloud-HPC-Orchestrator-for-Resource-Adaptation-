"""Run-bound, evidence-only artifact classification and binding.

Artifact discovery deliberately reports what a source snapshot references.  It
does not prove who owns an artifact, whether its bytes are intact, or whether
the target can consume it.  This module is the generic boundary for supplying
those facts from an independently verified evidence record.

No operation in this module transfers, converts, fetches, or stages an
artifact.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any, Mapping

from pydantic import Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.errors import CORAValidationError
from cora.core.enums import ArtifactClass
from cora.core.models import ArtifactManifest, CloudWorkloadSnapshot, FrozenModel, TargetCapabilityPassport, require_sha256, require_utc


class ArtifactEvidenceRecord(FrozenModel):
    """Evidence for one discovered artifact.

    ``source_reference`` is the identity observed in the source manifest.
    ``materialized_reference`` is optional and is only a verified local/source
    path or immutable source-side reference used by a later preparation step.
    It is never interpreted as proof of target availability.
    """

    artifact_id: str = Field(min_length=1)
    source_reference: str = Field(min_length=1)
    artifact_class: ArtifactClass
    # Storage references may have provenance and target-translation evidence
    # without file content.  A PVC is not a file, so requiring a digest here
    # would encourage fabricated content hashes.  The binder enforces a
    # digest for every non-storage artifact.
    content_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    digest_kind: str = Field(min_length=1)
    integrity_status: str = "VERIFIED"
    materialized_reference: str | None = None
    target_reference: str | None = None
    metadata: dict[str, str] = Field(default_factory=dict)
    provenance: tuple[str, ...] = Field(min_length=1)
    limitations: tuple[str, ...] = ()

    _sha256 = field_validator("content_sha256")(require_sha256)


class ArtifactEvidenceBundle(FrozenModel):
    """Immutable, explicitly supplied evidence bound to one source snapshot."""

    bundle_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    source_namespace: str = Field(min_length=1)
    source_kind: str = Field(min_length=1)
    source_name: str = Field(min_length=1)
    source_uid: str = Field(min_length=1)
    target_capability_passport_id: str | None = None
    target_capability_passport_hash: str | None = None
    bindings: tuple[ArtifactEvidenceRecord, ...] = Field(min_length=1)
    produced_at: datetime
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)
    limitations: tuple[str, ...] = ()

    _utc = field_validator("produced_at")(require_utc)
    _sha256 = field_validator("target_capability_passport_hash", "canonical_hash")(require_sha256)


def artifact_evidence_hash(bundle: ArtifactEvidenceBundle) -> str:
    """Return the canonical hash excluding the optional self-hash."""

    return sha256_digest(bundle.model_dump(mode="python", exclude={"canonical_hash"}))


def target_capability_hash(target: TargetCapabilityPassport) -> str:
    """Hash stable target capability evidence, excluding capture time.

    ``captured_at`` records when an observation was made, but is not itself a
    capability.  Including it in the binding hash made an otherwise identical
    target passport fail validation on every later planning invocation.  All
    other validated passport fields remain bound, including live observations,
    provenance, verification status, and provider metadata.
    """

    return sha256_digest(target.model_dump(mode="python", exclude={"captured_at"}))


def _legacy_target_capability_hash(target: TargetCapabilityPassport) -> str:
    """Return the pre-v1 hash used by already-issued evidence bundles."""

    return sha256_digest(target.model_dump(mode="python"))


def load_artifact_evidence(path: str | Path) -> ArtifactEvidenceBundle:
    """Load a structured bundle without treating its existence as validation."""

    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    return ArtifactEvidenceBundle.model_validate(payload)


def bind_artifact_evidence(
    manifest: ArtifactManifest,
    bundle: ArtifactEvidenceBundle,
    snapshot: CloudWorkloadSnapshot,
    *,
    run_id: str,
    target: TargetCapabilityPassport | None = None,
) -> ArtifactManifest:
    """Validate and bind explicit evidence to a discovered manifest.

    The function is deliberately strict.  It does not infer a class from an
    image name, path, registry, or workload family and it does not make a
    target-access claim from a source-side artifact record.
    """

    _validate_bundle_identity(bundle, manifest, snapshot, run_id, target)
    by_id: dict[str, ArtifactEvidenceRecord] = {}
    for record in bundle.bindings:
        if record.artifact_id in by_id:
            raise CORAValidationError(f"duplicate artifact evidence: {record.artifact_id}")
        by_id[record.artifact_id] = record

    known = {item.artifact_id for item in manifest.artifacts}
    unknown = sorted(set(by_id) - known)
    if unknown:
        raise CORAValidationError("artifact evidence references unknown artifacts: " + ",".join(unknown))
    missing = sorted(item.artifact_id for item in manifest.artifacts if item.required and item.artifact_id not in by_id)
    if missing:
        raise CORAValidationError("required artifact evidence is missing: " + ",".join(missing))

    bound: list[Any] = []
    for artifact in manifest.artifacts:
        record = by_id.get(artifact.artifact_id)
        if record is None:
            bound.append(artifact)
            continue
        if record.source_reference != artifact.uri_or_reference:
            raise CORAValidationError(
                f"artifact source reference mismatch for {artifact.artifact_id}"
            )
        if record.integrity_status != "VERIFIED":
            raise CORAValidationError(
                f"artifact integrity is not verified for {artifact.artifact_id}"
            )
        if artifact.artifact_type != "storage_reference" and record.content_sha256 is None:
            raise CORAValidationError(
                f"content SHA-256 is required for non-storage artifact {artifact.artifact_id}"
            )
        metadata = {
            **artifact.metadata,
            **record.metadata,
            "classification_evidence": ";".join(record.provenance),
            "evidence_bundle_id": bundle.bundle_id,
            "evidence_run_id": bundle.run_id,
            "source_snapshot_id": bundle.source_snapshot_id,
            "verified_digest_kind": record.digest_kind,
            "target_capability_passport_id": bundle.target_capability_passport_id or "",
        }
        if record.content_sha256 is not None:
            metadata["verified_source_sha256"] = record.content_sha256
        if record.materialized_reference is not None:
            metadata["verified_materialized_reference"] = record.materialized_reference
        if record.target_reference is not None:
            metadata["verified_target_reference"] = record.target_reference
        updates: dict[str, Any] = {
            "artifact_class": record.artifact_class,
            "metadata": metadata,
            "provenance": tuple(sorted(set(
                artifact.provenance + record.provenance + (f"artifact-evidence:{bundle.bundle_id}",)
            ))),
        }
        if record.materialized_reference is not None:
            updates["uri_or_reference"] = record.materialized_reference
        # A source digest can be different from a model revision or a
        # ConfigMap content fingerprint.  Keep the discovered digest unless
        # the evidence explicitly identifies a SHA-256 value for the same
        # artifact digest kind.
        if record.digest_kind in {"sha256", "oci_archive_sha256", "file_sha256"}:
            updates["digest"] = record.content_sha256
        bound.append(artifact.model_copy(update=updates))

    return manifest.model_copy(
        update={
            "manifest_id": "artifact-manifest-" + sha256_digest({
                "source_manifest": manifest.manifest_id,
                "evidence_bundle": bundle.bundle_id,
                "bindings": [item.model_dump(mode="python") for item in bound],
            })[:24],
            "artifacts": tuple(sorted(bound, key=lambda item: item.artifact_id)),
            "provenance": tuple(sorted(set(manifest.provenance + (f"artifact-evidence:{bundle.bundle_id}",)))),
        }
    )


def _validate_bundle_identity(
    bundle: ArtifactEvidenceBundle,
    manifest: ArtifactManifest,
    snapshot: CloudWorkloadSnapshot,
    run_id: str,
    target: TargetCapabilityPassport | None,
) -> None:
    if bundle.run_id != run_id:
        raise CORAValidationError("artifact evidence run binding mismatch")
    if bundle.source_snapshot_id != snapshot.snapshot_id or manifest.workload_snapshot_id != snapshot.snapshot_id:
        raise CORAValidationError("artifact evidence source snapshot mismatch")
    namespace, kind, name, uid = _source_identity(snapshot)
    if (bundle.source_namespace, bundle.source_kind, bundle.source_name, bundle.source_uid) != (namespace, kind, name, uid):
        raise CORAValidationError("artifact evidence Kubernetes source identity mismatch")
    if bundle.canonical_hash is not None and bundle.canonical_hash != artifact_evidence_hash(bundle):
        raise CORAValidationError("artifact evidence canonical hash mismatch")
    if target is not None:
        if bundle.target_capability_passport_id != target.passport_id:
            raise CORAValidationError("artifact evidence target capability binding mismatch")
        if bundle.target_capability_passport_hash not in {
            target_capability_hash(target),
            _legacy_target_capability_hash(target),
        }:
            raise CORAValidationError("artifact evidence target capability hash mismatch")


def _source_identity(snapshot: CloudWorkloadSnapshot) -> tuple[str, str, str, str]:
    facts: Mapping[str, Any] = {}
    try:
        parsed = json.loads(snapshot.source_metadata.get("kubernetes_facts", "{}"))
        if isinstance(parsed, Mapping):
            facts = parsed
    except (TypeError, json.JSONDecodeError):
        pass
    controller = facts.get("controller")
    provenance = controller.get("provenance") if isinstance(controller, Mapping) else None
    if isinstance(controller, Mapping) and isinstance(provenance, Mapping):
        values = (
            provenance.get("namespace"), provenance.get("kind"),
            provenance.get("name"), provenance.get("uid"),
        )
        if all(isinstance(value, str) and value for value in values):
            return values  # type: ignore[return-value]
    for observed in snapshot.execution_objects:
        if observed.name == snapshot.workload_identity or observed.kind not in {"Pod", ""}:
            uid = observed.metadata.get("uid")
            if uid:
                return (
                    observed.metadata.get("namespace") or snapshot.namespace_or_scope or "unknown",
                    observed.kind,
                    observed.name,
                    uid,
                )
    raise CORAValidationError("Kubernetes source UID is not present in the validated snapshot")
