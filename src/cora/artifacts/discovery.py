"""Structural artifact discovery from normalized source snapshots."""

from __future__ import annotations

import json
import hashlib
import re
from datetime import datetime, timezone
from typing import Iterable

from cora.core.canonical import sha256_digest
from cora.core.models import (
    ArtifactDescriptor,
    ArtifactManifest,
    CloudWorkloadSnapshot,
    CredentialReference,
)


def discover_artifact_manifest(
    snapshot: CloudWorkloadSnapshot,
    *,
    created_at: datetime | None = None,
    created_by: str = "cora-02-artifact-discovery",
) -> ArtifactManifest:
    """Discover artifacts structurally without classifying source names as public."""

    discovered: dict[str, ArtifactDescriptor] = {}
    facts = _facts(snapshot)

    for image in snapshot.container_images:
        _add(
            discovered,
            _descriptor(
                artifact_type="container_image",
                logical_name=image,
                reference=image,
                mutable="@sha256:" not in image,
                metadata={"source_format": "OCI", "source_scope": "SOURCE_PLATFORM"},
                provenance=(snapshot.snapshot_id,),
            ),
        )

    command_text = " ".join(snapshot.commands + snapshot.arguments)
    for model, revision in _model_references(command_text):
        _add(
            discovered,
            _descriptor(
                artifact_type="model",
                logical_name=model,
                reference=model,
                digest=revision if _looks_like_digest(revision) else None,
                mutable=not _looks_immutable_revision(revision),
                metadata={
                    "immutable_revision": revision,
                    "source_scope": "SOURCE_PLATFORM",
                },
                provenance=(snapshot.snapshot_id,),
            ),
        )

    for reference in _option_references(command_text, "--input"):
        _add(
            discovered,
            _descriptor(
                artifact_type="dataset_input",
                logical_name=reference.rsplit("/", 1)[-1],
                reference=reference,
                mutable=True,
                metadata={"source_scope": "SOURCE_PLATFORM"},
                provenance=(snapshot.snapshot_id,),
            ),
        )
    for reference in _option_references(command_text, "--output") + _option_references(command_text, "--summary-path"):
        _add(
            discovered,
            _descriptor(
                artifact_type="output_location",
                logical_name=reference.rsplit("/", 1)[-1],
                reference=reference,
                required=False,
                mutable=True,
                metadata={"source_scope": "SOURCE_PLATFORM"},
                provenance=(snapshot.snapshot_id,),
            ),
        )

    for command in _independently_materializable_commands(snapshot):
        if command:
            _add(
                discovered,
                _descriptor(
                    artifact_type="executable",
                    logical_name=command,
                    reference=f"command://{command}",
                    metadata={"source_scope": "SOURCE_PLATFORM"},
                    provenance=(snapshot.snapshot_id,),
                ),
            )

    for reference in snapshot.artifact_references:
        configmap = _configmap_evidence(facts, reference)
        digest = _configmap_digest(facts, reference)
        metadata = {
            "source_scope": "SOURCE_PLATFORM",
            "reference_kind": "ConfigMap",
        }
        if configmap is not None:
            provenance = configmap.get("provenance")
            if isinstance(provenance, dict) and provenance.get("object_digest"):
                metadata["kubernetes_object_digest"] = str(provenance["object_digest"])
            metadata["content_fingerprint_status"] = (
                "COMPLETE" if digest is not None else "INCOMPLETE_EVIDENCE"
            )
        _add(
            discovered,
            _descriptor(
                artifact_type="configuration",
                logical_name=reference,
                reference=f"kubernetes://configmap/{snapshot.namespace_or_scope or 'unknown'}/{reference}",
                digest=digest,
                mutable=True,
                metadata=metadata,
                provenance=(snapshot.snapshot_id,),
            ),
        )

    for volume in snapshot.volumes:
        volume_name, separator, source = volume.partition(":")
        source_type, separator, claim = source.partition(":") if separator else ("", "", "")
        if source_type != "persistentVolumeClaim":
            continue
        # A PVC with no claimName is incomplete source evidence.  Do not
        # invent a claim from the volume name or emit an unusable URI.
        if not claim:
            continue
        _add(
            discovered,
            _descriptor(
                artifact_type="storage_reference",
                logical_name=claim,
                reference=f"kubernetes://persistentvolumeclaim/{snapshot.namespace_or_scope or 'unknown'}/{claim}",
                mutable=True,
                metadata={"source_scope": "SOURCE_PLATFORM", "reference_kind": "PersistentVolumeClaim", "volume_name": volume_name},
                provenance=(snapshot.snapshot_id,),
            ),
        )

    artifacts = tuple(sorted(discovered.values(), key=lambda item: item.artifact_id))
    credentials = _credential_references(facts)
    manifest_id = "artifact-manifest-" + sha256_digest(
        {
            "workload_snapshot_id": snapshot.snapshot_id,
            "artifacts": [item.model_dump(mode="python") for item in artifacts],
            "credential_references": [item.model_dump(mode="python") for item in credentials],
        }
    )[:24]
    return ArtifactManifest(
        manifest_id=manifest_id,
        workload_snapshot_id=snapshot.snapshot_id,
        artifacts=artifacts,
        credential_references=credentials,
        created_at=created_at or datetime.now(timezone.utc),
        created_by=created_by,
        provenance=(snapshot.snapshot_id,),
    )


def _descriptor(
    *,
    artifact_type: str,
    logical_name: str,
    reference: str,
    provenance: tuple[str, ...],
    digest: str | None = None,
    size: int | None = None,
    media_type: str | None = None,
    required: bool = True,
    mutable: bool = False,
    metadata: dict[str, str] | None = None,
) -> ArtifactDescriptor:
    artifact_id = "artifact-" + sha256_digest(
        {"type": artifact_type, "name": logical_name, "reference": reference}
    )[:24]
    return ArtifactDescriptor(
        artifact_id=artifact_id,
        logical_name=logical_name,
        artifact_type=artifact_type,
        uri_or_reference=reference,
        digest=digest,
        size=size,
        media_type=media_type,
        required=required,
        mutable=mutable,
        metadata=metadata or {},
        provenance=provenance,
    )


def _add(discovered: dict[str, ArtifactDescriptor], descriptor: ArtifactDescriptor) -> None:
    discovered.setdefault(descriptor.artifact_id, descriptor)


def _independently_materializable_commands(snapshot: CloudWorkloadSnapshot) -> tuple[str, ...]:
    """Return commands that are artifacts separate from a container image.

    Kubernetes command and args fields describe the process launched *inside*
    the container.  When an image is present, those values are execution
    metadata and are not independently transferable artifacts.  A workload
    without a container image still has a command supplied by the source
    platform and therefore retains executable discovery.
    """

    if snapshot.container_images:
        return ()
    return snapshot.commands


def _model_references(text: str) -> tuple[tuple[str, str], ...]:
    model = re.search(r"(?:^|\s)--model\s+(\S+)", text)
    revision = re.search(r"(?:^|\s)--model-revision\s+(\S+)", text)
    if model and revision:
        return ((model.group(1), revision.group(1)),)
    return ()


def _option_references(text: str, option: str) -> tuple[str, ...]:
    return tuple(match.group(1) for match in re.finditer(re.escape(option) + r"\s+(\S+)", text))


def _looks_like_digest(value: str) -> bool:
    return bool(re.fullmatch(r"sha256:[0-9a-f]{64}", value))


def _looks_immutable_revision(value: str) -> bool:
    return bool(re.fullmatch(r"[0-9a-f]{40,64}", value)) or _looks_like_digest(value)


def _facts(snapshot: CloudWorkloadSnapshot) -> dict[str, object]:
    try:
        value = json.loads(snapshot.source_metadata.get("kubernetes_facts", "{}"))
    except json.JSONDecodeError:
        return {}
    return value if isinstance(value, dict) else {}


def _configmap_evidence(facts: dict[str, object], name: str) -> dict[str, object] | None:
    for item in facts.get("config_maps", []) if isinstance(facts.get("config_maps"), list) else []:
        if isinstance(item, dict) and item.get("name") == name:
            return item
    return None


def _configmap_digest(facts: dict[str, object], name: str) -> str | None:
    """Fingerprint complete relevant ConfigMap content, independent of key order.

    ``content_digests`` contains one digest per value and is not itself a
    fingerprint of the ConfigMap.  The bounded content is used only when it
    covers every relevant key and its per-key digest/size evidence verifies.
    Missing or partial evidence returns ``None`` so resolution remains
    fail-closed.
    """

    item = _configmap_evidence(facts, name)
    if item is None:
        return None

    bounded = item.get("bounded_content")
    digests = item.get("content_digests")
    sizes = item.get("content_sizes")
    if not all(isinstance(value, dict) for value in (bounded, digests, sizes)):
        return None

    bounded = {str(key): str(value) for key, value in bounded.items()}
    digests = {str(key): str(value) for key, value in digests.items()}
    sizes = {str(key): value for key, value in sizes.items()}
    referenced_keys = item.get("referenced_keys")
    if not isinstance(referenced_keys, list):
        return None
    relevant_keys = {str(key) for key in referenced_keys if str(key)} or set(digests)
    if set(bounded) != relevant_keys or not relevant_keys.issubset(digests) or not relevant_keys.issubset(sizes):
        return None

    for key in sorted(relevant_keys):
        value = bounded[key]
        if hashlib.sha256(value.encode("utf-8")).hexdigest() != digests[key]:
            return None
        if sizes[key] != len(value.encode("utf-8")):
            return None

    return sha256_digest({"configmap_data": {key: bounded[key] for key in sorted(relevant_keys)}})


def _credential_references(facts: dict[str, object]) -> tuple[CredentialReference, ...]:
    found: dict[tuple[str, str, str | None], CredentialReference] = {}
    controller = facts.get("controller")
    containers = controller.get("containers", []) if isinstance(controller, dict) else []
    for container in containers if isinstance(containers, list) else []:
        references = container.get("credential_references", []) if isinstance(container, dict) else []
        for reference in references if isinstance(references, list) else []:
            if not isinstance(reference, dict):
                continue
            item = CredentialReference(
                provider="kubernetes",
                kind="Secret",
                name=str(reference.get("name", "")),
                key=str(reference["key"]) if reference.get("key") is not None else None,
            )
            found[(item.kind, item.name, item.key)] = item
    return tuple(sorted(found.values(), key=lambda item: (item.kind, item.name, item.key or "")))
