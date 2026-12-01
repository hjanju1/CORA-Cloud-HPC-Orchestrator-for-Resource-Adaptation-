"""Artifact resolution planning; no staging or transfer is performed."""

from __future__ import annotations

from enum import Enum
from datetime import datetime, timezone

from pydantic import BaseModel, ConfigDict, Field

from cora.core.enums import ArtifactAction, ArtifactClass
from cora.core.models import ArtifactDescriptor, ArtifactManifest, TargetCapabilityPassport

from .classification import ArtifactClassificationStatus, classify_artifact


class ArtifactResolutionStatus(str, Enum):
    RESOLVED = "RESOLVED"
    UNRESOLVED = "UNRESOLVED"
    BLOCKED = "BLOCKED"
    CONFLICTING = "CONFLICTING"


class ArtifactResolutionItem(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    artifact: ArtifactDescriptor
    classification_status: ArtifactClassificationStatus
    planned_action: ArtifactAction | None = None
    status: ArtifactResolutionStatus
    reason: str = Field(min_length=1)
    requirements: tuple[str, ...] = ()
    target_assumptions: tuple[str, ...] = ()


class ArtifactResolutionPlan(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str = Field(min_length=1)
    workload_snapshot_id: str = Field(min_length=1)
    manifest_id: str = Field(min_length=1)
    items: tuple[ArtifactResolutionItem, ...] = ()
    status: ArtifactResolutionStatus
    blocking_reasons: tuple[str, ...] = ()
    created_at: datetime
    planner_version: str = "cora.artifact-resolution/v1"

    @classmethod
    def from_manifest(
        cls,
        manifest: ArtifactManifest,
        target: TargetCapabilityPassport | None = None,
        *,
        created_at: datetime | None = None,
    ) -> "ArtifactResolutionPlan":
        items: list[ArtifactResolutionItem] = []
        blockers: list[str] = []
        for artifact in manifest.artifacts:
            item = _resolve_item(artifact, target)
            items.append(item)
            if item.status is not ArtifactResolutionStatus.RESOLVED and artifact.required:
                blockers.append(f"{item.status.value.lower()}:{artifact.artifact_id}")
        status = (
            ArtifactResolutionStatus.RESOLVED
            if not blockers
            else ArtifactResolutionStatus.BLOCKED
        )
        return cls(
            plan_id=f"resolution-{manifest.manifest_id}",
            workload_snapshot_id=manifest.workload_snapshot_id or "unknown-snapshot",
            manifest_id=manifest.manifest_id,
            items=tuple(sorted(items, key=lambda item: item.artifact.artifact_id)),
            status=status,
            blocking_reasons=tuple(sorted(blockers)),
            created_at=created_at or datetime.now(timezone.utc),
        )


def plan_artifact_resolution(
    manifest: ArtifactManifest,
    target: TargetCapabilityPassport | None = None,
    *,
    created_at: datetime | None = None,
) -> ArtifactResolutionPlan:
    return ArtifactResolutionPlan.from_manifest(manifest, target, created_at=created_at)


def _resolve_item(artifact: ArtifactDescriptor, target: TargetCapabilityPassport | None) -> ArtifactResolutionItem:
    classification = classify_artifact(artifact)
    if classification.status is ArtifactClassificationStatus.CONFLICTING:
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            status=ArtifactResolutionStatus.CONFLICTING,
            reason=classification.reason,
        )
    # A PVC is a source-platform storage object, not a file that can be copied
    # to MN5.  Surface that blocker even before its class is supplied so an
    # unresolved class cannot obscure the required translation decision.
    if artifact.artifact_type == "storage_reference" and artifact.metadata.get("storage_translation_verified") != "true":
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            status=ArtifactResolutionStatus.BLOCKED,
            reason="Kubernetes storage dependency requires an explicit target-side replacement",
            requirements=("target_storage_replacement", "storage_translation_evidence"),
            target_assumptions=("PVC is not directly transferable to MN5",),
        )
    if classification.artifact_class is None:
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            status=ArtifactResolutionStatus.UNRESOLVED,
            reason="artifact class is not established by explicit evidence",
            requirements=("artifact_classification",),
        )
    if target is None:
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            status=ArtifactResolutionStatus.UNRESOLVED,
            reason="target capability passport is required to select a resolution action",
            requirements=("target_capability_passport",),
        )

    # A Kubernetes PVC is a source-platform storage object, not a file that
    # can be copied to MN5.  It can only be resolved when an independently
    # governed target-side replacement is explicitly described.
    if artifact.artifact_type == "storage_reference":
        target_reference = artifact.metadata.get("verified_target_reference")
        if not target_reference:
            return ArtifactResolutionItem(
                artifact=artifact,
                classification_status=classification.status,
                status=ArtifactResolutionStatus.UNRESOLVED,
                reason="storage translation is marked verified but has no target reference",
                requirements=("verified_target_reference",),
            )
        translation_status = artifact.metadata.get("storage_translation_status", "")
        if translation_status not in {
            "DIRECTORY_ACCESS_VERIFIED_NOT_ARTIFACT_STAGED",
            "TARGET_REPLACEMENT_VERIFIED",
        }:
            return ArtifactResolutionItem(
                artifact=artifact,
                classification_status=classification.status,
                status=ArtifactResolutionStatus.BLOCKED,
                reason="storage translation evidence does not establish an approved target replacement",
                requirements=("storage_translation_status",),
            )
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            planned_action=ArtifactAction.REFERENCE_EXISTING,
            status=ArtifactResolutionStatus.RESOLVED,
            reason="source storage dependency is represented by an explicitly verified target reference; source contents are not claimed staged",
            requirements=("storage_translation_evidence", "shared_reference"),
            target_assumptions=(
                f"target_reference={target_reference}",
                f"storage_translation_status={translation_status}",
            ),
        )

    if artifact.artifact_type == "configuration" and artifact.metadata.get("runtime_dependency") == "false":
        missing = tuple(
            requirement
            for requirement, present in (
                ("configmap_content_fingerprint", bool(artifact.digest)),
                ("kubernetes_object_provenance_digest", bool(artifact.metadata.get("kubernetes_object_digest"))),
            )
            if not present
        )
        if missing:
            return ArtifactResolutionItem(
                artifact=artifact,
                classification_status=classification.status,
                status=ArtifactResolutionStatus.UNRESOLVED,
                reason="source-side ConfigMap contract evidence is incomplete",
                requirements=missing,
            )
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            planned_action=ArtifactAction.NO_TRANSFER_REQUIRED,
            status=ArtifactResolutionStatus.RESOLVED,
            reason="ConfigMap is retained as source-side scientific-contract evidence and is not read at runtime",
            requirements=("source_side_scientific_contract_evidence",),
            target_assumptions=("runtime_dependency=false",),
        )

    if artifact.artifact_type == "configuration" and artifact.metadata.get("runtime_dependency") == "true" and artifact.metadata.get("content_alias_artifact_id"):
        missing = tuple(
            requirement
            for requirement, present in (
                ("configuration_translation_kind", bool(artifact.metadata.get("translation_kind"))),
                ("content_alias_artifact_id", bool(artifact.metadata.get("content_alias_artifact_id"))),
                ("canonical_content_sha256", bool(artifact.metadata.get("canonical_content_sha256"))),
                ("verified_target_reference", bool(artifact.metadata.get("verified_target_reference"))),
            )
            if not present
        )
        if missing:
            return ArtifactResolutionItem(
                artifact=artifact,
                classification_status=classification.status,
                status=ArtifactResolutionStatus.BLOCKED,
                reason="ConfigMap content alias lacks complete target dataset translation evidence",
                requirements=missing,
            )
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            planned_action=ArtifactAction.NO_TRANSFER_REQUIRED,
            status=ArtifactResolutionStatus.RESOLVED,
            reason="ConfigMap bytes are bound to the independently verified dataset artifact and are not staged separately",
            requirements=("configmap_dataset_content_binding",),
            target_assumptions=(
                f"content_alias_artifact_id={artifact.metadata['content_alias_artifact_id']}",
                "target_dataset_materialization_is_separate",
            ),
        )

    if artifact.artifact_type == "configuration" and artifact.metadata.get("runtime_dependency") == "true":
        missing = tuple(
            requirement
            for requirement, present in (
                ("configuration_translation_kind", bool(artifact.metadata.get("translation_kind"))),
                ("verified_target_reference", bool(artifact.metadata.get("verified_target_reference"))),
                ("configmap_content_fingerprint", bool(artifact.digest)),
            )
            if not present
        )
        if missing:
            return ArtifactResolutionItem(
                artifact=artifact,
                classification_status=classification.status,
                status=ArtifactResolutionStatus.BLOCKED,
                reason="runtime configuration requires explicit target-side materialization evidence",
                requirements=missing,
            )
        if classification.artifact_class is not ArtifactClass.PRIVATE_SOURCE_ONLY or "private_staging" not in set(target.artifact_access):
            return ArtifactResolutionItem(
                artifact=artifact,
                classification_status=classification.status,
                status=ArtifactResolutionStatus.UNRESOLVED,
                reason="runtime configuration requires private staging access",
                requirements=("private_staging",),
            )
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            planned_action=ArtifactAction.STAGE_PRIVATE,
            status=ArtifactResolutionStatus.RESOLVED,
            reason="runtime configuration has an explicit target-side translation and private staging plan",
            requirements=("configuration_translation", "private_staging"),
            target_assumptions=(f"target_reference={artifact.metadata['verified_target_reference']}",),
        )

    access = set(target.artifact_access)
    if artifact.artifact_type == "container_image" and _needs_container_conversion(artifact, target):
        if target.provider_metadata.get("container_conversion_supported") == "true":
            return ArtifactResolutionItem(
                artifact=artifact,
                classification_status=classification.status,
                planned_action=ArtifactAction.CONVERT_CONTAINER,
                status=ArtifactResolutionStatus.RESOLVED,
                reason="target does not declare direct source format support and declares conversion support",
                requirements=("compatible_container_runtime_or_conversion",),
            )
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification.status,
            status=ArtifactResolutionStatus.UNRESOLVED,
            reason="target does not declare compatible container format or conversion support",
            requirements=("compatible_container_runtime_or_conversion",),
        )

    if classification.artifact_class is ArtifactClass.PUBLIC_REPRODUCIBLE:
        action = ArtifactAction.FETCH_PUBLIC if "public_fetch" in access else None
        return _item_or_unresolved(artifact, classification.status, action, "public_fetch", target)
    if classification.artifact_class is ArtifactClass.SHARED_ACCESSIBLE:
        action = ArtifactAction.REFERENCE_EXISTING if "shared_reference" in access else None
        return _item_or_unresolved(artifact, classification.status, action, "shared_reference", target)
    if classification.artifact_class is ArtifactClass.PRIVATE_SOURCE_ONLY:
        action = ArtifactAction.STAGE_PRIVATE if "private_staging" in access else None
        return _item_or_unresolved(artifact, classification.status, action, "private_staging", target)
    return ArtifactResolutionItem(
        artifact=artifact,
        classification_status=classification.status,
        status=ArtifactResolutionStatus.UNRESOLVED,
        reason="no resolution rule applies",
    )


def _item_or_unresolved(
    artifact: ArtifactDescriptor,
    classification_status: ArtifactClassificationStatus,
    action: ArtifactAction | None,
    requirement: str,
    target: TargetCapabilityPassport,
) -> ArtifactResolutionItem:
    if action is not None:
        return ArtifactResolutionItem(
            artifact=artifact,
            classification_status=classification_status,
            planned_action=action,
            status=ArtifactResolutionStatus.RESOLVED,
            reason=f"target declares {requirement}",
            requirements=(requirement,),
        )
    return ArtifactResolutionItem(
        artifact=artifact,
        classification_status=classification_status,
        status=ArtifactResolutionStatus.UNRESOLVED,
        reason=f"target does not declare required artifact access: {requirement}",
        requirements=(requirement,),
    )


def _needs_container_conversion(artifact: ArtifactDescriptor, target: TargetCapabilityPassport) -> bool:
    accepted = {value.upper() for value in target.container_runtime}
    return artifact.metadata.get("source_format", "").upper() == "OCI" and "OCI" not in accepted
