"""Concrete, non-mutating artifact materialization planning."""

from __future__ import annotations

from datetime import datetime, timezone
from cora.core.enums import ArtifactAction

from .models import (
    ArtifactMaterializationItem,
    ArtifactMaterializationPlan,
    ArtifactMaterializationRequest,
    ArtifactMaterializationStatus,
)


def build_unresolved_artifact_plan(
    *,
    target_id: str,
    target_staging_root: str | None = None,
    created_at: datetime | None = None,
) -> ArtifactMaterializationPlan:
    """Return a conservative plan when source artifacts are not resolved.

    This helper deliberately contains no workload-specific artifact knowledge.
    A caller with validated source evidence may provide a concrete immutable
    ``ArtifactMaterializationPlan`` to the provider instead.
    """
    now = created_at or datetime.now(timezone.utc)
    return ArtifactMaterializationPlan(
        plan_id=f"materialization-plan-unresolved-{target_id}-v1",
        target_id=target_id,
        items=(),
        status=ArtifactMaterializationStatus.BLOCKED,
        unresolved_artifacts=(
            "ARTIFACT_RESOLUTION_INCOMPLETE",
            "SOURCE_CONTAINER_MATERIALIZATION_UNRESOLVED",
        ),
        source_container_materialization="UNRESOLVED",
        target_staging_root=target_staging_root,
        created_at=now,
    )


def plan_artifact_materialization(
    requests: tuple[ArtifactMaterializationRequest, ...],
    *,
    target_id: str,
    target_staging_root: str | None,
    source_container_materialization_available: bool = False,
    container_runtime_verified: bool = False,
    created_at: datetime | None = None,
) -> ArtifactMaterializationPlan:
    """Resolve concrete artifact actions without transferring or converting anything."""

    now = created_at or datetime.now(timezone.utc)
    items: list[ArtifactMaterializationItem] = []
    for request in sorted(requests, key=lambda item: item.artifact_id):
        preconditions = list(request.preconditions)
        target_reference = None
        if target_staging_root and request.target_subpath:
            target_reference = (
                f"{target_staging_root.rstrip('/')}/{request.target_subpath.lstrip('/')}"
            )
        elif request.action in {ArtifactAction.NO_TRANSFER_REQUIRED, ArtifactAction.REFERENCE_EXISTING}:
            target_reference = request.source_reference
        if request.action in {ArtifactAction.STAGE_PRIVATE, ArtifactAction.CONVERT_CONTAINER}:
            if not target_staging_root:
                preconditions.append("TARGET_STAGING_ROOT_RESOLVED")
            if request.action is ArtifactAction.CONVERT_CONTAINER:
                if not source_container_materialization_available:
                    preconditions.append("SOURCE_CONTAINER_MATERIALIZATION_AVAILABLE")
                if not container_runtime_verified:
                    preconditions.append("CONTAINER_RUNTIME_LIVE_VERIFIED")
        status = ArtifactMaterializationStatus.RESOLVED if not preconditions else ArtifactMaterializationStatus.BLOCKED
        items.append(ArtifactMaterializationItem(
            artifact_id=request.artifact_id,
            logical_name=request.logical_name,
            source_reference=request.source_reference,
            digest=request.digest,
            action=request.action,
            target_reference=target_reference,
            preconditions=tuple(sorted(set(preconditions))),
            integrity_status=request.integrity_status,
            status=status,
        ))
    unresolved = tuple(sorted({
        reason
        for item in items if item.status is not ArtifactMaterializationStatus.RESOLVED
        for reason in item.preconditions
    }))
    return ArtifactMaterializationPlan(
        plan_id=f"materialization-plan-{target_id}-v1",
        target_id=target_id,
        items=tuple(items),
        status=ArtifactMaterializationStatus.RESOLVED if not unresolved else ArtifactMaterializationStatus.BLOCKED,
        unresolved_artifacts=unresolved,
        source_container_materialization=(
            "AVAILABLE" if source_container_materialization_available else "UNRESOLVED"
        ),
        target_staging_root=target_staging_root,
        created_at=now,
    )
