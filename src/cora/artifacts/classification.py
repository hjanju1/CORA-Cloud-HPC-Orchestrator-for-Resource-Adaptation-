"""Evidence-based artifact class resolution."""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field

from cora.core.enums import ArtifactClass
from cora.core.models import ArtifactDescriptor


class ArtifactClassificationStatus(str, Enum):
    RESOLVED = "RESOLVED"
    UNRESOLVED = "UNRESOLVED"
    CONFLICTING = "CONFLICTING"


class ArtifactClassification(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    artifact_id: str = Field(min_length=1)
    artifact_class: ArtifactClass | None = None
    status: ArtifactClassificationStatus
    reason: str = Field(min_length=1)
    evidence: tuple[str, ...] = ()


def classify_artifact(artifact: ArtifactDescriptor) -> ArtifactClassification:
    """Resolve a class only from explicit classification evidence."""

    if artifact.artifact_class is not None:
        return ArtifactClassification(
            artifact_id=artifact.artifact_id,
            artifact_class=artifact.artifact_class,
            status=ArtifactClassificationStatus.RESOLVED,
            reason="artifact descriptor carries explicit class metadata",
            evidence=("artifact_descriptor.artifact_class",),
        )
    metadata = artifact.metadata
    flags = {
        "public": metadata.get("classification.public_immutable") == "true",
        "shared": metadata.get("classification.shared_accessible") == "true",
        "private": metadata.get("classification.private_source_only") == "true",
    }
    selected = [name for name, enabled in flags.items() if enabled]
    if len(selected) > 1:
        return ArtifactClassification(
            artifact_id=artifact.artifact_id,
            status=ArtifactClassificationStatus.CONFLICTING,
            reason="artifact has contradictory explicit class evidence",
            evidence=tuple(selected),
        )
    if selected == ["public"]:
        return ArtifactClassification(
            artifact_id=artifact.artifact_id,
            artifact_class=ArtifactClass.PUBLIC_REPRODUCIBLE,
            status=ArtifactClassificationStatus.RESOLVED,
            reason="explicit immutable public/reproducible evidence is present",
            evidence=("classification.public_immutable",),
        )
    if selected == ["shared"]:
        return ArtifactClassification(
            artifact_id=artifact.artifact_id,
            artifact_class=ArtifactClass.SHARED_ACCESSIBLE,
            status=ArtifactClassificationStatus.RESOLVED,
            reason="explicit shared-access evidence is present",
            evidence=("classification.shared_accessible",),
        )
    if selected == ["private"]:
        return ArtifactClassification(
            artifact_id=artifact.artifact_id,
            artifact_class=ArtifactClass.PRIVATE_SOURCE_ONLY,
            status=ArtifactClassificationStatus.RESOLVED,
            reason="explicit source-only evidence is present",
            evidence=("classification.private_source_only",),
        )
    return ArtifactClassification(
        artifact_id=artifact.artifact_id,
        status=ArtifactClassificationStatus.UNRESOLVED,
        reason="no explicit public, shared, or source-only class evidence is present",
    )
