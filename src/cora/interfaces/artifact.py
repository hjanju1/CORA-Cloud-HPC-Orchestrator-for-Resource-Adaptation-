"""Artifact staging protocol without transfer implementation."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from cora.core.models import ArtifactManifest, StagingManifest


@runtime_checkable
class ArtifactStager(Protocol):
    def plan(self, manifest: ArtifactManifest) -> StagingManifest:
        ...

    def stage(self, manifest: StagingManifest) -> StagingManifest:
        ...

    def verify(self, manifest: StagingManifest) -> bool:
        ...
