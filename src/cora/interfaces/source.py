"""Source observation interface; no platform implementation belongs here."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from cora.core.models import CloudWorkloadSnapshot, SourceCapabilityPassport


@runtime_checkable
class SourceAdapter(Protocol):
    def discover(self, scope: str | None = None) -> CloudWorkloadSnapshot:
        """Return a platform-neutral snapshot for a source scope."""

    def capabilities(self) -> SourceCapabilityPassport:
        """Return source capability metadata."""
