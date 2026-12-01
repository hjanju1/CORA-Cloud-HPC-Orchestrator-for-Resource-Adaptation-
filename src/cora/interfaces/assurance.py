"""Monitoring, verification, and provenance protocols."""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

from cora.core.models import (
    ExecutionRecord,
    ProvenanceRecord,
    VerificationReport,
)


@runtime_checkable
class ExecutionMonitor(Protocol):
    def status(self, execution: ExecutionRecord) -> ExecutionRecord:
        ...

    def logs(self, execution: ExecutionRecord) -> Any:
        ...

    def metrics(self, execution: ExecutionRecord) -> Any:
        ...


@runtime_checkable
class ResultVerifier(Protocol):
    def verify(self, execution: ExecutionRecord) -> VerificationReport:
        ...


@runtime_checkable
class ProvenanceRecorder(Protocol):
    def record(self, event: ProvenanceRecord) -> ProvenanceRecord:
        ...
