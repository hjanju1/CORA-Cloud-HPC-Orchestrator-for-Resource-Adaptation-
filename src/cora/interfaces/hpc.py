"""HPC provider protocol; no scheduler or infrastructure behavior."""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

from cora.core.models import (
    ExecutionBlueprint,
    ExecutionRecord,
    TargetCapabilityPassport,
)


@runtime_checkable
class HPCProvider(Protocol):
    def capabilities(self) -> TargetCapabilityPassport:
        ...

    def validate_plan(self, blueprint: ExecutionBlueprint) -> Any:
        ...

    def prepare(self, blueprint: ExecutionBlueprint) -> Any:
        ...

    def render(self, blueprint: ExecutionBlueprint) -> Any:
        ...

    def submit(self, blueprint: ExecutionBlueprint) -> ExecutionRecord:
        ...

    def status(self, execution_id: str) -> ExecutionRecord:
        ...

    def logs(self, execution_id: str) -> Any:
        ...

    def cancel(self, execution_id: str) -> Any:
        ...

    def collect_results(self, execution_id: str) -> Any:
        ...

    def collect_metrics(self, execution_id: str) -> Any:
        ...
