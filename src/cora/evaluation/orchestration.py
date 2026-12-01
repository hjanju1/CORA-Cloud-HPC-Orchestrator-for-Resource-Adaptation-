"""Normalized orchestration KPI records."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class OrchestrationMetrics:
    orchestration_object_count: int
    worker_count: int
    scheduling_unit_count: int
    startup_failure_count: int
    retry_count: int
    failed_unit_count: int
    placement_failure_count: int
    translation_step_count: int
    native_objects: tuple[Mapping[str, Any], ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        values = (
            self.orchestration_object_count, self.worker_count, self.scheduling_unit_count,
            self.startup_failure_count, self.retry_count, self.failed_unit_count,
            self.placement_failure_count, self.translation_step_count,
        )
        if any(type(value) is not int or value < 0 for value in values):
            raise ValueError("orchestration counts must be non-negative integers")

    def to_mapping(self) -> dict[str, Any]:
        return {
            "orchestration_object_count": self.orchestration_object_count,
            "worker_count": self.worker_count,
            "scheduling_unit_count": self.scheduling_unit_count,
            "startup_failure_count": self.startup_failure_count,
            "retry_count": self.retry_count,
            "failed_unit_count": self.failed_unit_count,
            "placement_failure_count": self.placement_failure_count,
            "translation_step_count": self.translation_step_count,
            "native_objects": [dict(item) for item in self.native_objects],
        }
