"""Normalized resource KPI records with explicit unavailable states."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal


MetricStatus = Literal["MEASURED", "NOT_AVAILABLE", "NOT_COMPARABLE"]


@dataclass(frozen=True)
class ResourceMetrics:
    requested_cpu: float | None
    requested_memory: float | None
    cpu_time: float | None
    peak_rss: float | None
    reserved_memory: float | None
    elapsed_time: float | None
    cpu_hours: float | None
    memory_hours: float | None
    statuses: dict[str, MetricStatus]

    def to_mapping(self) -> dict[str, Any]:
        return {
            "requested_cpu": self.requested_cpu,
            "requested_memory": self.requested_memory,
            "cpu_time": self.cpu_time,
            "peak_rss": self.peak_rss,
            "reserved_memory": self.reserved_memory,
            "elapsed_time": self.elapsed_time,
            "cpu_hours": self.cpu_hours,
            "memory_hours": self.memory_hours,
            "statuses": dict(self.statuses),
        }


def derive_cpu_hours(cpu_time_seconds: float | None) -> float | None:
    if cpu_time_seconds is None:
        return None
    if cpu_time_seconds < 0:
        raise ValueError("cpu time cannot be negative")
    return cpu_time_seconds / 3600.0


def derive_memory_hours(reserved_memory_bytes: float | None, elapsed_seconds: float | None) -> float | None:
    if reserved_memory_bytes is None or elapsed_seconds is None:
        return None
    if reserved_memory_bytes < 0 or elapsed_seconds < 0:
        raise ValueError("memory and elapsed time cannot be negative")
    return reserved_memory_bytes * elapsed_seconds / 3600.0
