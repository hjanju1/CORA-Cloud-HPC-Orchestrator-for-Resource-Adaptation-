"""Pure timing derivations from normalized event records."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping, Sequence

from .events import BenchmarkEvent, event_map


@dataclass(frozen=True)
class TimingMetrics:
    queue_seconds: float
    startup_seconds: float
    execution_seconds: float
    e2e_seconds: float

    def to_mapping(self) -> dict[str, float]:
        return {
            "T_queue": self.queue_seconds,
            "T_startup": self.startup_seconds,
            "T_execution": self.execution_seconds,
            "T_E2E": self.e2e_seconds,
        }


def _seconds(left: BenchmarkEvent, right: BenchmarkEvent) -> float:
    start = datetime.fromisoformat(left.timestamp_utc.replace("Z", "+00:00"))
    end = datetime.fromisoformat(right.timestamp_utc.replace("Z", "+00:00"))
    value = (end - start).total_seconds()
    if value < 0:
        raise ValueError("negative event interval")
    return value


def derive_timing_metrics(events: Sequence[BenchmarkEvent]) -> TimingMetrics:
    mapped = event_map(events)
    metrics = TimingMetrics(
        queue_seconds=_seconds(mapped["SUBMITTED"], mapped["SCHEDULED"]),
        startup_seconds=_seconds(mapped["SCHEDULED"], mapped["APPLICATION_STARTED"]),
        execution_seconds=_seconds(mapped["APPLICATION_STARTED"], mapped["APPLICATION_ENDED"]),
        e2e_seconds=_seconds(mapped["SUBMITTED"], mapped["RESULTS_READY"]),
    )
    if any(value < 0 for value in metrics.to_mapping().values()):
        raise ValueError("negative timing metric")
    return metrics


def timing_metrics_from_mappings(events: Sequence[Mapping[str, Any]]) -> TimingMetrics:
    return derive_timing_metrics([BenchmarkEvent(**dict(event)) for event in events])
