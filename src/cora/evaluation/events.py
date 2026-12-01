"""Normalized cross-platform benchmark event records and timestamp validation."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Mapping, Sequence


class EventType(str, Enum):
    SUBMITTED = "SUBMITTED"
    SCHEDULED = "SCHEDULED"
    CONTAINER_STARTED = "CONTAINER_STARTED"
    APPLICATION_STARTED = "APPLICATION_STARTED"
    APPLICATION_ENDED = "APPLICATION_ENDED"
    RESULTS_READY = "RESULTS_READY"
    ITEM_STARTED = "ITEM_STARTED"
    ITEM_ENDED = "ITEM_ENDED"
    STEP_STARTED = "STEP_STARTED"
    STEP_ENDED = "STEP_ENDED"
    RENDEZVOUS_COMPLETE = "RENDEZVOUS_COMPLETE"
    WORKER_SUMMARY = "WORKER_SUMMARY"
    RANK_SUMMARY = "RANK_SUMMARY"


@dataclass(frozen=True)
class BenchmarkEvent:
    campaign_id: str
    track: str
    semantic_class: str
    configuration_id: str
    platform: str
    repetition: int
    event_type: str
    timestamp_utc: str
    monotonic_ns: int | None
    source: str
    workload_contract_hash: str
    execution_id: str
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not all(isinstance(value, str) and value for value in (
            self.campaign_id, self.track, self.semantic_class, self.configuration_id,
            self.platform, self.event_type, self.timestamp_utc, self.source,
            self.workload_contract_hash, self.execution_id,
        )):
            raise ValueError("benchmark event identity fields must be non-empty strings")
        if type(self.repetition) is not int or self.repetition <= 0:
            raise ValueError("repetition must be positive")
        if self.monotonic_ns is not None and (type(self.monotonic_ns) is not int or self.monotonic_ns < 0):
            raise ValueError("monotonic_ns must be non-negative when present")
        _parse_timestamp(self.timestamp_utc)

    @classmethod
    def create(cls, **values: Any) -> "BenchmarkEvent":
        values.setdefault("timestamp_utc", utc_timestamp())
        values.setdefault("monotonic_ns", monotonic_timestamp_ns())
        return cls(**values)

    def to_mapping(self) -> dict[str, Any]:
        return {
            "campaign_id": self.campaign_id,
            "track": self.track,
            "semantic_class": self.semantic_class,
            "configuration_id": self.configuration_id,
            "platform": self.platform,
            "repetition": self.repetition,
            "event_type": self.event_type,
            "timestamp_utc": self.timestamp_utc,
            "monotonic_ns": self.monotonic_ns,
            "source": self.source,
            "workload_contract_hash": self.workload_contract_hash,
            "execution_id": self.execution_id,
            "metadata": dict(self.metadata),
        }


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def monotonic_timestamp_ns() -> int:
    import time
    return time.monotonic_ns()


def _parse_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError) as exc:
        raise ValueError("timestamp_utc must be RFC3339") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp_utc must include a timezone")
    return parsed.astimezone(timezone.utc)


def validate_event_sequence(events: Sequence[BenchmarkEvent]) -> None:
    """Validate the common lifecycle; duration clocks are never mixed."""

    if not events:
        raise ValueError("event sequence is empty")
    first = events[0]
    for event in events:
        if (event.execution_id, event.repetition) != (first.execution_id, first.repetition):
            raise ValueError("event sequence mixes execution identities or repetitions")
    required = [
        EventType.SUBMITTED.value, EventType.SCHEDULED.value,
        EventType.CONTAINER_STARTED.value, EventType.APPLICATION_STARTED.value,
        EventType.APPLICATION_ENDED.value, EventType.RESULTS_READY.value,
    ]
    by_type: dict[str, list[BenchmarkEvent]] = {}
    for event in events:
        by_type.setdefault(event.event_type, []).append(event)
    if any(len(by_type.get(event_type, [])) != 1 for event_type in required):
        raise ValueError("required lifecycle events must occur exactly once")
    positions = {event_type: next(i for i, event in enumerate(events) if event.event_type == event_type)
                 for event_type in required}
    if any(positions[left] >= positions[right] for left, right in zip(required, required[1:])):
        raise ValueError("lifecycle event ordering is invalid")
    parsed = [_parse_timestamp(event.timestamp_utc) for event in events]
    if any(left > right for left, right in zip(parsed, parsed[1:])):
        raise ValueError("UTC event timestamps are not monotonic")


def event_map(events: Sequence[BenchmarkEvent]) -> dict[str, BenchmarkEvent]:
    validate_event_sequence(events)
    return {event.event_type: event for event in events}
