"""Small source adapters for native Kubernetes and Slurm event evidence."""

from __future__ import annotations

from typing import Any, Mapping

from .events import BenchmarkEvent, EventType


_KUBERNETES_EVENTS = {
    "submission": EventType.SUBMITTED,
    "SUBMITTED": EventType.SUBMITTED,
    "PodScheduled": EventType.SCHEDULED,
    "container.startedAt": EventType.CONTAINER_STARTED,
    "wrapper.APPLICATION_STARTED": EventType.APPLICATION_STARTED,
    "wrapper.APPLICATION_ENDED": EventType.APPLICATION_ENDED,
    "result.verifier": EventType.RESULTS_READY,
}

_SLURM_EVENTS = {
    "client_submit": EventType.SUBMITTED,
    "SUBMITTED": EventType.SUBMITTED,
    "Start": EventType.SCHEDULED,
    "launch-wrapper-enter": EventType.CONTAINER_STARTED,
    "wrapper.APPLICATION_STARTED": EventType.APPLICATION_STARTED,
    "wrapper.APPLICATION_ENDED": EventType.APPLICATION_ENDED,
    "result.verifier": EventType.RESULTS_READY,
}


def _adapt(
    native_event: str, mapping: Mapping[str, EventType], *, source_prefix: str,
    context: Mapping[str, Any], timestamp_utc: str, metadata: Mapping[str, Any] | None,
) -> BenchmarkEvent:
    try:
        event_type = mapping[native_event]
    except KeyError as exc:
        raise ValueError(f"unsupported {source_prefix} native event: {native_event}") from exc
    values = dict(context)
    values.update({"event_type": event_type.value, "timestamp_utc": timestamp_utc,
                   "monotonic_ns": None, "source": f"{source_prefix}:{native_event}",
                   "metadata": dict(metadata or {})})
    return BenchmarkEvent(**values)


def adapt_kubernetes_event(native_event: str, *, context: Mapping[str, Any], timestamp_utc: str,
                           metadata: Mapping[str, Any] | None = None) -> BenchmarkEvent:
    return _adapt(native_event, _KUBERNETES_EVENTS, source_prefix="kubernetes",
                  context=context, timestamp_utc=timestamp_utc, metadata=metadata)


def adapt_slurm_event(native_event: str, *, context: Mapping[str, Any], timestamp_utc: str,
                      metadata: Mapping[str, Any] | None = None) -> BenchmarkEvent:
    return _adapt(native_event, _SLURM_EVENTS, source_prefix="slurm",
                  context=context, timestamp_utc=timestamp_utc, metadata=metadata)
