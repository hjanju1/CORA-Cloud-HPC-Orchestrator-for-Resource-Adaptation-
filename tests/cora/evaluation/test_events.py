from __future__ import annotations

import json

import pytest

from cora.evaluation.events import BenchmarkEvent, EventType, validate_event_sequence
from cora.evaluation.adapters import adapt_kubernetes_event, adapt_slurm_event
from cora.evaluation.instrumentation import BenchmarkEventRecorder
from cora.evaluation.metrics import derive_timing_metrics


def _event(event_type: str, second: int) -> BenchmarkEvent:
    return BenchmarkEvent(
        campaign_id="campaign", track="A", semantic_class="DYNAMIC_INDEPENDENT",
        configuration_id="config", platform="synthetic", repetition=1,
        event_type=event_type, timestamp_utc=f"2026-10-29T00:00:0{second}Z",
        monotonic_ns=second * 1_000_000, source="synthetic",
        workload_contract_hash="c" * 64, execution_id="execution-1", metadata={},
    )


def test_timing_derivation_uses_normalized_utc_events() -> None:
    events = [_event(event_type, second) for event_type, second in (
        ("SUBMITTED", 0), ("SCHEDULED", 1), ("CONTAINER_STARTED", 2),
        ("APPLICATION_STARTED", 3), ("APPLICATION_ENDED", 7), ("RESULTS_READY", 8),
    )]
    assert derive_timing_metrics(events).to_mapping() == {
        "T_queue": 1.0, "T_startup": 2.0, "T_execution": 4.0, "T_E2E": 8.0,
    }


def test_event_sequence_fails_closed_for_missing_or_reordered_events() -> None:
    events = [_event(event_type, second) for event_type, second in (
        ("SUBMITTED", 0), ("SCHEDULED", 1), ("CONTAINER_STARTED", 2),
        ("APPLICATION_STARTED", 3), ("RESULTS_READY", 4),
    )]
    with pytest.raises(ValueError):
        validate_event_sequence(events)
    reordered = events + [_event("APPLICATION_ENDED", 5)]
    with pytest.raises(ValueError):
        validate_event_sequence(reordered)


def test_recorder_writes_machine_readable_jsonl_without_workload_execution(tmp_path) -> None:
    path = tmp_path / "events.jsonl"
    context = dict(
        campaign_id="campaign", track="A", semantic_class="FIXED_INDEPENDENT",
        configuration_id="config", platform="synthetic", repetition=1,
        workload_contract_hash="d" * 64, execution_id="execution-2",
    )
    with BenchmarkEventRecorder(path, **context) as recorder:
        recorder.application_started(source="wrapper", metadata={"partition_id": "000"})
    record = json.loads(path.read_text(encoding="utf-8"))
    assert record["event_type"] == EventType.APPLICATION_STARTED.value
    assert record["metadata"]["partition_id"] == "000"


def test_platform_adapters_normalize_native_scheduler_events_without_equating_sources() -> None:
    context = dict(
        campaign_id="campaign", track="A", semantic_class="FIXED_INDEPENDENT",
        configuration_id="config", platform="synthetic", repetition=1,
        workload_contract_hash="e" * 64, execution_id="execution-3",
    )
    k8s = adapt_kubernetes_event("PodScheduled", context=context, timestamp_utc="2026-10-29T00:00:01Z")
    slurm = adapt_slurm_event("Start", context=context, timestamp_utc="2026-10-29T00:00:01Z")
    assert k8s.event_type == EventType.SCHEDULED.value
    assert slurm.event_type == EventType.SCHEDULED.value
    assert k8s.source != slurm.source
