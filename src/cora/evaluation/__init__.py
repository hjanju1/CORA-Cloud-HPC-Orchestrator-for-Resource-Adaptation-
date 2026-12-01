"""Portable, read-only benchmark evaluation contracts."""

from .assignment import AssignmentMetadata, assign_items, build_assignment_metadata
from .adapters import adapt_kubernetes_event, adapt_slurm_event
from .events import BenchmarkEvent, EventType, validate_event_sequence
from .execution_records import (
    EXECUTION_RECORD_SCHEMA,
    ExecutionRecordError,
    ShardExecutionRecord,
    execution_records_bytes,
    load_execution_records,
    validate_execution_records,
)
from .metrics import TimingMetrics, derive_timing_metrics
from .union import UnionVerification, verify_union
from .worker_events import (
    WorkerEventMetadata,
    WorkerExecutionEvent,
    build_execution_record,
    parse_worker_event,
)

__all__ = [
    "AssignmentMetadata",
    "BenchmarkEvent",
    "EventType",
    "EXECUTION_RECORD_SCHEMA",
    "ExecutionRecordError",
    "ShardExecutionRecord",
    "TimingMetrics",
    "UnionVerification",
    "WorkerEventMetadata",
    "WorkerExecutionEvent",
    "assign_items",
    "adapt_kubernetes_event",
    "adapt_slurm_event",
    "build_assignment_metadata",
    "build_execution_record",
    "derive_timing_metrics",
    "execution_records_bytes",
    "load_execution_records",
    "validate_event_sequence",
    "validate_execution_records",
    "verify_union",
    "parse_worker_event",
]
