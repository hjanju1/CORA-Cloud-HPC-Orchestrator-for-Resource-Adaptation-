"""Typed worker-event contract shared by producers and collectors.

Kubernetes Job UID is control-plane provenance.  Worker wrappers do not
necessarily have an authoritative value for it, so it is optional here and is
never synthesized from a pod UID or Job name.
"""

from __future__ import annotations

from typing import Any, Mapping

from pydantic import BaseModel, ConfigDict, Field


class WorkerEventMetadata(BaseModel):
    """Metadata emitted by a worker lifecycle event.

    The fields required for shard collection are explicit.  ``job_uid`` is an
    optional provenance field and is only retained when an authoritative
    producer supplies it.
    """

    model_config = ConfigDict(extra="allow")

    partition_id: int
    shard_id: str = Field(min_length=1)
    job_name: str = Field(min_length=1)
    pod_name: str = Field(min_length=1)
    pod_uid: str = Field(min_length=1)
    worker: str = Field(min_length=1)
    exit_code: int
    result_path: str = Field(min_length=1)
    job_uid: str | None = Field(default=None, min_length=1, description="Optional authoritative Kubernetes Job UID")
    worker_index: int | None = None
    node: str | None = None


class WorkerExecutionEvent(BaseModel):
    """The canonical envelope consumed by the fixed-result collector."""

    model_config = ConfigDict(extra="allow")

    event_type: str
    timestamp_utc: str
    execution_id: str
    workload_contract_hash: str
    metadata: WorkerEventMetadata


def parse_worker_event(event: Mapping[str, Any]) -> WorkerExecutionEvent:
    """Validate a producer event without requiring collector-only metadata."""

    return WorkerExecutionEvent.model_validate(event)


def build_execution_record(
    event: Mapping[str, Any],
    *,
    lifecycle: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a collector record from one worker event.

    Optional provenance is included only when present in the validated event.
    In particular, this function never fabricates ``job_uid``.
    """

    parsed = parse_worker_event(event)
    metadata = parsed.metadata
    lifecycle_values = dict(lifecycle or {})
    submit_time = lifecycle_values.get("submit_time")
    if submit_time == "UNKNOWN":
        submit_time = None
    record: dict[str, Any] = {
        "shard_id": metadata.shard_id,
        "job_name": metadata.job_name,
        "pod_name": metadata.pod_name,
        "pod_uid": metadata.pod_uid,
        "worker": metadata.worker,
        "partition_id": metadata.partition_id,
        "execution_id": parsed.execution_id,
        "workload_contract_hash": parsed.workload_contract_hash,
        "submit_time": submit_time,
        "schedule_time": lifecycle_values.get("schedule_time"),
        "start_time": lifecycle_values.get("start_time", parsed.timestamp_utc),
        "finish_time": lifecycle_values.get("finish_time"),
        "exit_code": metadata.exit_code,
        "result_path": metadata.result_path,
    }
    if metadata.job_uid is not None:
        record["job_uid"] = metadata.job_uid
    return record
