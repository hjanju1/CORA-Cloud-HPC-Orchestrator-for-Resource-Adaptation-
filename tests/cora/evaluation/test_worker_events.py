from __future__ import annotations

import json
from pathlib import Path

import pytest
from pydantic import ValidationError
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from cora.evaluation.worker_events import build_execution_record, parse_worker_event


def _event(*, job_uid: str | None = None) -> dict:
    metadata = {
        "partition_id": 0,
        "shard_id": "000",
        "job_name": "cora-worker",
        "pod_name": "cora-worker-abc",
        "pod_uid": "pod-uid-000",
        "worker": "k8s-worker1",
        "exit_code": 0,
        "result_path": "/output/fixed/partitions/shard-000/shard-result.json",
    }
    if job_uid is not None:
        metadata["job_uid"] = job_uid
    return {
        "event_type": "APPLICATION_STARTED",
        "timestamp_utc": "2026-10-30T10:30:00Z",
        "execution_id": "execution:test",
        "workload_contract_hash": "a" * 64,
        "metadata": metadata,
    }


def test_attempt1_shape_without_job_uid_is_canonical_and_collectable() -> None:
    event = parse_worker_event(_event())
    record = build_execution_record(event.model_dump())
    assert event.metadata.job_uid is None
    assert "job_uid" not in record
    assert record["pod_uid"] == "pod-uid-000"


def test_authoritative_job_uid_is_preserved_without_being_derived() -> None:
    record = build_execution_record(_event(job_uid="job-uid-000"))
    assert record["job_uid"] == "job-uid-000"


def test_missing_required_worker_field_fails_explicitly_not_as_job_uid_keyerror() -> None:
    event = _event()
    del event["metadata"]["job_name"]
    with pytest.raises(ValidationError):
        parse_worker_event(event)


def test_job_uid_is_never_fabricated_from_pod_or_job_name() -> None:
    record = build_execution_record(_event())
    assert record.get("job_uid") is None
    assert "pod-uid-000" not in record.get("job_uid", "")
    assert "cora-worker" not in record.get("job_uid", "")


def test_empty_job_uid_is_not_accepted_as_authoritative_provenance() -> None:
    with pytest.raises(ValidationError):
        parse_worker_event(_event(job_uid=""))


def test_json_schema_marks_job_uid_optional_and_validates_attempt1_shape() -> None:
    schema_path = Path(__file__).parents[3] / "evaluation/schemas/worker_execution_event.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    assert validator.is_valid(_event())
    assert validator.is_valid(_event(job_uid="authoritative-job-uid"))
    assert "job_uid" not in schema["properties"]["metadata"]["required"]
