"""Cross-platform shard execution records with optional K8s provenance.

``job_uid`` identifies a Kubernetes control-plane object.  It is not a
scientific identity and is therefore optional in the cross-platform record
contract.  The serializer omits absent optional provenance instead of
inventing a value.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from cora.core.canonical import canonical_json_bytes


EXECUTION_RECORD_SCHEMA = "cloud-hpc-kubernetes-shard-execution-records-v1"
EXECUTION_RECORD_SCHEMA_VERSION = 1
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class ExecutionRecordError(ValueError):
    """Raised when a normalized execution-record contract is invalid."""


def _rfc3339(value: str) -> bool:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None


def _optional_timestamp(value: Any) -> str | None:
    if value is None or value == "" or value == "UNKNOWN":
        return None
    if not isinstance(value, str) or not _rfc3339(value):
        raise ExecutionRecordError("optional execution timestamp must be RFC3339 when present")
    return value


@dataclass(frozen=True)
class ShardExecutionRecord:
    """A platform-neutral record for one completed scientific shard."""

    shard_id: str
    job_name: str
    pod_name: str | None
    pod_uid: str | None
    worker: str
    start_time: str
    finish_time: str
    exit_code: int
    result_path: str
    result_hashes: Mapping[str, str]
    verification_status: str
    retry_status: str
    job_uid: str | None = None
    submit_time: str | None = None
    schedule_time: str | None = None
    partition_id: int | None = None

    def __post_init__(self) -> None:
        required_strings = (
            self.shard_id, self.job_name,
            self.worker, self.start_time, self.finish_time, self.result_path,
            self.verification_status, self.retry_status,
        )
        if any(not isinstance(value, str) or not value for value in required_strings):
            raise ExecutionRecordError("required execution-record fields must be non-empty strings")
        for field_name, value in (("pod_name", self.pod_name), ("pod_uid", self.pod_uid)):
            if value is not None and (not isinstance(value, str) or not value):
                raise ExecutionRecordError(f"{field_name} must be absent or a non-empty string")
        if self.job_uid is not None and (not isinstance(self.job_uid, str) or not self.job_uid):
            raise ExecutionRecordError("job_uid must be absent or a non-empty authoritative string")
        if not _rfc3339(self.start_time) or not _rfc3339(self.finish_time):
            raise ExecutionRecordError("start_time and finish_time must be RFC3339")
        if self.submit_time is not None and not _rfc3339(self.submit_time):
            raise ExecutionRecordError("submit_time must be RFC3339 when present")
        if self.schedule_time is not None and not _rfc3339(self.schedule_time):
            raise ExecutionRecordError("schedule_time must be RFC3339 when present")
        if type(self.exit_code) is not int or self.exit_code < 0:
            raise ExecutionRecordError("exit_code must be a non-negative integer")
        if self.partition_id is not None and (type(self.partition_id) is not int or self.partition_id < 0):
            raise ExecutionRecordError("partition_id must be a non-negative integer when present")
        if set(self.result_hashes) != {"manifest_sha256", "matrix_sha256", "pid_map_sha256"}:
            raise ExecutionRecordError("result_hashes has an invalid key set")
        if not all(isinstance(value, str) and _SHA256.fullmatch(value) for value in self.result_hashes.values()):
            raise ExecutionRecordError("result_hashes values must be lowercase SHA-256 strings")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "ShardExecutionRecord":
        """Load a record without making optional ``job_uid`` a lookup gate."""

        if not isinstance(value, Mapping):
            raise ExecutionRecordError("execution record must be an object")
        required = (
            "shard_id", "job_name", "worker", "start_time",
            "finish_time", "exit_code", "result_path", "result_hashes",
            "verification_status", "retry_status",
        )
        missing = [key for key in required if key not in value]
        if missing:
            raise ExecutionRecordError(f"missing required execution-record fields: {','.join(missing)}")
        return cls(
            shard_id=value["shard_id"],
            job_name=value["job_name"],
            pod_name=value.get("pod_name"),
            pod_uid=value.get("pod_uid"),
            worker=value["worker"],
            start_time=value["start_time"],
            finish_time=value["finish_time"],
            exit_code=value["exit_code"],
            result_path=value["result_path"],
            result_hashes=value["result_hashes"],
            verification_status=value["verification_status"],
            retry_status=value["retry_status"],
            job_uid=value.get("job_uid"),
            submit_time=_optional_timestamp(value.get("submit_time")),
            schedule_time=_optional_timestamp(value.get("schedule_time")),
            partition_id=value.get("partition_id"),
        )

    def to_mapping(self) -> dict[str, Any]:
        value: dict[str, Any] = {
            "shard_id": self.shard_id,
            "job_name": self.job_name,
            "worker": self.worker,
            "start_time": self.start_time,
            "finish_time": self.finish_time,
            "exit_code": self.exit_code,
            "result_path": self.result_path,
            "result_hashes": dict(self.result_hashes),
            "verification_status": self.verification_status,
            "retry_status": self.retry_status,
        }
        for key, optional in (("pod_name", self.pod_name), ("pod_uid", self.pod_uid)):
            if optional is not None:
                value[key] = optional
        for key, optional in (
            ("job_uid", self.job_uid),
            ("submit_time", self.submit_time),
            ("schedule_time", self.schedule_time),
        ):
            if optional is not None:
                value[key] = optional
        if self.partition_id is not None:
            value["partition_id"] = self.partition_id
        return value


def validate_execution_records(
    records: Sequence[ShardExecutionRecord],
    *,
    shard_count: int = 32,
    require_two_workers: bool = False,
) -> Mapping[str, Any]:
    """Validate completeness without requiring Kubernetes-only provenance."""

    if len(records) != shard_count:
        raise ExecutionRecordError("distributed execution record count mismatch")
    ids = [item.shard_id for item in records]
    if ids != [f"{index:03d}" for index in range(shard_count)]:
        raise ExecutionRecordError("distributed execution record order mismatch")
    if any(item.exit_code != 0 or item.verification_status != "PASS"
           or item.retry_status not in {"NOT_REQUIRED", "SUCCEEDED_AFTER_RETRY"}
           for item in records):
        raise ExecutionRecordError("invalid distributed execution record status")
    workers = sorted({item.worker for item in records})
    if require_two_workers and len(workers) < 2:
        raise ExecutionRecordError("two-worker execution evidence required")
    return {"shards_expected": shard_count, "shards_complete": len(records), "workers": workers}


def execution_records_bytes(records: Sequence[ShardExecutionRecord]) -> bytes:
    validate_execution_records(records, shard_count=len(records))
    return canonical_json_bytes({
        "schema": EXECUTION_RECORD_SCHEMA,
        "schema_version": EXECUTION_RECORD_SCHEMA_VERSION,
        "shard_count": len(records),
        "records": [item.to_mapping() for item in records],
        "status": "PASS",
    })


def load_execution_records(path: Path | str) -> tuple[ShardExecutionRecord, ...]:
    """Deserialize the runtime record file with absent job_uid accepted."""

    try:
        raw = Path(path).read_bytes()
        value = json.loads(raw.decode("utf-8"))
        if (value.get("schema") != EXECUTION_RECORD_SCHEMA
                or value.get("schema_version") != EXECUTION_RECORD_SCHEMA_VERSION
                or value.get("status") != "PASS"):
            raise ExecutionRecordError("execution-record schema envelope mismatch")
        records = tuple(ShardExecutionRecord.from_mapping(item) for item in value["records"])
    except (OSError, UnicodeError, json.JSONDecodeError, KeyError, TypeError) as exc:
        raise ExecutionRecordError("invalid distributed execution records") from exc
    if value.get("shard_count") != len(records):
        raise ExecutionRecordError("execution-record shard count mismatch")
    normalized = {
        "schema": EXECUTION_RECORD_SCHEMA,
        "schema_version": EXECUTION_RECORD_SCHEMA_VERSION,
        "shard_count": len(records),
        "records": [item.to_mapping() for item in records],
        "status": "PASS",
    }
    legacy_normalized = dict(value)
    legacy_normalized["records"] = [
        {key: field for key, field in item.items() if not (key == "submit_time" and field == "UNKNOWN")}
        for item in value["records"]
    ]
    if canonical_json_bytes(legacy_normalized) != canonical_json_bytes(normalized):
        raise ExecutionRecordError("execution-record canonical serialization mismatch")
    validate_execution_records(records, shard_count=value["shard_count"])
    return records
