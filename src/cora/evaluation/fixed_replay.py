"""Offline fixed-leg collector and verifier replay helpers.

The module supports both the historical metadata fixture and a real replay of
the preserved V3.2 shard payloads.  The real path validates the actual event,
result, embedding, and PID-map files before building normalized execution
records.
"""

from __future__ import annotations

import json
import csv
import hashlib
from pathlib import Path
from typing import Any

from .execution_records import (
    ShardExecutionRecord,
    execution_records_bytes,
    load_execution_records,
    validate_execution_records,
)
from .result_plane import (
    MetadataProvider,
    create_result_directory,
    verify_result_directory,
)
from .worker_events import build_execution_record


EXPECTED_SHARDS = 32
EXPECTED_PASSAGES_PER_SHARD = 3125
EXPECTED_TOTAL_PASSAGES = 100000
EMBEDDING_NAME = "embeddings.f32le"
PID_MAP_NAME = "embeddings.pids"
AGGREGATION_NAME = "aggregation.json"
PROVENANCE_NAME = "provenance.json"


def replay_fixed_collector(fixture_path: str | Path) -> dict[str, Any]:
    """Build schema-safe execution records from preserved attempt-1 summaries."""

    fixture = json.loads(Path(fixture_path).read_text(encoding="utf-8"))
    events = fixture["events"]
    summaries = fixture["summaries"]
    if len(events) != EXPECTED_SHARDS or len(summaries) != EXPECTED_SHARDS:
        raise ValueError("fixed replay requires exactly 32 preserved event/summary entries")

    by_partition = {event["metadata"]["partition_id"]: event for event in events}
    if set(by_partition) != set(range(EXPECTED_SHARDS)):
        raise ValueError("preserved worker events do not cover partitions 0..31")
    records: list[dict[str, Any]] = []
    for summary in summaries:
        index = summary["partition_id"]
        event = by_partition[index]
        record = build_execution_record(event)
        record.update(
            {
                "passages_processed": summary["passages_processed"],
                "elapsed_milliseconds": summary["elapsed_milliseconds"],
                "matrix_sha256": summary["matrix_sha256"],
                "pid_map_sha256": summary["pid_map_sha256"],
                "status": summary["status"],
            }
        )
        records.append(record)
    records.sort(key=lambda record: record["partition_id"])
    _validate_fixed_records(records)
    return {
        "schema": "cloud-hpc-fixed-execution-records-v2",
        "status": "PASS",
        "shard_count": len(records),
        "total_passages": sum(record["passages_processed"] for record in records),
        "scientific_payloads_replayed": bool(fixture.get("scientific_payloads_preserved")),
        "records": records,
    }


def verify_fixed_records(collector_output: dict[str, Any]) -> dict[str, Any]:
    """Run the fixed completeness verifier over corrected collector records."""

    records = collector_output.get("records", [])
    _validate_fixed_records(records)
    return {
        "status": "PASS",
        "shards": f"{len(records)}/{EXPECTED_SHARDS}",
        "passages_per_shard": EXPECTED_PASSAGES_PER_SHARD,
        "total_passages": sum(record["passages_processed"] for record in records),
        "scientific_payloads_replayed": collector_output.get("scientific_payloads_replayed", False),
        "verification_scope": collector_output.get(
            "verification_scope", "worker-summary/completeness-contract"
        ),
    }


def replay_fixed_postprocessing(
    extracted_root: str | Path,
    payload_manifest_path: str | Path,
    output_root: str | Path,
    *,
    metadata_provider: MetadataProvider | None = None,
) -> dict[str, Any]:
    """Replay the real collector/aggregator boundary against preserved shards.

    This is an offline implementation of the post-processing data path.  It
    consumes the actual V3.2 payload files, builds the same normalized
    execution-record input, merges the actual embedding/PID streams, and runs
    the Fixed completeness verifier.  ``metadata_provider`` is used only by
    the offline NFS model because a local filesystem cannot own numeric GID
    31415; live execution must use the default provider on the NFS mount.
    """

    collector_output = replay_fixed_payloads(
        extracted_root, payload_manifest_path
    )
    extracted = Path(extracted_root)
    execution_root = _find_execution_root(extracted)
    partitions = execution_root / "fixed" / "partitions"
    output_root = Path(output_root)
    fixed_root = output_root / "fixed"
    collector_root = fixed_root / "collector"
    aggregate_root = collector_root / "aggregate"
    for directory in (output_root, fixed_root, collector_root, aggregate_root):
        create_result_directory(directory, metadata_provider=metadata_provider)

    records = [
        ShardExecutionRecord.from_mapping(record)
        for record in collector_output["records"]
    ]
    execution_records_path = collector_root / "execution-records.json"
    execution_records_path.write_bytes(execution_records_bytes(records))
    loaded_records = load_execution_records(execution_records_path)
    if len(loaded_records) != EXPECTED_SHARDS:
        raise ValueError("post-processing execution-record load did not produce 32 records")

    references: list[tuple[int, Path, int, int]] = []
    row_bytes: int | None = None
    for index in range(EXPECTED_SHARDS):
        shard_id = f"{index:03d}"
        shard_dir = partitions / f"shard-{shard_id}"
        matrix_path = shard_dir / EMBEDDING_NAME
        pid_path = shard_dir / PID_MAP_NAME
        pids = [int(line) for line in pid_path.read_text(encoding="ascii").splitlines()]
        if len(pids) != EXPECTED_PASSAGES_PER_SHARD or len(set(pids)) != len(pids):
            raise ValueError(f"invalid PID coverage for shard {shard_id}")
        candidate_row_bytes, remainder = divmod(
            matrix_path.stat().st_size, EXPECTED_PASSAGES_PER_SHARD
        )
        if remainder or candidate_row_bytes <= 0:
            raise ValueError(f"invalid embedding matrix size for shard {shard_id}")
        if row_bytes is None:
            row_bytes = candidate_row_bytes
        elif row_bytes != candidate_row_bytes:
            raise ValueError("shard embedding row sizes are inconsistent")
        references.extend(
            (pid, matrix_path, offset, candidate_row_bytes)
            for offset, pid in enumerate(pids)
        )
    if len(references) != EXPECTED_TOTAL_PASSAGES:
        raise ValueError("real aggregate PID coverage is not 100000")
    references.sort(key=lambda item: item[0])
    if [item[0] for item in references] != sorted({item[0] for item in references}):
        raise ValueError("real aggregate PID coverage contains duplicates")

    attempt = aggregate_root / ".aggregate-real-replay"
    create_result_directory(attempt, metadata_provider=metadata_provider)
    matrix_output = attempt / EMBEDDING_NAME
    pid_output = attempt / PID_MAP_NAME
    with matrix_output.open("xb") as matrix_handle, pid_output.open("xb") as pid_handle:
        streams: dict[Path, Any] = {}
        try:
            for pid, matrix_path, offset, bytes_per_row in references:
                stream = streams.setdefault(matrix_path, matrix_path.open("rb"))
                stream.seek(offset * bytes_per_row)
                row = stream.read(bytes_per_row)
                if len(row) != bytes_per_row:
                    raise ValueError("real aggregate source matrix is truncated")
                pid_handle.write(f"{pid}\n".encode("ascii"))
                matrix_handle.write(row)
        finally:
            for stream in streams.values():
                stream.close()

    aggregate_manifest = {
        "schema": "cloud-hpc-fixed-aggregation-replay-v1",
        "status": "PASS",
        "shard_count": EXPECTED_SHARDS,
        "passage_count": EXPECTED_TOTAL_PASSAGES,
        "matrix_bytes": matrix_output.stat().st_size,
        "matrix_sha256": _sha256(matrix_output),
        "pid_map_sha256": _sha256(pid_output),
        "source": "REAL_V32_PRESERVED_PAYLOADS",
        "job_uid": "OPTIONAL_AUTHORITATIVE_PROVENANCE_ABSENT",
    }
    (attempt / AGGREGATION_NAME).write_text(
        json.dumps(aggregate_manifest, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    (attempt / PROVENANCE_NAME).write_text(
        json.dumps(
            {
                "schema": "cloud-hpc-fixed-postprocess-provenance-v1",
                "status": "PASS",
                "records": [record.to_mapping() for record in loaded_records],
            },
            sort_keys=True,
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    for name in (EMBEDDING_NAME, PID_MAP_NAME, AGGREGATION_NAME, PROVENANCE_NAME):
        (attempt / name).replace(aggregate_root / name)
    attempt.rmdir()
    verify_result_directory(aggregate_root, metadata_provider=metadata_provider)
    verification = verify_fixed_postprocessing(output_root)
    return {
        "collector": collector_output,
        "aggregation": aggregate_manifest,
        "verification": verification,
        "execution_records_path": str(execution_records_path),
        "aggregate_path": str(aggregate_root),
        "result_directory_policy": {
            "aggregate": verify_result_directory(
                aggregate_root, metadata_provider=metadata_provider
            ),
            "attempt": "CREATE_VERIFY_CONTINUE",
        },
    }


def verify_fixed_postprocessing(output_root: str | Path) -> dict[str, Any]:
    """Verify the real post-processing output and completeness contract."""

    output_root = Path(output_root)
    aggregate_root = output_root / "fixed" / "collector" / "aggregate"
    records = load_execution_records(
        output_root / "fixed" / "collector" / "execution-records.json"
    )
    validate_execution_records(records, shard_count=EXPECTED_SHARDS, require_two_workers=True)
    pid_values = [
        int(line)
        for line in (aggregate_root / PID_MAP_NAME).read_text(encoding="ascii").splitlines()
    ]
    if len(pid_values) != EXPECTED_TOTAL_PASSAGES or pid_values != sorted(set(pid_values)):
        raise ValueError("aggregate PID map completeness/order verification failed")
    matrix_size = (aggregate_root / EMBEDDING_NAME).stat().st_size
    if matrix_size <= 0 or matrix_size % EXPECTED_TOTAL_PASSAGES:
        raise ValueError("aggregate embedding matrix size verification failed")
    manifest = json.loads((aggregate_root / AGGREGATION_NAME).read_text(encoding="utf-8"))
    if manifest.get("status") != "PASS" or manifest.get("passage_count") != EXPECTED_TOTAL_PASSAGES:
        raise ValueError("aggregate manifest verification failed")
    return {
        "status": "PASS",
        "shards": f"{len(records)}/{EXPECTED_SHARDS}",
        "total_passages": len(pid_values),
        "matrix_bytes": matrix_size,
        "verification_scope": "REAL_V32_PAYLOAD_POSTPROCESSING",
    }


def replay_fixed_payloads(
    extracted_root: str | Path,
    payload_manifest_path: str | Path,
    *,
    output_path: str | Path | None = None,
) -> dict[str, Any]:
    """Replay the corrected collector against the real preserved V3.2 files."""

    extracted = Path(extracted_root)
    payload_manifest = Path(payload_manifest_path)
    execution_root = _find_execution_root(extracted)
    partitions = execution_root / "fixed" / "partitions"
    rows = list(csv.DictReader(payload_manifest.read_text(encoding="utf-8").splitlines()))
    required_rows = [row for row in rows if row.get("status") == "REQUIRED"]
    if len(required_rows) != 128:
        raise ValueError("real payload manifest does not contain 128 required files")

    archive_root = extracted / execution_root.name
    for row in required_rows:
        path = archive_root.parent / row["path"]
        if not path.is_file():
            raise ValueError(f"missing preserved payload file: {row['path']}")
        if path.stat().st_size != int(row["size_bytes"]):
            raise ValueError(f"payload size mismatch: {row['path']}")
        if _sha256(path) != row["sha256"]:
            raise ValueError(f"payload hash mismatch: {row['path']}")

    records: list[dict[str, Any]] = []
    payload_rows: list[dict[str, Any]] = []
    for index in range(EXPECTED_SHARDS):
        shard_id = f"{index:03d}"
        shard_dir = partitions / f"shard-{shard_id}"
        result_path = shard_dir / "shard-result.json"
        matrix_path = shard_dir / "embeddings.f32le"
        pid_map_path = shard_dir / "embeddings.pids"
        event_path = partitions / f"events-{shard_id}.jsonl"
        result = json.loads(result_path.read_text(encoding="ascii"))
        if (result.get("status") != "PASS"
                or result.get("shard", {}).get("index") != index
                or result.get("shard", {}).get("id") != shard_id
                or result.get("shard", {}).get("passage_count") != EXPECTED_PASSAGES_PER_SHARD
                or result.get("execution_id") != _expected_execution_id(execution_root)):
            raise ValueError(f"scientific result identity mismatch for shard {shard_id}")
        if result.get("matrix", {}).get("sha256") != _sha256(matrix_path):
            raise ValueError(f"matrix hash mismatch for shard {shard_id}")
        if result.get("pid_map", {}).get("sha256") != _sha256(pid_map_path):
            raise ValueError(f"PID-map hash mismatch for shard {shard_id}")

        events = [json.loads(line) for line in event_path.read_text(encoding="utf-8").splitlines() if line]
        by_type = {event.get("event_type"): event for event in events}
        if not {"CONTAINER_STARTED", "APPLICATION_STARTED", "APPLICATION_ENDED"}.issubset(by_type):
            raise ValueError(f"incomplete event lifecycle for shard {shard_id}")
        if any(event.get("execution_id") != _expected_execution_id(execution_root)
               or event.get("workload_contract_hash") != _expected_contract_hash()
               for event in events):
            raise ValueError(f"event identity mismatch for shard {shard_id}")
        event = by_type["APPLICATION_STARTED"]
        record = build_execution_record(
            event,
            lifecycle={
                "submit_time": None,
                "schedule_time": by_type["CONTAINER_STARTED"]["timestamp_utc"],
                "start_time": event["timestamp_utc"],
                "finish_time": by_type["APPLICATION_ENDED"]["timestamp_utc"],
            },
        )
        record.update({
            "result_hashes": {
                "manifest_sha256": _sha256(result_path),
                "matrix_sha256": _sha256(matrix_path),
                "pid_map_sha256": _sha256(pid_map_path),
            },
            "verification_status": "PASS",
            "retry_status": "NOT_REQUIRED",
            "passages_processed": result["shard"]["passage_count"],
            "scientific_payload": {
                "result_sha256": _sha256(result_path),
                "matrix_sha256": _sha256(matrix_path),
                "pid_map_sha256": _sha256(pid_map_path),
            },
        })
        normalized = ShardExecutionRecord.from_mapping(record)
        records.append(normalized.to_mapping() | {
            "partition_id": index,
            "status": "PASS",
            "passages_processed": result["shard"]["passage_count"],
            "scientific_payload": record["scientific_payload"],
        })
        payload_rows.append({
            "shard_id": shard_id,
            "passages_processed": result["shard"]["passage_count"],
            "result_sha256": _sha256(result_path),
            "matrix_sha256": _sha256(matrix_path),
            "pid_map_sha256": _sha256(pid_map_path),
        })

    validate_execution_records(
        [ShardExecutionRecord.from_mapping(record) for record in records],
        shard_count=EXPECTED_SHARDS,
        require_two_workers=True,
    )
    output = {
        "schema": "cloud-hpc-fixed-real-payload-replay-v1",
        "status": "PASS",
        "payload_source": "REAL_V32_PRESERVED_PAYLOADS",
        "scientific_payloads_replayed": True,
        "shard_count": EXPECTED_SHARDS,
        "total_passages": sum(row["passages_processed"] for row in payload_rows),
        "records": records,
        "payload_rows": payload_rows,
        "verification_scope": "real-payload-completeness-and-execution-record-contract",
    }
    if output_path is not None:
        Path(output_path).write_bytes(json.dumps(output, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    return output


def _find_execution_root(extracted: Path) -> Path:
    candidates = [path for path in extracted.glob("*/fixed/partitions") if path.is_dir()]
    if len(candidates) != 1:
        raise ValueError("expected exactly one extracted V3.2 execution root")
    return candidates[0].parent.parent


def _expected_execution_id(execution_root: Path) -> str:
    return f"execution:{execution_root.name}"


def _expected_contract_hash() -> str:
    return "ca092e9b9629806c3373e2b6f8cd47ae18dd0b8b0c3a049b8264a8eb60b8f25f"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_fixed_records(records: list[dict[str, Any]]) -> None:
    if len(records) != EXPECTED_SHARDS:
        raise ValueError("collector did not produce 32 records")
    partitions = [record["partition_id"] for record in records]
    if partitions != list(range(EXPECTED_SHARDS)):
        raise ValueError("collector records are not the exact ordered 32-shard set")
    if any(record["status"] != "PASS" for record in records):
        raise ValueError("collector contains a non-PASS shard")
    if any(record["passages_processed"] != EXPECTED_PASSAGES_PER_SHARD for record in records):
        raise ValueError("collector contains a shard with the wrong passage count")
    if sum(record["passages_processed"] for record in records) != EXPECTED_TOTAL_PASSAGES:
        raise ValueError("collector total passage count is not 100000")
