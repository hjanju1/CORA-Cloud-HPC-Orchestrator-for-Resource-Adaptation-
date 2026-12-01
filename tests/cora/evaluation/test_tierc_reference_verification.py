from __future__ import annotations

from cora.evaluation.execution_records import ShardExecutionRecord, validate_execution_records
from cora.evaluation.result_plane import result_plane_policy


def _record(shard_id: str, *, job_uid: str, pod_uid: str, worker: str) -> ShardExecutionRecord:
    return ShardExecutionRecord(
        shard_id=shard_id,
        job_name=f"job-{shard_id}",
        job_uid=job_uid,
        pod_name=f"pod-{shard_id}",
        pod_uid=pod_uid,
        worker=worker,
        start_time="2026-10-30T12:00:00Z",
        finish_time="2026-10-30T12:01:00Z",
        exit_code=0,
        result_path=f"nfs4:/output/shard-{shard_id}/shard-result.json",
        result_hashes={
            "manifest_sha256": "a" * 64,
            "matrix_sha256": "b" * 64,
            "pid_map_sha256": "c" * 64,
        },
        verification_status="PASS",
        retry_status="NOT_REQUIRED",
    )


def test_tier_c_scientific_identity_is_independent_of_runtime_provenance() -> None:
    records = (
        _record("000", job_uid="k8s-job-a", pod_uid="pod-a", worker="worker-a"),
        _record("001", job_uid="k8s-job-b", pod_uid="pod-b", worker="worker-b"),
    )
    assert validate_execution_records(records, shard_count=2, require_two_workers=True) == {
        "shards_expected": 2,
        "shards_complete": 2,
        "workers": ["worker-a", "worker-b"],
    }
    assert [record.shard_id for record in records] == ["000", "001"]


def test_current_result_plane_policy_preserves_tier_c_scientific_contract() -> None:
    policy = result_plane_policy()
    assert policy == {
        "shared_gid": 31415,
        "umask": "0007",
        "directory_mode": "2770",
        "setgid": True,
        "group_write": True,
        "other_write": False,
        "post_create_chmod_repair": False,
        "failure_behavior": "FAIL_CLOSED",
        "ordering": "CREATE_VERIFY_CONTINUE",
    }
