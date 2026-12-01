from __future__ import annotations

import hashlib
import json
from types import SimpleNamespace

import pytest

from cora.reporting.artifact_verification import (
    ArtifactVerificationError,
    assert_artifact_verification_hash,
    verify_remote_execution_artifacts,
)


OUTPUT = "/gpfs/projects/project/operator/cloud-HPC/cora/p0-c/run/outputs"
SPEC_HASH = "1" * 64
READINESS_HASH = "2" * 64
SCRIPT_HASH = "3" * 64
AUTH_HASH = "4" * 64
RESULT_HASH = "5" * 64


class FakeActions:
    def __init__(self, files, *, host="login.example", user="operator", symlinks=()):
        self.files = dict(files)
        self.host = host
        self.user = user
        self.symlinks = set(symlinks)

    def observe_control_identity(self):
        return self._action(self.host), self._action(self.user)

    def remote_test(self, flag, path):
        if flag == "-d":
            return self._action(return_code=0)
        if flag == "-L":
            return self._action(return_code=0 if path in self.symlinks else 1)
        if flag == "-f":
            return self._action(return_code=0 if path in self.files else 1)
        raise AssertionError(flag)

    def remote_stat(self, path):
        return self._action(f"regular file|600|operator:project|{len(self.files[path])}")

    def remote_sha256(self, path):
        digest = hashlib.sha256(self.files[path]).hexdigest()
        return digest, self._action(f"{digest}  {path}")

    def read_remote_file(self, path):
        return self._action(self.files[path].decode())

    @staticmethod
    def _action(stdout="", return_code=0):
        return SimpleNamespace(stdout=stdout, return_code=return_code)


def _context():
    rank0 = {"rank": 0, "backend": "gloo", "world_size": 2, "max_steps": 12, "completed_steps": 12, "model_id": "model", "model_revision": "rev", "dataset_sha256": "dataset", "seed": 1, "status": "COMPLETED"}
    rank1 = dict(rank0, rank=1)
    training = {"status": "PASS", "scientific_status": "COMPLETED", "backend": "gloo", "world_size": 2, "max_steps": 12, "completed_steps": 12}
    files = {
        f"{OUTPUT}/rank_0_summary.json": json.dumps(rank0).encode(),
        f"{OUTPUT}/rank_1_summary.json": json.dumps(rank1).encode(),
        f"{OUTPUT}/training_summary.json": json.dumps(training).encode(),
        f"{OUTPUT}/slurm-42.out": b"slurm output",
        f"{OUTPUT}/slurm-42.err": b"",
    }
    specification = {
        "run_id": "run", "specification_id": "spec", "canonical_hash": SPEC_HASH,
        "rendered_script_sha256": SCRIPT_HASH,
        "output_locations": {"container_output": OUTPUT},
    }
    readiness = {"readiness_id": "readiness", "canonical_hash": READINESS_HASH}
    authorization = {
        "authorization_id": "auth", "canonical_hash": AUTH_HASH, "status": "AUTHORIZED",
        "specification_hash": SPEC_HASH, "readiness_hash": READINESS_HASH,
        "target_identity": "login.example", "control_user": "operator", "output_location": OUTPUT,
    }
    submission = {
        "status": "SUBMITTED", "job_id": "42", "attempt_id": "submit-1", "script_sha256": SCRIPT_HASH,
        "run_id": "run", "specification_id": "spec", "specification_hash": SPEC_HASH,
        "authorization_id": "auth", "readiness_id": "readiness", "readiness_hash": READINESS_HASH,
        "approval_request_id": "request", "approval_request_hash": "6" * 64,
    }
    result = {
        "result_id": "result", "canonical_hash": RESULT_HASH, "job_id": "42", "verification_status": "PASS",
        "rank_summaries": [rank0, rank1], "training_summary": training,
    }
    approval_request = {"request_id": "request", "canonical_hash": "6" * 64, "output_location": OUTPUT}
    return specification, readiness, authorization, submission, result, files, approval_request


def test_read_only_verification_binds_actual_hashes_and_is_canonical():
    specification, readiness, authorization, submission, result, files, approval_request = _context()
    evidence = verify_remote_execution_artifacts(
        specification=specification, readiness=readiness,
        approval_request=approval_request,
        authorization_result=authorization, submission=submission,
        scientific_result=result, actions=FakeActions(files),
        config=SimpleNamespace(host="login.example", user="operator"),
        verification_id="verify-1",
    )
    assert evidence.overall_status == "PASS"
    assert {item.relative_path for item in evidence.artifacts} == {
        "rank_0_summary.json", "rank_1_summary.json", "training_summary.json", "slurm-42.out", "slurm-42.err"
    }
    assert all(len(item.sha256) == 64 for item in evidence.artifacts)
    assert evidence.remote_writes_performed is False
    assert_artifact_verification_hash(evidence)


@pytest.mark.parametrize("host,user", [("wrong", "operator"), ("login.example", "wrong")])
def test_remote_identity_mismatch_fails_closed(host, user):
    specification, readiness, authorization, submission, result, files, approval_request = _context()
    with pytest.raises(ArtifactVerificationError, match="CONTROL_IDENTITY_MISMATCH"):
        verify_remote_execution_artifacts(
            specification=specification, readiness=readiness,
            approval_request=approval_request,
            authorization_result=authorization, submission=submission,
            scientific_result=result, actions=FakeActions(files, host=host, user=user),
            config=SimpleNamespace(host="login.example", user="operator"), verification_id="verify-2",
        )


def test_missing_file_and_symlink_are_rejected():
    specification, readiness, authorization, submission, result, files, approval_request = _context()
    files.pop(f"{OUTPUT}/slurm-42.err")
    with pytest.raises(ArtifactVerificationError, match="ARTIFACT_MISSING"):
        verify_remote_execution_artifacts(
            specification=specification, readiness=readiness,
            approval_request=approval_request,
            authorization_result=authorization, submission=submission,
            scientific_result=result, actions=FakeActions(files),
            config=SimpleNamespace(host="login.example", user="operator"), verification_id="verify-3",
        )
    _spec, _readiness, _auth, _submission, _result, files, _request = _context()
    with pytest.raises(ArtifactVerificationError, match="ARTIFACT_SYMLINK"):
        verify_remote_execution_artifacts(
            specification=_spec, readiness=_readiness,
            approval_request=_request,
            authorization_result=_auth, submission=_submission,
            scientific_result=_result, actions=FakeActions(files, symlinks={f"{OUTPUT}/rank_0_summary.json"}),
            config=SimpleNamespace(host="login.example", user="operator"), verification_id="verify-4",
        )


def test_scientific_summary_mismatch_is_recorded_as_failure():
    specification, readiness, authorization, submission, result, files, approval_request = _context()
    bad = dict(json.loads(files[f"{OUTPUT}/rank_1_summary.json"]), rank=0)
    files[f"{OUTPUT}/rank_1_summary.json"] = json.dumps(bad).encode()
    evidence = verify_remote_execution_artifacts(
        specification=specification, readiness=readiness,
        approval_request=approval_request,
        authorization_result=authorization, submission=submission,
        scientific_result=result, actions=FakeActions(files),
        config=SimpleNamespace(host="login.example", user="operator"), verification_id="verify-5",
    )
    assert evidence.overall_status == "FAIL"
    assert any("RANK_IDENTITY_MISMATCH" in item for item in evidence.findings)


def test_unsafe_output_path_is_rejected():
    specification, readiness, authorization, submission, result, files, approval_request = _context()
    specification["output_locations"]["container_output"] = OUTPUT + "/../escape"
    with pytest.raises(ArtifactVerificationError, match="OUTPUT_DIRECTORY_UNSAFE"):
        verify_remote_execution_artifacts(
            specification=specification, readiness=readiness,
            approval_request=approval_request,
            authorization_result=authorization, submission=submission,
            scientific_result=result, actions=FakeActions(files),
            config=SimpleNamespace(host="login.example", user="operator"), verification_id="verify-6",
        )
