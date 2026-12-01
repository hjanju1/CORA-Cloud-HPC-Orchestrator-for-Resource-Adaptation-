"""Read-only verification of execution result artifacts on a target system.

The verifier deliberately hashes files remotely and reads only the small JSON
scientific summaries.  Slurm logs are never copied into CORA evidence.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any, Protocol

from pydantic import Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.models import FrozenModel, require_sha256, require_utc


class ArtifactVerificationError(ValueError):
    """The requested remote verification cannot be completed safely."""


class _Actions(Protocol):
    def observe_control_identity(self) -> tuple[Any, Any]: ...
    def remote_test(self, flag: str, path: str) -> Any: ...
    def remote_stat(self, path: str) -> Any: ...
    def remote_sha256(self, path: str) -> tuple[str, Any]: ...
    def read_remote_file(self, path: str) -> Any: ...


class VerifiedRemoteArtifact(FrozenModel):
    relative_path: str = Field(min_length=1)
    sha256: str
    size_bytes: int = Field(ge=0)
    file_type: str = Field(min_length=1)
    mode: str = Field(min_length=1)
    owner: str = Field(min_length=1)
    group: str = Field(min_length=1)
    symlink: bool = False
    scientific_role: str = Field(min_length=1)
    status: str = "PASS"
    findings: tuple[str, ...] = ()

    _sha = field_validator("sha256")(require_sha256)


class ExecutionArtifactVerification(FrozenModel):
    schema_version: str = "cora.execution-artifact-verification/v1"
    verification_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    job_id: str = Field(pattern=r"^[0-9]+$")
    output_directory: str = Field(min_length=1)
    remote_host: str = Field(min_length=1)
    remote_user: str = Field(min_length=1)
    verified_at: datetime
    verification_started_at: datetime
    specification_id: str = Field(min_length=1)
    specification_hash: str
    script_sha256: str
    readiness_id: str = Field(min_length=1)
    readiness_hash: str
    authorization_id: str = Field(min_length=1)
    authorization_hash: str
    submission_attempt_id: str = Field(min_length=1)
    scientific_result_id: str = Field(min_length=1)
    scientific_result_hash: str
    scientific_verification_status: str = Field(min_length=1)
    artifacts: tuple[VerifiedRemoteArtifact, ...] = ()
    overall_status: str = "BLOCKED"
    findings: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_performed: bool = False
    kubernetes_mutations: int = Field(default=0, ge=0)
    canonical_hash: str | None = None

    _utc_verified = field_validator("verified_at", "verification_started_at")(require_utc)
    _spec_sha = field_validator("specification_hash", "script_sha256", "readiness_hash", "authorization_hash", "scientific_result_hash")(require_sha256)
    _canonical_sha = field_validator("canonical_hash")(require_sha256)


def artifact_verification_hash(value: ExecutionArtifactVerification) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_artifact_verification_hash(value: ExecutionArtifactVerification) -> None:
    expected = artifact_verification_hash(value)
    if value.canonical_hash != expected:
        raise ArtifactVerificationError(
            f"artifact verification canonical hash mismatch: expected {expected}, got {value.canonical_hash}"
        )


def _safe_output_directory(value: Any) -> str:
    path = str(value or "")
    if not path.startswith("/") or "\x00" in path:
        raise ArtifactVerificationError("OUTPUT_DIRECTORY_UNSAFE")
    parts = PurePosixPath(path).parts
    if ".." in parts or any(char in path for char in (";", "&", "`", "\n", "\r")):
        raise ArtifactVerificationError("OUTPUT_DIRECTORY_UNSAFE")
    return path.rstrip("/")


def _action_ok(action: Any) -> bool:
    return getattr(action, "return_code", None) == 0


def _action_text(action: Any) -> str:
    return str(getattr(action, "stdout", "") or "").strip()


def _parse_stat(action: Any, path: str) -> tuple[str, str, str, str, int]:
    if not _action_ok(action):
        raise ArtifactVerificationError(f"REMOTE_STAT_FAILED:{path}")
    fields = _action_text(action).splitlines()[0].split("|", 3)
    if len(fields) != 4:
        raise ArtifactVerificationError(f"REMOTE_STAT_MALFORMED:{path}")
    file_type, mode, owner_group, size = fields
    if ":" not in owner_group or not size.isdigit():
        raise ArtifactVerificationError(f"REMOTE_STAT_MALFORMED:{path}")
    owner, group = owner_group.split(":", 1)
    return file_type, mode, owner, group, int(size)


def _json_summary_check(filename: str, payload: dict[str, Any], result: dict[str, Any]) -> list[str]:
    findings: list[str] = []
    if filename.startswith("rank_"):
        match = re.fullmatch(r"rank_([01])_summary\.json", filename)
        expected_rank = int(match.group(1)) if match else -1
        if payload.get("rank") != expected_rank:
            findings.append("RANK_IDENTITY_MISMATCH")
        expected = next((item for item in result.get("rank_summaries", []) if item.get("rank") == expected_rank), None)
        if expected is None or payload.get("rank") != expected.get("rank"):
            findings.append("SCIENTIFIC_RESULT_BINDING_MISMATCH")
        for key in ("backend", "world_size", "max_steps", "completed_steps", "model_id", "model_revision", "dataset_sha256", "seed", "status"):
            if expected is not None and payload.get(key) != expected.get(key):
                findings.append(f"SCIENTIFIC_FIELD_MISMATCH:{key}")
    else:
        expected = result.get("training_summary", {})
        for key in ("status", "scientific_status", "backend", "world_size", "max_steps", "completed_steps"):
            if payload.get(key) != expected.get(key):
                findings.append(f"SCIENTIFIC_FIELD_MISMATCH:{key}")
    return sorted(set(findings))


def verify_remote_execution_artifacts(
    *,
    specification: dict[str, Any],
    readiness: dict[str, Any],
    approval_request: dict[str, Any] | None = None,
    authorization_result: dict[str, Any],
    submission: dict[str, Any],
    scientific_result: dict[str, Any],
    actions: _Actions,
    config: Any,
    verification_id: str,
    verified_at: datetime | None = None,
) -> ExecutionArtifactVerification:
    """Verify the exact approved result set using only read-only provider actions."""

    started = datetime.now(timezone.utc)
    output_directory = _safe_output_directory(specification.get("output_locations", {}).get("container_output"))
    approved_output = authorization_result.get("output_location") or (approval_request or {}).get("output_location")
    if output_directory != _safe_output_directory(approved_output):
        raise ArtifactVerificationError("OUTPUT_DIRECTORY_AUTHORIZATION_MISMATCH")
    if authorization_result.get("status") != "AUTHORIZED":
        raise ArtifactVerificationError("EXECUTION_AUTHORIZATION_NOT_EFFECTIVE")
    if submission.get("status") != "SUBMITTED" or str(submission.get("job_id", "")).isdigit() is False:
        raise ArtifactVerificationError("SUBMISSION_EVIDENCE_INVALID")
    job_id = str(submission["job_id"])
    if (
        submission.get("run_id") != specification.get("run_id")
        or submission.get("specification_id") != specification.get("specification_id")
        or submission.get("specification_hash") != specification.get("canonical_hash")
        or submission.get("authorization_id") != authorization_result.get("authorization_id")
        or submission.get("readiness_id") != readiness.get("readiness_id")
        or submission.get("readiness_hash") != readiness.get("canonical_hash")
        or submission.get("approval_request_id") != (approval_request or {}).get("request_id")
        or submission.get("approval_request_hash") != (approval_request or {}).get("canonical_hash")
    ):
        raise ArtifactVerificationError("SUBMISSION_BINDING_INVALID")
    if scientific_result.get("job_id") != job_id or scientific_result.get("verification_status") != "PASS":
        raise ArtifactVerificationError("SCIENTIFIC_RESULT_BINDING_INVALID")
    if specification.get("canonical_hash") != authorization_result.get("specification_hash"):
        raise ArtifactVerificationError("SPECIFICATION_AUTHORIZATION_MISMATCH")
    if readiness.get("canonical_hash") != authorization_result.get("readiness_hash"):
        raise ArtifactVerificationError("READINESS_AUTHORIZATION_MISMATCH")
    if submission.get("script_sha256") != specification.get("rendered_script_sha256"):
        raise ArtifactVerificationError("SCRIPT_BINDING_MISMATCH")
    approved_host = authorization_result.get("target_identity") or (approval_request or {}).get("target_identity")
    approved_user = authorization_result.get("control_user") or (approval_request or {}).get("control_user")
    if config.host != approved_host or config.user != approved_user:
        raise ArtifactVerificationError("TARGET_CONFIGURATION_MISMATCH")

    host_action, user_action = actions.observe_control_identity()
    observed_host = _action_text(host_action)
    observed_user = _action_text(user_action)
    if not _action_ok(host_action) or not _action_ok(user_action):
        raise ArtifactVerificationError("CONTROL_IDENTITY_OBSERVATION_FAILED")
    if observed_host != config.host or observed_user != config.user:
        raise ArtifactVerificationError("CONTROL_IDENTITY_MISMATCH")

    if not _action_ok(actions.remote_test("-d", output_directory)):
        raise ArtifactVerificationError("OUTPUT_DIRECTORY_MISSING")
    if _action_ok(actions.remote_test("-L", output_directory)):
        raise ArtifactVerificationError("OUTPUT_DIRECTORY_SYMLINK")

    expected = (
        ("rank_0_summary.json", "RANK_SUMMARY"),
        ("rank_1_summary.json", "RANK_SUMMARY"),
        ("training_summary.json", "TRAINING_SUMMARY"),
        (f"slurm-{job_id}.out", "SLURM_STDOUT"),
        (f"slurm-{job_id}.err", "SLURM_STDERR"),
    )
    artifacts: list[VerifiedRemoteArtifact] = []
    all_findings: list[str] = []
    for filename, role in expected:
        if "/" in filename or filename in {".", ".."}:
            raise ArtifactVerificationError("ARTIFACT_FILENAME_UNSAFE")
        remote_path = f"{output_directory}/{filename}"
        if not _action_ok(actions.remote_test("-f", remote_path)):
            raise ArtifactVerificationError(f"ARTIFACT_MISSING:{filename}")
        if _action_ok(actions.remote_test("-L", remote_path)):
            raise ArtifactVerificationError(f"ARTIFACT_SYMLINK:{filename}")
        file_type, mode, owner, group, size = _parse_stat(actions.remote_stat(remote_path), remote_path)
        if file_type not in {"regular file", "regular empty file"}:
            raise ArtifactVerificationError(f"ARTIFACT_NOT_REGULAR:{filename}")
        digest, _hash_action = actions.remote_sha256(remote_path)
        findings: list[str] = []
        if role in {"RANK_SUMMARY", "TRAINING_SUMMARY"}:
            read_action = actions.read_remote_file(remote_path)
            if not _action_ok(read_action):
                raise ArtifactVerificationError(f"SCIENTIFIC_ARTIFACT_READ_FAILED:{filename}")
            try:
                payload = json.loads(_action_text(read_action))
            except json.JSONDecodeError as exc:
                raise ArtifactVerificationError(f"SCIENTIFIC_ARTIFACT_INVALID_JSON:{filename}") from exc
            findings.extend(_json_summary_check(filename, payload, scientific_result))
        status = "PASS" if not findings else "FAIL"
        all_findings.extend(f"{filename}:{item}" for item in findings)
        artifacts.append(VerifiedRemoteArtifact(
            relative_path=filename,
            sha256=digest,
            size_bytes=size,
            file_type=file_type,
            mode=mode,
            owner=owner,
            group=group,
            symlink=False,
            scientific_role=role,
            status=status,
            findings=tuple(findings),
        ))

    now = verified_at or datetime.now(timezone.utc)
    evidence = ExecutionArtifactVerification(
        verification_id=verification_id,
        run_id=str(specification.get("run_id")),
        job_id=job_id,
        output_directory=output_directory,
        remote_host=observed_host,
        remote_user=observed_user,
        verified_at=now,
        verification_started_at=started,
        specification_id=str(specification.get("specification_id")),
        specification_hash=str(specification.get("canonical_hash")),
        script_sha256=str(specification.get("rendered_script_sha256")),
        readiness_id=str(readiness.get("readiness_id")),
        readiness_hash=str(readiness.get("canonical_hash")),
        authorization_id=str(authorization_result.get("authorization_id")),
        authorization_hash=str(authorization_result.get("canonical_hash")),
        submission_attempt_id=str(submission.get("attempt_id")),
        scientific_result_id=str(scientific_result.get("result_id")),
        scientific_result_hash=str(scientific_result.get("canonical_hash")),
        scientific_verification_status=str(scientific_result.get("verification_status")),
        artifacts=tuple(artifacts),
        overall_status="PASS" if not all_findings else "FAIL",
        findings=tuple(sorted(set(all_findings))),
    )
    return evidence.model_copy(update={"canonical_hash": artifact_verification_hash(evidence)})
