"""Typed state used by the guided operator experience."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any


class RiskClass(str, Enum):
    READ_ONLY_LOCAL = "READ_ONLY_LOCAL"
    READ_ONLY_K8S = "READ_ONLY_K8S"
    READ_ONLY_MN5 = "READ_ONLY_MN5"
    LOCAL_ARTIFACT_WRITE = "LOCAL_ARTIFACT_WRITE"
    REMOTE_ARTIFACT_WRITE = "REMOTE_ARTIFACT_WRITE"
    K8S_MUTATION = "K8S_MUTATION"
    SLURM_SUBMISSION = "SLURM_SUBMISSION"
    UNKNOWN = "UNKNOWN"


class StageStatus(str, Enum):
    PASS = "PASS"
    BLOCKED = "BLOCKED"
    FAILED = "FAILED"
    PENDING = "PENDING"
    NOT_RUN = "NOT_RUN"
    UNVERIFIED = "UNVERIFIED"
    AUTHORIZED = "AUTHORIZED"
    SUBMITTED = "SUBMITTED"
    COMPLETED = "COMPLETED"
    CERTIFIED = "CERTIFIED"
    INTEGRATION_REQUIRED = "INTEGRATION_REQUIRED"


@dataclass(frozen=True)
class ConsoleContext:
    """Evidence-backed context for one UI session.

    ``fixture_family`` is a display/workflow selector only.  It is never used
    to fabricate a backend result; evidence and the actual handler determine
    status.
    """

    mode: str = "offline"
    fixture_family: str | None = None
    run_id: str | None = None
    workload_id: str | None = None
    namespace: str | None = None
    controller_kind: str | None = None
    controller_uid: str | None = None
    candidate_id: str | None = None
    candidate_family: str | None = None
    run_path: Path | None = None
    fixture_root: Path | None = None
    reports_root: Path | None = None
    connection_state: str = "NOT_CHECKED"
    target_identity: str = "UNVERIFIED"
    last_evidence: str = "UNKNOWN"
    risks: tuple[str, ...] = ()
    approvals: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class StageObservation:
    stage_id: str
    status: StageStatus
    evidence_id: str = "NOT_GENERATED"
    evidence_hash: str = "UNVERIFIED"
    timestamp: str = "UNKNOWN"
    summary: str = "No evidence has been observed."
    report_paths: tuple[str, ...] = ()
    findings: tuple[str, ...] = ()


@dataclass(frozen=True)
class CommandResult:
    argv: tuple[str, ...]
    return_code: int
    stdout: str = ""
    stderr: str = ""
    executed: bool = True


@dataclass(frozen=True)
class SessionEvent:
    at: str
    action: str
    stage_id: str | None
    risk: RiskClass
    argv: tuple[str, ...] = ()
    outcome: str = "NOT_EXECUTED"
    evidence_id: str = "NOT_GENERATED"

