"""Explicit governance bindings for indexed-array submission.

This module only evaluates an operator authorization record. It does not
submit jobs and does not broaden any preparation or staging authorization.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.enums import ApprovalDecision


class IndexedSubmissionAction(str, Enum):
    SUBMIT_INDEXED_ARRAY = "SUBMIT_INDEXED_ARRAY"


class IndexedArraySubmissionRequest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    contract_hash: str = Field(min_length=64, max_length=64)
    task_plan_hash: str = Field(min_length=64, max_length=64)
    artifact_plan_id: str = Field(min_length=1)
    container_sha256: str | None = None
    script_sha256: str = Field(min_length=64, max_length=64)
    output_root: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    action: IndexedSubmissionAction = IndexedSubmissionAction.SUBMIT_INDEXED_ARRAY

    @field_validator("blueprint_hash", "contract_hash", "task_plan_hash", "script_sha256", "container_sha256")
    @classmethod
    def _validate_hash(cls, value: str | None) -> str | None:
        if value is not None and (len(value) != 64 or any(char not in "0123456789abcdef" for char in value)):
            raise ValueError("binding must be a lowercase SHA-256 digest")
        return value


class IndexedArraySubmissionAuthorization(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)
    action_scope: tuple[IndexedSubmissionAction, ...]

    @field_validator("request_hash")
    @classmethod
    def _validate_hash(cls, value: str) -> str:
        if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
            raise ValueError("request_hash must be lowercase SHA-256")
        return value


class IndexedSubmissionAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    request_id: str
    status: str
    reasons: tuple[str, ...] = ()


def indexed_submission_request_hash(request: IndexedArraySubmissionRequest) -> str:
    return sha256_digest(request.model_dump(mode="python"))


def validate_indexed_submission_authorization(
    request: IndexedArraySubmissionRequest,
    authorization: IndexedArraySubmissionAuthorization | None,
    *,
    expected_blueprint_hash: str,
    expected_script_sha256: str,
) -> IndexedSubmissionAuthorizationResult:
    """Fail closed unless the explicit decision binds every execution input."""

    reasons: set[str] = set()
    if request.blueprint_hash != expected_blueprint_hash:
        reasons.add("BLUEPRINT_BINDING_MISMATCH")
    if request.script_sha256 != expected_script_sha256:
        reasons.add("SCRIPT_BINDING_MISMATCH")
    if authorization is None:
        reasons.add("EXECUTION_AUTHORIZATION_REQUIRED")
    else:
        if authorization.request_id != request.request_id:
            reasons.add("AUTHORIZATION_REQUEST_MISMATCH")
        if authorization.request_hash != indexed_submission_request_hash(request):
            reasons.add("AUTHORIZATION_REQUEST_HASH_MISMATCH")
        if authorization.decision is ApprovalDecision.REJECTED:
            return IndexedSubmissionAuthorizationResult(
                request_id=request.request_id,
                status="DENIED",
                reasons=("EXECUTION_AUTHORIZATION_REJECTED",),
            )
        if authorization.decision is not ApprovalDecision.APPROVED:
            reasons.add("EXECUTION_AUTHORIZATION_NOT_APPROVED")
        if IndexedSubmissionAction.SUBMIT_INDEXED_ARRAY not in authorization.action_scope:
            reasons.add("SUBMIT_ACTION_NOT_AUTHORIZED")
    return IndexedSubmissionAuthorizationResult(
        request_id=request.request_id,
        status="AUTHORIZED" if not reasons else "BLOCKED",
        reasons=tuple(sorted(reasons)),
    )
