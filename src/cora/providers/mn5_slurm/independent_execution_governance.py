"""Governance adapter for independent-worker execution approval.

This module reuses the immutable independent-plan readiness composition and
common canonical-hash conventions.  It creates a reviewable approval request
and validates a distinct authorization scope; it does not submit Slurm work.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.models import require_sha256, require_utc

from .independent_readiness import (
    P0BFullExecutionReadiness,
    P0BReadinessError,
    assert_full_execution_readiness_hash,
)


_P0B_NAMESPACE = "p" + "0b"
_SUBMIT_SCOPE = "SUBMIT_INDEPENDENT_EXECUTION"


class IndependentExecutionGovernanceError(ValueError):
    """Independent execution approval evidence is invalid or stale."""


class P0BExecutionApprovalRequest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.independent-execution-approval-request/v1"
    request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    assessment_id: str = Field(min_length=1)
    assessment_hash: str = Field(min_length=64, max_length=64)
    base_readiness_revision: str = Field(min_length=1)
    base_readiness_hash: str = Field(min_length=64, max_length=64)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    dynamic_plan_id: str = Field(min_length=1)
    dynamic_plan_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    scheduler_validation_id: str = Field(min_length=1)
    scheduler_validation_hash: str = Field(min_length=64, max_length=64)
    output_readiness_id: str = Field(min_length=1)
    output_readiness_hash: str = Field(min_length=64, max_length=64)
    runtime_request_id: str = Field(min_length=1)
    runtime_request_hash: str = Field(min_length=64, max_length=64)
    runtime_verification_id: str = Field(min_length=1)
    runtime_verification_hash: str = Field(min_length=64, max_length=64)
    target_passport_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    target_endpoint: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    account: str = Field(min_length=1)
    partition: str = Field(min_length=1)
    qos: str = Field(min_length=1)
    resources: dict[str, Any]
    capacity_stage: str = Field(min_length=1)
    structural_capacity_status: str = Field(min_length=1)
    allocation_capacity_status: str = Field(min_length=1)
    action_scope: tuple[str, ...] = (_SUBMIT_SCOPE,)
    post_allocation_requirements: tuple[str, ...] = ()
    acknowledgement_required: tuple[str, ...] = ()
    requested_by: str = Field(min_length=1)
    requested_at: datetime
    reason: str = Field(min_length=1)
    canonical_hash: str | None = None

    _sha = field_validator(
        "assessment_hash",
        "base_readiness_hash",
        "blueprint_hash",
        "dynamic_plan_hash",
        "script_sha256",
        "scheduler_validation_hash",
        "output_readiness_hash",
        "runtime_request_hash",
        "runtime_verification_hash",
        "canonical_hash",
    )(require_sha256)
    _utc = field_validator("requested_at")(require_utc)


class P0BExecutionAuthorization(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.independent-execution-authorization/v1"
    authorization_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    assessment_id: str = Field(min_length=1)
    assessment_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    action_scope: tuple[str, ...] = (_SUBMIT_SCOPE,)
    decision: str
    acknowledged_risks: tuple[str, ...] = ()
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)
    canonical_hash: str | None = None

    _sha = field_validator(
        "request_hash", "assessment_hash", "script_sha256", "canonical_hash"
    )(require_sha256)
    _utc = field_validator("authorized_at")(require_utc)


class P0BExecutionAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.independent-execution-authorization-result/v1"
    authorization_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    assessment_id: str = Field(min_length=1)
    assessment_hash: str = Field(min_length=64, max_length=64)
    script_sha256: str = Field(min_length=64, max_length=64)
    status: str
    reasons: tuple[str, ...] = ()
    acknowledged_risks: tuple[str, ...] = ()
    evaluated_at: datetime
    canonical_hash: str | None = None

    _sha = field_validator(
        "request_hash", "assessment_hash", "script_sha256", "canonical_hash"
    )(require_sha256)
    _utc = field_validator("evaluated_at")(require_utc)


def _hash(value: BaseModel) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def _with_hash(value: BaseModel) -> Any:
    return value.model_copy(update={"canonical_hash": _hash(value)})


def _assert_hash(value: BaseModel, label: str) -> None:
    if getattr(value, "canonical_hash", None) != _hash(value):
        raise IndependentExecutionGovernanceError(f"{label} canonical hash mismatch")


def _safe_id(value: str, label: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) is None:
        raise IndependentExecutionGovernanceError(f"unsafe {label}")
    return value


def independent_execution_approval_request_hash(value: P0BExecutionApprovalRequest) -> str:
    return _hash(value)


def assert_independent_execution_approval_request_hash(value: P0BExecutionApprovalRequest) -> None:
    _assert_hash(value, "independent execution approval request")


def independent_execution_authorization_hash(value: P0BExecutionAuthorization) -> str:
    return _hash(value)


def independent_execution_authorization_result_hash(value: P0BExecutionAuthorizationResult) -> str:
    return _hash(value)


def _governance_root(run_path: Path) -> Path:
    return run_path / (_P0B_NAMESPACE + "-execution-governance")


def _load_target_binding(run_path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    values: list[dict[str, Any]] = []
    for name in ("06-target-capability-passport.json", "06-target-validation.json"):
        path = run_path / name
        if path.is_symlink() or not path.is_file():
            raise IndependentExecutionGovernanceError("target binding evidence is missing or unsafe")
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise IndependentExecutionGovernanceError("target binding evidence is malformed") from exc
        if not isinstance(value, dict):
            raise IndependentExecutionGovernanceError("target binding evidence is not an object")
        values.append(value)
    return values[0], values[1]


def build_independent_execution_approval_request(
    run_path: Path,
    assessment: P0BFullExecutionReadiness,
    *,
    request_id: str,
    requested_by: str,
    reason: str,
    target_passport_id: str,
    target_id: str,
    target_endpoint: str,
    target_user: str,
    account: str,
    partition: str,
    qos: str,
    requested_at: datetime | None = None,
) -> P0BExecutionApprovalRequest:
    """Create a review-only request; this never authorizes or submits work."""

    _safe_id(request_id, "approval request ID")
    if assessment.run_id != run_path.name:
        raise IndependentExecutionGovernanceError("approval assessment run binding mismatch")
    assert_full_execution_readiness_hash(assessment)
    if assessment.readiness_status != "READY_WITH_RUNTIME_GUARDS":
        raise IndependentExecutionGovernanceError("P0-B readiness is not eligible for human review")
    if assessment.authorization_eligibility != "ELIGIBLE_WITH_RUNTIME_GUARDS":
        raise IndependentExecutionGovernanceError("P0-B authorization eligibility is not satisfied")
    if assessment.pre_submission_blockers:
        raise IndependentExecutionGovernanceError("P0-B pre-submission blockers remain")
    if assessment.structural_capacity_status != "VERIFIED":
        raise IndependentExecutionGovernanceError("P0-B structural capacity is not verified")
    if assessment.allocation_capacity_status != "UNVERIFIED":
        raise IndependentExecutionGovernanceError("P0-B allocation capacity state is invalid")
    if assessment.execution_authorization_status != "NOT_AUTHORIZED":
        raise IndependentExecutionGovernanceError("P0-B execution authorization state is not requestable")
    passport, target = _load_target_binding(run_path)
    expected_target = {
        "target_passport_id": passport.get("passport_id"),
        "target_id": target.get("target_id"),
        "target_endpoint": target.get("control_endpoint"),
        "target_user": target.get("authenticated_user"),
        "account": target.get("account"),
        "partition": target.get("default_partition"),
        "qos": target.get("default_qos"),
    }
    supplied_target = {
        "target_passport_id": target_passport_id,
        "target_id": target_id,
        "target_endpoint": target_endpoint,
        "target_user": target_user,
        "account": account,
        "partition": partition,
        "qos": qos,
    }
    if supplied_target != expected_target:
        raise IndependentExecutionGovernanceError("approval target identity binding mismatch")
    resources = dict(assessment.resource_assessment)
    if (
        resources.get("target_account") != account
        or resources.get("target_partition") != partition
        or resources.get("target_qos") != qos
    ):
        raise IndependentExecutionGovernanceError("approval target resource binding mismatch")
    acknowledgements = tuple(sorted(set(assessment.warnings) | set(assessment.post_allocation_requirements)))
    value = P0BExecutionApprovalRequest(
        request_id=request_id,
        run_id=assessment.run_id,
        assessment_id=assessment.assessment_id,
        assessment_hash=assessment.canonical_hash or "0" * 64,
        base_readiness_revision=assessment.base_readiness_revision,
        base_readiness_hash=assessment.base_readiness_hash,
        candidate_id=assessment.candidate_id,
        blueprint_id=assessment.blueprint_id,
        blueprint_hash=assessment.blueprint_hash,
        dynamic_plan_id=assessment.dynamic_plan_id,
        dynamic_plan_hash=assessment.dynamic_plan_hash,
        script_sha256=assessment.script_sha256,
        scheduler_validation_id=assessment.scheduler_validation_id,
        scheduler_validation_hash=assessment.scheduler_validation_hash,
        output_readiness_id=assessment.output_readiness_id,
        output_readiness_hash=assessment.output_readiness_hash,
        runtime_request_id=assessment.runtime_request_id,
        runtime_request_hash=assessment.runtime_request_hash,
        runtime_verification_id=assessment.runtime_verification_id,
        runtime_verification_hash=assessment.runtime_verification_hash,
        target_passport_id=target_passport_id,
        target_id=target_id,
        target_endpoint=target_endpoint,
        target_user=target_user,
        account=account,
        partition=partition,
        qos=qos,
        resources=resources,
        capacity_stage=assessment.capacity_stage,
        structural_capacity_status=assessment.structural_capacity_status,
        allocation_capacity_status=assessment.allocation_capacity_status,
        post_allocation_requirements=assessment.post_allocation_requirements,
        acknowledgement_required=acknowledgements,
        requested_by=requested_by,
        requested_at=requested_at or datetime.now(timezone.utc),
        reason=reason,
    )
    return _with_hash(value)


def build_independent_execution_authorization(
    request: P0BExecutionApprovalRequest,
    *,
    authorization_id: str,
    decision: str,
    authorized_by: str,
    reason: str,
    acknowledged_risks: tuple[str, ...] = (),
    authorized_at: datetime | None = None,
) -> P0BExecutionAuthorization:
    assert_independent_execution_approval_request_hash(request)
    if decision not in {"APPROVED", "REJECTED"}:
        raise IndependentExecutionGovernanceError("decision must be APPROVED or REJECTED")
    return _with_hash(P0BExecutionAuthorization(
        authorization_id=_safe_id(authorization_id, "authorization ID"),
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        assessment_id=request.assessment_id,
        assessment_hash=request.assessment_hash,
        script_sha256=request.script_sha256,
        action_scope=request.action_scope,
        decision=decision,
        acknowledged_risks=tuple(sorted(set(acknowledged_risks))),
        authorized_by=authorized_by,
        authorized_at=authorized_at or datetime.now(timezone.utc),
        reason=reason,
    ))


def evaluate_independent_execution_authorization(
    request: P0BExecutionApprovalRequest,
    authorization: P0BExecutionAuthorization,
    *,
    evaluated_at: datetime | None = None,
) -> P0BExecutionAuthorizationResult:
    assert_independent_execution_approval_request_hash(request)
    _assert_hash(authorization, "independent execution authorization")
    reasons: set[str] = set()
    if authorization.request_id != request.request_id:
        reasons.add("APPROVAL_REQUEST_ID_MISMATCH")
    if authorization.request_hash != request.canonical_hash:
        reasons.add("APPROVAL_REQUEST_HASH_MISMATCH")
    if authorization.run_id != request.run_id:
        reasons.add("RUN_ID_MISMATCH")
    if authorization.assessment_id != request.assessment_id or authorization.assessment_hash != request.assessment_hash:
        reasons.add("READINESS_ASSESSMENT_MISMATCH")
    if authorization.script_sha256 != request.script_sha256:
        reasons.add("SCRIPT_HASH_MISMATCH")
    if authorization.action_scope != (_SUBMIT_SCOPE,):
        reasons.add("ACTION_SCOPE_INVALID")
    if authorization.decision == "REJECTED":
        reasons.add("EXECUTION_APPROVAL_REJECTED")
    elif authorization.decision != "APPROVED":
        reasons.add("EXECUTION_APPROVAL_DECISION_INVALID")
    required = set(request.acknowledgement_required)
    acknowledged = set(authorization.acknowledged_risks)
    if authorization.decision == "APPROVED" and acknowledged != required:
        reasons.add("RISK_ACKNOWLEDGEMENT_INCOMPLETE")
        reasons.update(f"RISK_ACKNOWLEDGEMENT_REQUIRED:{item}" for item in sorted(required - acknowledged))
    if acknowledged - required:
        reasons.add("RISK_ACKNOWLEDGEMENT_OUT_OF_SCOPE")
    status = "AUTHORIZED" if not reasons else ("DENIED" if authorization.decision == "REJECTED" else "BLOCKED")
    return _with_hash(P0BExecutionAuthorizationResult(
        authorization_id=authorization.authorization_id,
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        assessment_id=request.assessment_id,
        assessment_hash=request.assessment_hash,
        script_sha256=request.script_sha256,
        status=status,
        reasons=tuple(sorted(reasons)),
        acknowledged_risks=tuple(sorted(acknowledged)),
        evaluated_at=evaluated_at or datetime.now(timezone.utc),
    ))


def write_independent_execution_approval_request(
    run_path: Path, request: P0BExecutionApprovalRequest
) -> Path:
    assert_independent_execution_approval_request_hash(request)
    if request.run_id != run_path.name:
        raise IndependentExecutionGovernanceError("approval request run binding mismatch")
    directory = _governance_root(run_path) / request.request_id
    if directory.exists() or directory.is_symlink():
        raise IndependentExecutionGovernanceError("approval request already exists")
    namespace = directory.parent
    if namespace.is_symlink() or (namespace.exists() and not namespace.is_dir()):
        raise IndependentExecutionGovernanceError("approval governance namespace is unsafe")
    namespace.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory.mkdir(mode=0o700)
    path = directory / "request.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(request.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def write_independent_execution_authorization(
    run_path: Path,
    request: P0BExecutionApprovalRequest,
    authorization: P0BExecutionAuthorization,
) -> tuple[Path, Path]:
    if request.run_id != run_path.name:
        raise IndependentExecutionGovernanceError("authorization run binding mismatch")
    result = evaluate_independent_execution_authorization(request, authorization)
    directory = _governance_root(run_path) / request.request_id
    if not directory.is_dir() or directory.is_symlink():
        raise IndependentExecutionGovernanceError("approval request directory is missing or unsafe")
    stored_request = P0BExecutionApprovalRequest.model_validate(
        json.loads((directory / "request.json").read_text(encoding="utf-8"))
    )
    assert_independent_execution_approval_request_hash(stored_request)
    if stored_request.model_dump(mode="json") != request.model_dump(mode="json"):
        raise IndependentExecutionGovernanceError("approval request evidence does not match authorization input")
    auth_path = directory / "authorization.json"
    result_path = directory / "authorization-result.json"
    if auth_path.exists() or result_path.exists():
        raise IndependentExecutionGovernanceError("authorization evidence already exists")
    for path, value in ((auth_path, authorization), (result_path, result)):
        with path.open("x", encoding="utf-8") as handle:
            json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
            handle.write("\n")
        path.chmod(0o600)
    return auth_path, result_path


def load_and_validate_independent_execution_authorization(
    run_path: Path, request_id: str
) -> tuple[P0BExecutionApprovalRequest, P0BExecutionAuthorization, P0BExecutionAuthorizationResult]:
    directory = _governance_root(run_path) / _safe_id(request_id, "approval request ID")
    if directory.is_symlink() or not directory.is_dir():
        raise IndependentExecutionGovernanceError("approval request evidence is missing or unsafe")
    request = P0BExecutionApprovalRequest.model_validate(json.loads((directory / "request.json").read_text(encoding="utf-8")))
    authorization = P0BExecutionAuthorization.model_validate(json.loads((directory / "authorization.json").read_text(encoding="utf-8")))
    result = P0BExecutionAuthorizationResult.model_validate(json.loads((directory / "authorization-result.json").read_text(encoding="utf-8")))
    if request.run_id != run_path.name or request.request_id != request_id:
        raise IndependentExecutionGovernanceError("approval request run or ID binding mismatch")
    assessment_path = run_path / (_P0B_NAMESPACE + "-full-execution-readiness") / f"{request.assessment_id}.json"
    if assessment_path.is_symlink() or not assessment_path.is_file():
        raise IndependentExecutionGovernanceError("approval assessment evidence is missing or unsafe")
    assessment = P0BFullExecutionReadiness.model_validate(
        json.loads(assessment_path.read_text(encoding="utf-8"))
    )
    assert_full_execution_readiness_hash(assessment)
    if assessment.run_id != run_path.name or assessment.canonical_hash != request.assessment_hash:
        raise IndependentExecutionGovernanceError("approval assessment is stale or mismatched")
    evaluated = evaluate_independent_execution_authorization(
        request, authorization, evaluated_at=result.evaluated_at
    )
    if result.model_dump(mode="json") != evaluated.model_dump(mode="json"):
        raise IndependentExecutionGovernanceError("stored authorization result is stale or tampered")
    if result.status != "AUTHORIZED":
        raise IndependentExecutionGovernanceError("independent execution authorization is not effective")
    return request, authorization, result


__all__ = [
    "IndependentExecutionGovernanceError",
    "P0BExecutionApprovalRequest",
    "P0BExecutionAuthorization",
    "P0BExecutionAuthorizationResult",
    "assert_independent_execution_approval_request_hash",
    "build_independent_execution_approval_request",
    "build_independent_execution_authorization",
    "evaluate_independent_execution_authorization",
    "load_and_validate_independent_execution_authorization",
    "independent_execution_approval_request_hash",
    "independent_execution_authorization_hash",
    "independent_execution_authorization_result_hash",
    "write_independent_execution_approval_request",
    "write_independent_execution_authorization",
]
