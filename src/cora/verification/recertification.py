"""Governance records for approved portable-verification recertification."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.models import FrozenModel, require_sha256, require_utc


class VerificationContractApprovalRecord(FrozenModel):
    """Immutable human approval bound to one verification-contract revision."""

    approval_type: Literal["VERIFICATION_CONTRACT_REVISION"]
    revision_id: str = Field(min_length=1)
    revision_hash: str = Field(min_length=64, max_length=64)
    decision: Literal["APPROVED"]
    actor: str = Field(min_length=1)
    purpose: str = Field(min_length=1)
    decided_at: datetime
    exact_statement: str = Field(min_length=1)

    _utc_decided_at = field_validator("decided_at")(require_utc)
    _sha256_revision_hash = field_validator("revision_hash")(require_sha256)


class CORA05BRecertificationRecord(FrozenModel):
    """Typed final certification without erasing the original verifier result."""

    certification_id: str = Field(min_length=1)
    execution_job_id: str = Field(min_length=1)
    execution_blueprint_id: str = Field(min_length=1)
    execution_blueprint_hash: str = Field(min_length=64, max_length=64)
    verification_contract_revision_id: str = Field(min_length=1)
    verification_contract_revision_hash: str = Field(min_length=64, max_length=64)
    human_approval_record: VerificationContractApprovalRecord
    original_verifier_result: Literal["PASS", "FAIL"]
    portable_verifier_result: Literal["PASS", "FAIL"]
    cross_platform_result: Literal["PASS", "FAIL"]
    scientific_criteria_changed: bool
    evidence_representation_changed: bool
    workload_rerun_required: bool
    certification_status: Literal["PASS", "FAIL"]
    certified_at: datetime
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _utc_certified_at = field_validator("certified_at")(require_utc)
    _sha256_execution_blueprint_hash = field_validator("execution_blueprint_hash")(require_sha256)
    _sha256_revision_hash = field_validator("verification_contract_revision_hash")(require_sha256)
    _sha256_canonical_hash = field_validator("canonical_hash")(require_sha256)

    @model_validator(mode="after")
    def _approval_binding(self) -> "CORA05BRecertificationRecord":
        approval = self.human_approval_record
        if approval.revision_id != self.verification_contract_revision_id:
            raise ValueError("human approval revision ID does not match certification")
        if approval.revision_hash != self.verification_contract_revision_hash:
            raise ValueError("human approval revision hash does not match certification")
        if self.certification_status == "PASS" and (
            self.original_verifier_result != "FAIL"
            or self.portable_verifier_result != "PASS"
            or self.cross_platform_result != "PASS"
            or self.scientific_criteria_changed
            or self.workload_rerun_required
        ):
            raise ValueError("PASS certification has inconsistent verification results")
        return self


def recertification_hash(record: CORA05BRecertificationRecord) -> str:
    """Hash the canonical record payload excluding its self-referential hash."""

    return sha256_digest(record.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_recertification_hash(record: CORA05BRecertificationRecord) -> None:
    expected = recertification_hash(record)
    if record.canonical_hash != expected:
        raise ValueError(f"recertification hash mismatch: expected {expected}, got {record.canonical_hash}")
