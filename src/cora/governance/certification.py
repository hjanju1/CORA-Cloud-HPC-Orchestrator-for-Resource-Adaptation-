"""Final Round-2 certification and release-freeze governance records."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.models import FrozenModel, require_sha256, require_utc


class Round2ReleaseApprovalRecord(FrozenModel):
    """Immutable human approval bound to one exact Round-2 candidate hash."""

    approval_type: Literal["ROUND2_RELEASE_CANDIDATE"]
    release_candidate_id: str = Field(min_length=1)
    release_candidate_hash: str = Field(min_length=64, max_length=64)
    actor: str = Field(min_length=1)
    decision: Literal["APPROVED"]
    purpose: str = Field(min_length=1)
    decided_at: datetime
    exact_statement: str = Field(min_length=1)

    _utc_decided_at = field_validator("decided_at")(require_utc)
    _sha256_release_candidate_hash = field_validator("release_candidate_hash")(require_sha256)


class CoraRound2Certification(FrozenModel):
    """Immutable final certification for the approved Round-2 release."""

    certification_id: str = Field(min_length=1)
    schema_version: str = "cora.round2-certification/v1"
    release_candidate_id: str = Field(min_length=1)
    release_candidate_hash: str = Field(min_length=64, max_length=64)
    release_approval_ref: str = Field(min_length=1)
    release_approval_record: Round2ReleaseApprovalRecord
    cora05b_recertification_id: str = Field(min_length=1)
    cora05b_recertification_hash: str = Field(min_length=64, max_length=64)
    semantic_evidence_revision_id: str = Field(min_length=1)
    semantic_evidence_revision_hash: str = Field(min_length=64, max_length=64)
    verification_contract_revision_id: str = Field(min_length=1)
    verification_contract_revision_hash: str = Field(min_length=64, max_length=64)
    semantic_class_coverage: dict[str, str]
    pipeline_validation: dict[str, str]
    feasibility_validation: dict[str, str]
    governance_validation: dict[str, str]
    state_machine_validation: dict[str, str]
    failure_path_validation: dict[str, str]
    portability_validation: dict[str, str]
    verification_validation: dict[str, str]
    provenance_validation: dict[str, str]
    security_validation: dict[str, str]
    scope: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()
    evidence_manifest_ref: str = Field(min_length=1)
    test_summary: dict[str, str]
    real_execution_summary: dict[str, str]
    certification_status: Literal["PASS", "FAIL"]
    round2_complete: bool
    round2_frozen: bool
    certified_at: datetime
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _utc_certified_at = field_validator("certified_at")(require_utc)
    _sha256_release_candidate_hash = field_validator("release_candidate_hash")(require_sha256)
    _sha256_cora05b_hash = field_validator("cora05b_recertification_hash")(require_sha256)
    _sha256_semantic_revision_hash = field_validator("semantic_evidence_revision_hash")(require_sha256)
    _sha256_verification_revision_hash = field_validator("verification_contract_revision_hash")(require_sha256)
    _sha256_canonical_hash = field_validator("canonical_hash")(require_sha256)

    @model_validator(mode="after")
    def _approval_and_freeze_binding(self) -> "CoraRound2Certification":
        approval = self.release_approval_record
        if approval.release_candidate_id != self.release_candidate_id:
            raise ValueError("release approval candidate ID does not match certification")
        if approval.release_candidate_hash != self.release_candidate_hash:
            raise ValueError("release approval candidate hash does not match certification")
        if self.certification_status == "PASS" and not (self.round2_complete and self.round2_frozen):
            raise ValueError("PASS certification must be complete and frozen")
        return self


def round2_certification_hash(certification: CoraRound2Certification) -> str:
    """Hash the certification payload excluding its self-referential hash."""

    return sha256_digest(certification.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_round2_certification_hash(certification: CoraRound2Certification) -> None:
    """Validate the canonical hash stored on a final certification."""

    expected = round2_certification_hash(certification)
    if certification.canonical_hash != expected:
        raise ValueError(f"Round-2 certification hash mismatch: expected {expected}, got {certification.canonical_hash}")
