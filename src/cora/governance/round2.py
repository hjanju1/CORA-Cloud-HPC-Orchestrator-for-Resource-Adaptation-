"""Round-2 semantic-revision promotion and release-candidate governance."""

from __future__ import annotations

from datetime import datetime
from enum import Enum

from pydantic import Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.enums import ApprovalDecision
from cora.core.models import FrozenModel, require_sha256, require_utc
from cora.semantics import SemanticEvidenceRevision, semantic_evidence_revision_hash


class SemanticRevisionPromotionStatus(str, Enum):
    PROPOSED = "PROPOSED"
    APPROVED_FOR_RUNTIME_REASONING = "APPROVED_FOR_RUNTIME_REASONING"


class SemanticRevisionApprovalRecord(FrozenModel):
    approval_type: str = "SEMANTIC_EVIDENCE_REVISION"
    revision_id: str = Field(min_length=1)
    revision_hash: str = Field(min_length=64, max_length=64)
    actor: str = Field(min_length=1)
    decision: ApprovalDecision
    purpose: str = Field(min_length=1)
    decided_at: datetime
    statement: str = Field(min_length=1)

    _utc_decided_at = field_validator("decided_at")(require_utc)
    _sha256_revision_hash = field_validator("revision_hash")(require_sha256)


class SemanticRevisionPromotion(FrozenModel):
    revision_id: str = Field(min_length=1)
    revision_hash: str = Field(min_length=64, max_length=64)
    status: SemanticRevisionPromotionStatus
    approved_by: str = Field(min_length=1)
    approved_at: datetime
    semantic_evidence_can_authorize_execution: bool = False

    _utc_approved_at = field_validator("approved_at")(require_utc)
    _sha256_revision_hash = field_validator("revision_hash")(require_sha256)


def promote_semantic_revision(
    revision: SemanticEvidenceRevision,
    approval: SemanticRevisionApprovalRecord,
) -> SemanticRevisionPromotion:
    """Promote only the exact approved revision for reasoning, never execution."""

    expected_hash = semantic_evidence_revision_hash(revision.model_copy(update={"canonical_hash": None}))
    if revision.canonical_hash != expected_hash:
        raise ValueError("semantic evidence revision canonical hash is invalid")
    if approval.revision_id != revision.revision_id:
        raise ValueError("semantic revision approval references a different revision")
    if approval.revision_hash != expected_hash:
        raise ValueError("semantic revision approval hash does not match the revision")
    if approval.decision is not ApprovalDecision.APPROVED:
        raise ValueError("semantic revision is not approved")
    return SemanticRevisionPromotion(
        revision_id=revision.revision_id,
        revision_hash=expected_hash,
        status=SemanticRevisionPromotionStatus.APPROVED_FOR_RUNTIME_REASONING,
        approved_by=approval.actor,
        approved_at=approval.decided_at,
    )


class CoraRound2ReleaseCandidate(FrozenModel):
    release_candidate_id: str = Field(min_length=1)
    schema_version: str = "cora.round2-release-candidate/v1"
    cora05b_certification_ref: str = Field(min_length=1)
    semantic_evidence_revision_ref: str = Field(min_length=1)
    semantic_class_coverage: dict[str, str]
    pipeline_validation: dict[str, str]
    governance_validation: dict[str, str]
    state_machine_validation: dict[str, str]
    failure_path_validation: dict[str, str]
    verification_portability_validation: dict[str, str]
    security_validation: dict[str, str]
    known_limitations: tuple[str, ...] = ()
    round2_scope: tuple[str, ...] = ()
    test_summary: dict[str, str]
    evidence_manifest_ref: str = Field(min_length=1)
    status: str = "AWAITING_HUMAN_APPROVAL"
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _sha256_canonical_hash = field_validator("canonical_hash")(require_sha256)


def round2_release_candidate_hash(candidate: CoraRound2ReleaseCandidate) -> str:
    return sha256_digest(candidate.model_dump(mode="python", exclude={"canonical_hash"}))


class Round2EvidenceManifestEntry(FrozenModel):
    path: str = Field(min_length=1)
    sha256: str = Field(min_length=64, max_length=64)
    role: str = Field(min_length=1)
    immutable: bool = True

    _sha256_entry = field_validator("sha256")(require_sha256)


class Round2EvidenceManifest(FrozenModel):
    manifest_id: str = Field(min_length=1)
    entries: tuple[Round2EvidenceManifestEntry, ...] = Field(min_length=1)
    complete: bool = True
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _sha256_canonical_hash = field_validator("canonical_hash")(require_sha256)


def round2_evidence_manifest_hash(manifest: Round2EvidenceManifest) -> str:
    return sha256_digest(manifest.model_dump(mode="python", exclude={"canonical_hash"}))
