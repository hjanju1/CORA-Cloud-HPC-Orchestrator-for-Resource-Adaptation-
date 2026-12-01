from datetime import datetime, timezone

import pytest

from cora.core import ApprovalDecision
from cora.governance import (
    CoraRound2ReleaseCandidate,
    Round2EvidenceManifest,
    Round2EvidenceManifestEntry,
    SemanticRevisionApprovalRecord,
    SemanticRevisionPromotionStatus,
    promote_semantic_revision,
    round2_evidence_manifest_hash,
    round2_release_candidate_hash,
)
from cora.semantics import SemanticEvidenceRevision, semantic_evidence_revision_hash


NOW = datetime(2026, 10, 27, tzinfo=timezone.utc)
REVISION_ID = "semantic-evidence-test-v1"


def _revision() -> SemanticEvidenceRevision:
    unsigned = SemanticEvidenceRevision(
        revision_id=REVISION_ID,
        resolution_rules=("missing remains unresolved",),
        source_binding_rules=("bind source",),
        contradiction_rules=("fail closed",),
        staleness_rules=("hash changes stale evidence",),
        anti_leakage_guarantees=("no execution authority",),
        replay_results={"p0b": "PASS"},
    )
    return unsigned.model_copy(update={"canonical_hash": semantic_evidence_revision_hash(unsigned)})


def test_semantic_revision_promotion_requires_exact_approved_hash() -> None:
    revision = _revision()
    approval = SemanticRevisionApprovalRecord(
        revision_id=REVISION_ID,
        revision_hash=revision.canonical_hash,
        actor="human-reviewer",
        decision=ApprovalDecision.APPROVED,
        purpose="CORA-06B",
        decided_at=NOW,
        statement="approve exact semantic revision",
    )
    promoted = promote_semantic_revision(revision, approval)
    assert promoted.status is SemanticRevisionPromotionStatus.APPROVED_FOR_RUNTIME_REASONING
    assert promoted.semantic_evidence_can_authorize_execution is False

    with pytest.raises(ValueError, match="does not match"):
        promote_semantic_revision(
            revision,
            approval.model_copy(update={"revision_hash": "0" * 64}),
        )


def test_round2_release_candidate_hash_is_canonical_and_mutation_sensitive() -> None:
    candidate = CoraRound2ReleaseCandidate(
        release_candidate_id="round2-test",
        cora05b_certification_ref="cora05b:pass",
        semantic_evidence_revision_ref=REVISION_ID,
        semantic_class_coverage={"p0a": "FIXED_INDEPENDENT", "p0b": "DYNAMIC_INDEPENDENT", "p0c": "STATIC_COLLECTIVE"},
        pipeline_validation={"p0a": "PASS", "p0b": "PASS", "p0c": "PASS"},
        governance_validation={"human_selection": "PASS"},
        state_machine_validation={"state_machine": "PASS"},
        failure_path_validation={"fail_closed": "PASS"},
        verification_portability_validation={"p0c": "PASS"},
        security_validation={"real_secrets": "NO"},
        test_summary={"core": "168 passed"},
        evidence_manifest_ref="manifest-test",
    )
    digest = round2_release_candidate_hash(candidate)
    assert len(digest) == 64
    assert digest == round2_release_candidate_hash(candidate)
    changed = candidate.model_copy(update={"status": "CHANGED"})
    assert digest != round2_release_candidate_hash(changed)


def test_round2_evidence_manifest_hash_is_stable() -> None:
    manifest = Round2EvidenceManifest(
        manifest_id="manifest-test",
        entries=(Round2EvidenceManifestEntry(path="evidence/a.json", sha256="a" * 64, role="replay"),),
    )
    assert round2_evidence_manifest_hash(manifest) == round2_evidence_manifest_hash(manifest)
