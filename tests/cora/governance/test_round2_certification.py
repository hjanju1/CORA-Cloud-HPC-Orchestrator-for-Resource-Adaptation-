from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from cora.governance import (
    CoraRound2Certification,
    Round2ReleaseApprovalRecord,
    assert_round2_certification_hash,
    round2_certification_hash,
)


NOW = datetime(2026, 10, 27, tzinfo=timezone.utc)
RELEASE_ID = "round2-release-candidate-test"
RELEASE_HASH = "a" * 64


def _certification() -> CoraRound2Certification:
    approval = Round2ReleaseApprovalRecord(
        approval_type="ROUND2_RELEASE_CANDIDATE",
        release_candidate_id=RELEASE_ID,
        release_candidate_hash=RELEASE_HASH,
        actor="human-reviewer",
        decision="APPROVED",
        purpose="CORA-06C final certification",
        decided_at=NOW,
        exact_statement="approve exact Round-2 release candidate",
    )
    unsigned = CoraRound2Certification(
        certification_id="round2-certification-test",
        release_candidate_id=RELEASE_ID,
        release_candidate_hash=RELEASE_HASH,
        release_approval_ref="approval.json",
        release_approval_record=approval,
        cora05b_recertification_id="cora05b-test",
        cora05b_recertification_hash="b" * 64,
        semantic_evidence_revision_id="semantic-evidence-test-v1",
        semantic_evidence_revision_hash="c" * 64,
        verification_contract_revision_id="verification-contract-test-v1",
        verification_contract_revision_hash="d" * 64,
        semantic_class_coverage={"p0a": "FIXED_INDEPENDENT"},
        pipeline_validation={"pipeline": "PASS"},
        feasibility_validation={"feasibility": "PASS"},
        governance_validation={"governance": "PASS"},
        state_machine_validation={"state_machine": "PASS"},
        failure_path_validation={"fail_closed": "PASS"},
        portability_validation={"portability": "PASS"},
        verification_validation={"verification": "PASS"},
        provenance_validation={"provenance": "PASS"},
        security_validation={"security": "PASS"},
        evidence_manifest_ref="manifest.json",
        test_summary={"core": "174 passed"},
        real_execution_summary={"SBATCH_ATTEMPTS_CORA06C": "0"},
        certification_status="PASS",
        round2_complete=True,
        round2_frozen=True,
        certified_at=NOW,
    )
    return unsigned.model_copy(update={"canonical_hash": round2_certification_hash(unsigned)})


def test_round2_certification_hash_is_canonical_and_verifiable() -> None:
    certification = _certification()
    assert certification.canonical_hash == round2_certification_hash(certification)
    assert_round2_certification_hash(certification)


def test_release_approval_must_bind_to_candidate() -> None:
    certification = _certification()
    payload = certification.model_dump(mode="python")
    payload["release_candidate_id"] = "different-candidate"
    payload["canonical_hash"] = None
    with pytest.raises(ValidationError):
        CoraRound2Certification.model_validate(payload)


def test_pass_certification_requires_complete_freeze() -> None:
    certification = _certification()
    payload = certification.model_dump(mode="python")
    payload["round2_frozen"] = False
    payload["canonical_hash"] = None
    with pytest.raises(ValidationError, match="complete and frozen"):
        CoraRound2Certification.model_validate(payload)
