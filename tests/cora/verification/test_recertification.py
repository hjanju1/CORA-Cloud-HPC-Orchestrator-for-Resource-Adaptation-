from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from cora.verification.recertification import (
    CORA05BRecertificationRecord,
    VerificationContractApprovalRecord,
    assert_recertification_hash,
    recertification_hash,
)


REVISION_ID = "verification-contract-p0c-portable-topology-v2"
REVISION_HASH = "2" * 64


def _record() -> CORA05BRecertificationRecord:
    approval = VerificationContractApprovalRecord(
        approval_type="VERIFICATION_CONTRACT_REVISION",
        revision_id=REVISION_ID,
        revision_hash=REVISION_HASH,
        decision="APPROVED",
        actor="Hafiza Kanwal Janjua",
        purpose="CORA-05B-R10 recertification",
        decided_at=datetime(2026, 10, 27, tzinfo=timezone.utc),
        exact_statement="approve verification contract revision",
    )
    unsigned = CORA05BRecertificationRecord(
        certification_id="cora05b-recertification-test",
        execution_job_id="48135285",
        execution_blueprint_id="blueprint-execution-cora05a-p0c-r7-writable-output-v1",
        execution_blueprint_hash="3" * 64,
        verification_contract_revision_id=REVISION_ID,
        verification_contract_revision_hash=REVISION_HASH,
        human_approval_record=approval,
        original_verifier_result="FAIL",
        portable_verifier_result="PASS",
        cross_platform_result="PASS",
        scientific_criteria_changed=False,
        evidence_representation_changed=True,
        workload_rerun_required=False,
        certification_status="PASS",
        certified_at=datetime(2026, 10, 27, tzinfo=timezone.utc),
    )
    return unsigned.model_copy(update={"canonical_hash": recertification_hash(unsigned)})


def test_recertification_hash_is_canonical_and_verifiable() -> None:
    record = _record()
    assert record.canonical_hash == recertification_hash(record)
    assert_recertification_hash(record)


def test_approval_revision_must_bind_to_certification() -> None:
    record = _record()
    payload = record.model_dump(mode="python")
    payload["verification_contract_revision_id"] = "different-revision"
    payload["canonical_hash"] = None
    with pytest.raises(ValidationError):
        CORA05BRecertificationRecord.model_validate(payload)


def test_pass_certification_keeps_original_failure_distinct() -> None:
    record = _record()
    assert record.original_verifier_result == "FAIL"
    assert record.portable_verifier_result == "PASS"
    assert record.cross_platform_result == "PASS"
