from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from cora.providers.mn5_slurm.execution_governance import (
    _allocated_node_from_scontrol,
    _scontrol_field,
)
from cora.reporting.certification import _scheduler_facts, certify_collected_run
from cora.reporting.collector import CollectedRunEvidence
from cora.reporting.models import (
    CertificationManifest,
    CertificationStatus,
    CORAReport,
    EvidenceIndex,
    ReportVisibility,
    certification_hash,
    evidence_index_hash,
    report_hash,
)
from cora.reporting.report_generator import inspect_latest_report


NOW = datetime(2026, 11, 26, 12, 0, tzinfo=timezone.utc)
RUN_ID = "scheduler-regression-run"
SPEC_HASH = "a" * 64
READINESS_HASH = "b" * 64
AUTH_RESULT_HASH = "c" * 64
SCRIPT_HASH = "d" * 64
APPROVAL_HASH = "e" * 64
RESULT_HASH = "f" * 64
TARGET_HASH = "1" * 64


def _action(*, stdout: str = "", return_code: int = 0, status: str = "PASS", stderr: str = "") -> dict[str, object]:
    return {"stdout": stdout, "stderr": stderr, "return_code": return_code, "status": status}


def _sacct(node: str) -> str:
    return "|".join(("42", "cora", "COMPLETED", "0:0", "00:00:17", "x", "x", "x", "x", "x", "x", node))


def _status(
    *,
    typed_node: str = "nodeA",
    sacct_node: str = "nodeA",
    scontrol_node: str | None = "nodeA",
    aged_out: bool = False,
) -> dict[str, object]:
    scontrol_stdout = (
        "JobId=42 JobState=COMPLETED ExitCode=0:0 RunTime=00:00:17\n"
        f"ReqNodeList=(null) ExcNodeList=(null) NodeList={scontrol_node}"
        if scontrol_node is not None
        else "JobId=42 JobState=COMPLETED ExitCode=0:0 RunTime=00:00:17\nReqNodeList=(null) ExcNodeList=(null)"
    )
    observation = {
        "job_id": "42",
        "sacct": _action(stdout=_sacct(sacct_node)),
        "scontrol": _action(
            stdout="" if aged_out else scontrol_stdout,
            return_code=1 if aged_out else 0,
            status="BLOCKED" if aged_out else "PASS",
            stderr="slurm_load_jobs error: Invalid job id specified" if aged_out else "",
        ),
        "squeue": _action(
            stdout="",
            return_code=1 if aged_out else 0,
            status="BLOCKED" if aged_out else "PASS",
            stderr="slurm_load_jobs error: Invalid job id specified" if aged_out else "",
        ),
    }
    return {
        "job_id": "42",
        "scheduler_state": "COMPLETED",
        "exit_code": "0:0",
        "elapsed": "00:00:17",
        "node_list": typed_node,
        "scheduler_observation": observation,
    }


def _selected(*, typed_node: str = "nodeA", sacct_node: str = "nodeA", scontrol_node: str | None = "nodeA", aged_out: bool = False) -> dict[str, object]:
    spec = {
        "specification_id": "spec",
        "canonical_hash": SPEC_HASH,
        "rendered_script_sha256": SCRIPT_HASH,
        "artifact_binding": {
            "conversion_status": "SUCCEEDED",
            "staging_status": "SUCCEEDED",
            "target_verification_status": "PASS",
            "target_sif_sha256": TARGET_HASH,
        },
        "output_locations": {"container_output": "/approved/output"},
        "provider_validation_report": {"observations": [{"capability": "scheduler"}]},
    }
    readiness = {
        "readiness_id": "readiness",
        "canonical_hash": READINESS_HASH,
        "specification_id": "spec",
        "specification_hash": SPEC_HASH,
    }
    approval_request = {"request_id": "request", "canonical_hash": APPROVAL_HASH}
    authorization_result = {
        "status": "AUTHORIZED",
        "authorization_id": "auth",
        "specification_id": "spec",
        "specification_hash": SPEC_HASH,
        "readiness_hash": READINESS_HASH,
        "script_sha256": SCRIPT_HASH,
    }
    submission = {
        "run_id": RUN_ID,
        "status": "SUBMITTED",
        "attempt_id": "attempt",
        "authorization_id": "auth",
        "approval_request_id": "request",
        "approval_request_hash": APPROVAL_HASH,
        "specification_id": "spec",
        "specification_hash": SPEC_HASH,
        "readiness_id": "readiness",
        "readiness_hash": READINESS_HASH,
        "script_sha256": SCRIPT_HASH,
        "job_id": "42",
    }
    result = {
        "result_id": "result",
        "canonical_hash": RESULT_HASH,
        "run_id": RUN_ID,
        "verification_status": "PASS",
        "findings": [],
        "rank_summaries": [
            {"rank": 0, "status": "COMPLETED", "gradient_sync": {"passed": True}, "parameter_sync": {"passed": True}},
            {"rank": 1, "status": "COMPLETED", "gradient_sync": {"passed": True}, "parameter_sync": {"passed": True}},
        ],
    }
    output_names = ("rank_0_summary.json", "rank_1_summary.json", "training_summary.json", "slurm-42.out", "slurm-42.err")
    artifacts = [{"relative_path": name, "status": "PASS", "file_type": "regular file", "symlink": False, "sha256": "2" * 64} for name in output_names]
    artifact_verification = {
        "overall_status": "PASS",
        "run_id": RUN_ID,
        "job_id": "42",
        "output_directory": "/approved/output",
        "remote_host": "target",
        "remote_user": "operator",
        "specification_id": "spec",
        "specification_hash": SPEC_HASH,
        "script_sha256": SCRIPT_HASH,
        "readiness_id": "readiness",
        "readiness_hash": READINESS_HASH,
        "authorization_id": "auth",
        "authorization_hash": AUTH_RESULT_HASH,
        "submission_attempt_id": "attempt",
        "scientific_result_id": "result",
        "scientific_result_hash": RESULT_HASH,
        "scientific_verification_status": "PASS",
        "artifacts": artifacts,
    }
    return {
        "execution_specification": spec,
        "final_readiness": readiness,
        "execution_approval_request": approval_request,
        "execution_authorization": {"authorization_id": "auth"},
        "execution_authorization_result": {**authorization_result, "canonical_hash": AUTH_RESULT_HASH},
        "submission": submission,
        "status": _status(typed_node=typed_node, sacct_node=sacct_node, scontrol_node=scontrol_node, aged_out=aged_out),
        "result": result,
        "preparation_evidence": {"status": "SUCCEEDED", "sif_verification": "PASS"},
        "staging_evidence": {"status": "SUCCEEDED"},
        "staging_verification": {"status": "PASS", "target_sha256": TARGET_HASH},
        "artifact_verification": artifact_verification,
    }


def _assessment(selected: dict[str, object]):
    collected = CollectedRunEvidence(
        run_path=Path("/isolated-fixture"),
        run_id=RUN_ID,
        selected_paths={},
        selected=selected,
        records=(),
        findings=(),
    )
    index = EvidenceIndex(run_id=RUN_ID, generated_at=NOW)
    return certify_collected_run(collected, index)


def test_historical_req_node_list_is_not_allocated_node():
    text = "ReqNodeList=(null) ExcNodeList=(null) JobState=COMPLETED NodeList=nodeA"
    assert _allocated_node_from_scontrol(text) == "nodeA"
    assert _scontrol_field(text, "ReqNodeList") == "(null)"
    assert _scontrol_field(text, "ExcNodeList") == "(null)"


def test_exact_node_list_at_line_start_and_multiline_output():
    assert _allocated_node_from_scontrol("NodeList=nodeA") == "nodeA"
    assert _allocated_node_from_scontrol("JobState=COMPLETED\nNodeList=nodeB") == "nodeB"


def test_multiple_node_expression_is_preserved():
    assert _allocated_node_from_scontrol("NodeList=node[001-004]") == "node[001-004]"
    assert _allocated_node_from_scontrol("NodeList=nodeA,nodeB") == "nodeA,nodeB"


def test_nodes_alias_is_exact_and_does_not_match_node_list_prefix():
    assert _allocated_node_from_scontrol("Nodes=nodeA,nodeB") == "nodeA,nodeB"
    assert _scontrol_field("ReqNodeList=(null)", "Nodes") is None


def test_missing_node_list_returns_none_for_accounting_fallback():
    assert _allocated_node_from_scontrol("JobId=42 ReqNodeList=(null) ExcNodeList=(null)") is None
    facts = _scheduler_facts(_status(typed_node="nodeA", sacct_node="nodeA", scontrol_node=None))
    assert facts["node_list"] == "nodeA"
    assert "SCONTROL_JOB_RECORD_MISSING_OR_MALFORMED" in facts["scheduler_findings"]


def test_placeholder_node_cannot_certify_terminal_execution():
    assessment = _assessment(_selected(typed_node="(null)"))
    criterion = next(item for item in assessment.criteria if item.name == "slurm_execution")
    assert criterion.status == "FAIL"
    assert assessment.manifest.status is CertificationStatus.FAILED
    assert "SACCT_NODE_MISMATCH" in criterion.message
    assert "SCONTROL_NODE_MISMATCH" in assessment.manifest.unresolved_findings


def test_genuine_sacct_scontrol_disagreement_remains_blocked():
    assessment = _assessment(_selected(typed_node="nodeA", sacct_node="nodeA", scontrol_node="nodeB"))
    criterion = next(item for item in assessment.criteria if item.name == "slurm_execution")
    assert criterion.status == "FAIL"
    assert "SCONTROL_NODE_MISMATCH" in assessment.scheduler_facts["scheduler_findings"]
    assert "SCHEDULER_SOURCE_NODE_CONFLICT" in assessment.scheduler_facts["scheduler_findings"]


def test_aged_out_active_queries_use_valid_accounting_fallback():
    facts = _scheduler_facts(_status(aged_out=True))
    assert facts["scheduler_evidence_valid"] is True
    assert facts["state_from_sacct"] == "COMPLETED"
    assert facts["node_from_sacct"] == "nodeA"


def test_identity_binding_failure_remains_rejected():
    selected = _selected()
    selected["submission"]["specification_hash"] = "9" * 64  # type: ignore[index]
    assessment = _assessment(selected)
    criterion = next(item for item in assessment.criteria if item.name == "slurm_execution")
    assert criterion.status == "FAIL"


def test_missing_output_artifact_remains_rejected():
    selected = _selected()
    selected["artifact_verification"]["artifacts"] = selected["artifact_verification"]["artifacts"][:-1]  # type: ignore[index]
    assessment = _assessment(selected)
    criterion = next(item for item in assessment.criteria if item.name == "scientific_output_integrity")
    assert criterion.status == "FAIL"


def _write_valid_report(root: Path, revision: int, status: CertificationStatus) -> None:
    output = root / "reports" / RUN_ID / f"report-r{revision:03d}-{'a' if revision == 1 else 'b' * 16}"
    output.mkdir(parents=True)
    unsigned_report = CORAReport(
        report_id=output.name,
        report_revision=revision,
        run_id=RUN_ID,
        generated_at=NOW,
        visibility=ReportVisibility.PRIVATE_INTERNAL,
        certification_status=status,
        executive_summary={},
        workload_specification={},
        kubernetes_source={},
        semantic_analysis={},
        orchestration_mapping={},
        mn5_execution={},
        governance_and_provenance={},
        execution_evidence={},
        scientific_verification={},
        evidence_index_hash="0" * 64,
    )
    report = unsigned_report.model_copy(update={"canonical_hash": report_hash(unsigned_report)})
    index_unsigned = EvidenceIndex(run_id=RUN_ID, generated_at=NOW)
    index = index_unsigned.model_copy(update={"canonical_hash": evidence_index_hash(index_unsigned)})
    report = report.model_copy(update={"evidence_index_hash": index.canonical_hash})
    report = report.model_copy(update={"canonical_hash": report_hash(report)})
    cert_unsigned = CertificationManifest(
        certification_id=f"cert-{revision}",
        report_id=report.report_id,
        run_id=RUN_ID,
        status=status,
        report_hash=report.canonical_hash,
        evidence_index_hash=index.canonical_hash,
        certified_at=NOW,
    )
    cert = cert_unsigned.model_copy(update={"canonical_hash": certification_hash(cert_unsigned)})
    (output / "report.json").write_text(json.dumps(report.model_dump(mode="json")), encoding="utf-8")
    (output / "evidence-index.json").write_text(json.dumps(index.model_dump(mode="json")), encoding="utf-8")
    (output / "certification-manifest.json").write_text(json.dumps(cert.model_dump(mode="json")), encoding="utf-8")


def test_latest_valid_report_is_selected_by_revision_not_status(tmp_path: Path):
    _write_valid_report(tmp_path, 1, CertificationStatus.CERTIFIED)
    _write_valid_report(tmp_path, 2, CertificationStatus.FAILED)
    bundle = inspect_latest_report(tmp_path / RUN_ID, output_root=tmp_path / "reports")
    assert bundle.report.report_revision == 2
    assert bundle.certification.status is CertificationStatus.FAILED
