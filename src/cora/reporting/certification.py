"""Certification decisions derived from validated local evidence."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .collector import CollectedRunEvidence
from .models import (
    CertificationCriterion,
    CertificationManifest,
    CertificationStatus,
    EvidenceIndex,
    certification_hash,
)


@dataclass(frozen=True)
class CertificationAssessment:
    manifest: CertificationManifest
    criteria: tuple[CertificationCriterion, ...]
    scheduler_facts: dict[str, Any]
    limitations: tuple[str, ...]


def _fact(text: str, pattern: str, value: str) -> str | None:
    match = re.search(pattern, text, re.MULTILINE)
    return match.group(value) if match else None


def _scheduler_facts(status: dict[str, Any] | None) -> dict[str, Any]:
    if not status:
        return {}
    job_id = str(status.get("job_id", ""))
    observation = status.get("scheduler_observation", {})
    facts: dict[str, Any] = {
        "job_id": job_id,
        "scheduler_state": status.get("scheduler_state"),
        "exit_code": status.get("exit_code"),
        "elapsed": status.get("elapsed"),
        "node_list": status.get("node_list"),
        "requested_resources": status.get("requested_resources", {}),
    }
    findings: list[str] = []
    source_records: list[dict[str, str | None]] = []
    observation_job_id = str(observation.get("job_id", ""))
    if observation_job_id != job_id:
        findings.append("SCHEDULER_OBSERVATION_JOB_ID_MISMATCH")

    def action(name: str) -> dict[str, Any]:
        value = observation.get(name, {})
        return value if isinstance(value, dict) else {}

    def successful_action(name: str) -> dict[str, Any] | None:
        value = action(name)
        if value.get("return_code") != 0:
            return None
        if value.get("status") not in {None, "PASS"}:
            findings.append(f"{name.upper()}_STATUS_INVALID")
            return None
        return value

    def usable(value: str | None) -> bool:
        return bool(value and value not in {"(null)", "N/A", "UNKNOWN", "None"})

    sacct_action = successful_action("sacct")
    if sacct_action is not None:
        main_line = next(
            (line.strip() for line in str(sacct_action.get("stdout", "")).splitlines()
             if line.strip().split("|", 1)[0] == job_id),
            "",
        )
        columns = main_line.split("|") if main_line else []
        if len(columns) < 12:
            findings.append("SACCT_MAIN_JOB_RECORD_MISSING_OR_MALFORMED")
        else:
            record = {
                "source": "sacct",
                "job_id": columns[0],
                "state": columns[2],
                "exit_code": columns[3],
                "elapsed": columns[4],
                "node": columns[11],
            }
            if not all(usable(record[key]) for key in ("job_id", "state", "exit_code", "node")):
                findings.append("SACCT_MAIN_JOB_RECORD_INCOMPLETE")
            else:
                source_records.append(record)

    scontrol_action = successful_action("scontrol")
    if scontrol_action is not None:
        scontrol = str(scontrol_action.get("stdout", ""))
        record = {
            "source": "scontrol",
            "job_id": _fact(scontrol, r"JobId=(?P<value>[^\s]+)", "value") or observation_job_id,
            "state": _fact(scontrol, r"JobState=(?P<value>[^\s]+)", "value"),
            "exit_code": _fact(scontrol, r"ExitCode=(?P<value>[^\s]+)", "value"),
            "elapsed": _fact(scontrol, r"RunTime=(?P<value>[^\s]+)", "value"),
            "node": _fact(scontrol, r"(?:^|\s)NodeList=(?P<value>[^\s]+)", "value"),
        }
        if not all(usable(record[key]) for key in ("job_id", "state", "exit_code", "node")):
            findings.append("SCONTROL_JOB_RECORD_MISSING_OR_MALFORMED")
        else:
            source_records.append(record)

    # squeue is optional for completed jobs, but a successful contradictory
    # active-record observation must not be silently ignored.
    squeue_action = successful_action("squeue")
    if squeue_action is not None and str(squeue_action.get("stdout", "")).strip():
        columns = str(squeue_action.get("stdout", "")).strip().splitlines()[0].split("|")
        if len(columns) < 3 or not usable(columns[0]) or not usable(columns[2]):
            findings.append("SQUEUE_JOB_RECORD_MISSING_OR_MALFORMED")
        else:
            source_records.append({
                "source": "squeue",
                "job_id": observation_job_id,
                "state": columns[0],
                "exit_code": None,
                "elapsed": columns[3] if len(columns) > 3 else None,
                "node": columns[2],
            })

    for record in source_records:
        source = str(record["source"])
        for key, expected in (
            ("job_id", job_id),
            ("state", status.get("scheduler_state")),
            ("exit_code", status.get("exit_code")),
            ("node", status.get("node_list")),
        ):
            observed = record.get(key)
            if observed is not None and expected is not None and observed != str(expected):
                findings.append(f"{source.upper()}_{key.upper()}_MISMATCH")

    for key, label in (("job_id", "JOB_ID"), ("state", "STATE"), ("exit_code", "EXIT_CODE"), ("node", "NODE")):
        values = {str(record[key]) for record in source_records if record.get(key) is not None}
        if len(values) > 1:
            findings.append(f"SCHEDULER_SOURCE_{label}_CONFLICT")

    for record in source_records:
        source = str(record["source"])
        facts[f"state_from_{source}"] = record.get("state")
        facts[f"exit_from_{source}"] = record.get("exit_code")
        facts[f"node_from_{source}"] = record.get("node")
        if record.get("job_id") is not None:
            facts[f"job_id_from_{source}"] = record["job_id"]
        if record.get("elapsed") is not None:
            facts[f"elapsed_from_{source}"] = record["elapsed"]

    facts["scheduler_source_records"] = tuple(source_records)
    facts["scheduler_findings"] = tuple(sorted(set(findings)))
    facts["scheduler_evidence_valid"] = bool(source_records) and not findings
    return facts


def _criterion(name: str, status: str, message: str, *evidence: str) -> CertificationCriterion:
    return CertificationCriterion(name=name, status=status, message=message, evidence=tuple(evidence))


def certify_collected_run(collected: CollectedRunEvidence, evidence_index: EvidenceIndex) -> CertificationAssessment:
    selected = collected.selected
    spec = selected.get("execution_specification", {})
    readiness = selected.get("final_readiness", {})
    auth_result = selected.get("execution_authorization_result", {})
    submission = selected.get("submission", {})
    status = selected.get("status", {})
    result = selected.get("result", {})
    artifact = spec.get("artifact_binding", {})
    approval_request = selected.get("execution_approval_request", {})
    prep = selected.get("preparation_evidence", {})
    stage = selected.get("staging_evidence", {})
    target_verification = selected.get("staging_verification", {})
    artifact_verification = selected.get("artifact_verification", {})
    scheduler = _scheduler_facts(status)
    criteria: list[CertificationCriterion] = []
    limitations: list[str] = []
    scheduler_findings = tuple(scheduler.get("scheduler_findings", ()))
    limitations.extend(scheduler_findings)

    invalid_selected = [record.source_path for record in evidence_index.records if record.evidence_role != "inventory" and record.canonical_hash_status == "INVALID"]
    missing_selected = [record.source_path for record in evidence_index.records if record.evidence_role != "inventory" and not record.exists]
    criteria.append(_criterion(
        "evidence_integrity",
        "FAIL" if invalid_selected or missing_selected else "PASS",
        "selected typed evidence has valid canonical hashes" if not invalid_selected and not missing_selected else "selected evidence is missing or contains invalid canonical hashes",
        *(invalid_selected + missing_selected),
    ))

    bindings_ok = bool(
        spec.get("canonical_hash")
        and readiness.get("specification_id") == spec.get("specification_id")
        and readiness.get("specification_hash") == spec.get("canonical_hash")
        and auth_result.get("status") == "AUTHORIZED"
        and auth_result.get("specification_id") == spec.get("specification_id")
        and auth_result.get("specification_hash") == spec.get("canonical_hash")
        and auth_result.get("readiness_hash") == readiness.get("canonical_hash")
        and auth_result.get("script_sha256") == spec.get("rendered_script_sha256")
    )
    criteria.append(_criterion(
        "governance_bindings", "PASS" if bindings_ok else "FAIL",
        "approval and readiness evidence bind to the exact specification and script" if bindings_ok else "approval, readiness, or script bindings are inconsistent",
        "16-execution-specification.json", "16-final-execution-readiness.json", "20-execution-authorization-result.json",
    ))

    artifact_ok = bool(
        artifact.get("conversion_status") == "SUCCEEDED"
        and artifact.get("staging_status") == "SUCCEEDED"
        and artifact.get("target_verification_status") == "PASS"
        and prep.get("status") == "SUCCEEDED"
        and prep.get("sif_verification") == "PASS"
        and stage.get("status") == "SUCCEEDED"
        and target_verification.get("status") == "PASS"
        and target_verification.get("target_sha256") == artifact.get("target_sif_sha256")
    )
    criteria.append(_criterion(
        "artifact_integrity", "PASS" if artifact_ok else "FAIL",
        "conversion, staging, and target SIF verification are complete" if artifact_ok else "artifact preparation or target verification is incomplete",
        "artifact-preparation/*/preparation-evidence.json", "artifact-staging/*/target-verification.json",
    ))

    submission_job_id = str(submission.get("job_id", ""))
    scheduler_node = str(scheduler.get("node_list") or "")
    execution_bindings_ok = bool(
        submission.get("run_id") == collected.run_id
        and status.get("run_id") == collected.run_id
        and submission.get("status") == "SUBMITTED"
        and submission.get("attempt_id") == status.get("attempt_id")
        and submission.get("authorization_id") == auth_result.get("authorization_id")
        and status.get("authorization_id") == auth_result.get("authorization_id")
        and submission.get("approval_request_id") == approval_request.get("request_id")
        and submission.get("approval_request_hash") == approval_request.get("canonical_hash")
        and submission.get("specification_id") == spec.get("specification_id")
        and submission.get("specification_hash") == spec.get("canonical_hash")
        and status.get("specification_id") == spec.get("specification_id")
        and status.get("specification_hash") == spec.get("canonical_hash")
        and submission.get("readiness_id") == readiness.get("readiness_id")
        and submission.get("readiness_hash") == readiness.get("canonical_hash")
        and status.get("readiness_id") == readiness.get("readiness_id")
        and status.get("readiness_hash") == readiness.get("canonical_hash")
        and submission.get("script_sha256") == spec.get("rendered_script_sha256")
        and status.get("job_id") == submission_job_id
    )
    execution_ok = bool(
        execution_bindings_ok
        and submission_job_id.isdigit()
        and scheduler.get("job_id") == submission_job_id
        and scheduler.get("scheduler_evidence_valid") is True
        and scheduler.get("scheduler_state") == "COMPLETED"
        and scheduler.get("exit_code") == "0:0"
        and scheduler_node not in {"", "(null)", "N/A", "UNKNOWN", "None"}
    )
    execution_message = (
        "the governed Slurm job completed successfully with terminal scheduler evidence"
        if execution_ok
        else "terminal Slurm execution evidence is incomplete or unsuccessful"
    )
    if scheduler_findings:
        execution_message += f"; scheduler findings: {', '.join(scheduler_findings)}"
    criteria.append(_criterion(
        "slurm_execution", "PASS" if execution_ok else "FAIL",
        execution_message,
        "execution-submission/*/submission-evidence.json", "execution-status/*/status-evidence.json",
    ))

    ranks = result.get("rank_summaries", [])
    scientific_ok = bool(
        result.get("verification_status") == "PASS"
        and not result.get("findings")
        and len(ranks) == 2
        and {rank.get("rank") for rank in ranks} == {0, 1}
        and all(rank.get("status") == "COMPLETED" for rank in ranks)
        and all(rank.get("gradient_sync", {}).get("passed") is True for rank in ranks)
        and all(rank.get("parameter_sync", {}).get("passed") is True for rank in ranks)
    )
    criteria.append(_criterion(
        "scientific_verification", "PASS" if scientific_ok else "FAIL",
        "both ranks completed and scientific synchronization checks passed" if scientific_ok else "scientific result verification is incomplete or failed",
        "execution-results/*/result-evidence.json",
    ))

    expected_outputs = {"rank_0_summary.json", "rank_1_summary.json", "training_summary.json", f"slurm-{submission.get('job_id', 'UNKNOWN')}.out", f"slurm-{submission.get('job_id', 'UNKNOWN')}.err"}
    verified_items = artifact_verification.get("artifacts", []) if artifact_verification else []
    output_hashes = {item.get("relative_path"): item.get("sha256") for item in verified_items if isinstance(item, dict)}
    artifact_bindings_ok = bool(
        artifact_verification
        and artifact_verification.get("overall_status") == "PASS"
        and artifact_verification.get("run_id") == collected.run_id
        and artifact_verification.get("job_id") == str(submission.get("job_id"))
        and artifact_verification.get("output_directory") == spec.get("output_locations", {}).get("container_output")
        and artifact_verification.get("remote_host") == approval_request.get("target_identity")
        and artifact_verification.get("remote_user") == approval_request.get("control_user")
        and artifact_verification.get("specification_id") == spec.get("specification_id")
        and artifact_verification.get("specification_hash") == spec.get("canonical_hash")
        and artifact_verification.get("script_sha256") == spec.get("rendered_script_sha256")
        and artifact_verification.get("readiness_id") == readiness.get("readiness_id")
        and artifact_verification.get("readiness_hash") == readiness.get("canonical_hash")
        and artifact_verification.get("authorization_id") == selected.get("execution_authorization", {}).get("authorization_id")
        and artifact_verification.get("authorization_hash") == selected.get("execution_authorization_result", {}).get("canonical_hash")
        and artifact_verification.get("submission_attempt_id") == submission.get("attempt_id")
        and artifact_verification.get("scientific_result_id") == result.get("result_id")
        and artifact_verification.get("scientific_result_hash") == result.get("canonical_hash")
        and artifact_verification.get("scientific_verification_status") == "PASS"
        and {item.get("relative_path") for item in verified_items} == expected_outputs
        and all(item.get("status") == "PASS" and item.get("file_type") in {"regular file", "regular empty file"} and not item.get("symlink") for item in verified_items)
        and all(isinstance(item.get("sha256"), str) and len(item["sha256"]) == 64 for item in verified_items)
    )
    if artifact_bindings_ok and expected_outputs <= set(output_hashes):
        output_status = "PASS"
        output_message = "scientific output and Slurm log hashes were independently verified on the target"
    elif artifact_verification:
        output_status = "FAIL"
        output_message = "artifact-verification evidence is stale, incomplete, or mismatched"
        limitations.append("The remote artifact-verification record does not bind to the exact execution evidence, output path, identities, or required file set.")
    else:
        output_status = "UNVERIFIED"
        output_message = "scientific output file hashes are not independently verified in accessible evidence"
        limitations.append("Per-file hashes for the scientific outputs and Slurm logs were not present in accessible CORA evidence; external reference hashes were not used as proof.")
    criteria.append(_criterion("scientific_output_integrity", output_status, output_message, "execution-artifact-verification/*/artifact-verification.json"))

    if collected.findings:
        limitations.extend(collected.findings)
    if not spec.get("provider_validation_report", {}).get("observations"):
        limitations.append("target capability observations are not available in the final specification")

    statuses = {criterion.status for criterion in criteria}
    if "FAIL" in statuses:
        overall = CertificationStatus.FAILED
    elif "UNVERIFIED" in statuses:
        overall = CertificationStatus.PARTIAL
    elif all(criterion.status in {"PASS", "NOT_APPLICABLE"} for criterion in criteria):
        overall = CertificationStatus.CERTIFIED
    else:
        overall = CertificationStatus.UNVERIFIED

    manifest = CertificationManifest(
        certification_id=f"certification-{collected.run_id}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
        report_id="PENDING_REPORT_ID",
        run_id=collected.run_id,
        status=overall,
        criteria=tuple(criteria),
        unresolved_findings=tuple(sorted(set(limitations))),
        report_hash="0" * 64,
        evidence_index_hash=evidence_index.canonical_hash or "0" * 64,
        certified_at=datetime.now(timezone.utc),
    )
    return CertificationAssessment(manifest=manifest, criteria=tuple(criteria), scheduler_facts=scheduler, limitations=tuple(sorted(set(limitations))))
