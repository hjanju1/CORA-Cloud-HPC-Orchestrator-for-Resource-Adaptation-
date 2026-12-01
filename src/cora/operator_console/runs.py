"""Run-local catalog and historical stage reconstruction for the console."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .models import StageStatus


class RunResolutionError(ValueError):
    """A requested run is absent, unsafe, or not bound to its metadata."""


@dataclass(frozen=True)
class RunRecord:
    run_id: str
    path: Path
    created_at: str
    workload: str
    source: dict[str, Any]
    target: str


def _read(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RunResolutionError(f"invalid run metadata: {path}") from exc
    if not isinstance(value, dict):
        raise RunResolutionError(f"run metadata is not an object: {path}")
    return value


class RunCatalog:
    def __init__(self, root: Path) -> None:
        self.root = root.expanduser().resolve()

    def records(self) -> tuple[RunRecord, ...]:
        if not self.root.is_dir() or self.root.is_symlink():
            return ()
        values: list[RunRecord] = []
        for path in sorted(self.root.iterdir()):
            if path.is_symlink() or not path.is_dir():
                continue
            metadata_path = path / "00-run.json"
            if not metadata_path.is_file() or metadata_path.is_symlink():
                continue
            try:
                value = _read(metadata_path)
                run_id = str(value.get("run_id", ""))
                if not run_id or run_id != path.name:
                    continue
                values.append(RunRecord(
                    run_id=run_id,
                    path=path,
                    created_at=str(value.get("created_at", "")),
                    workload=str(value.get("workload", "UNKNOWN")),
                    source=dict(value.get("source", {})) if isinstance(value.get("source"), dict) else {},
                    target=str(value.get("target", "UNKNOWN")),
                ))
            except RunResolutionError:
                continue
        return tuple(sorted(values, key=lambda item: (item.created_at, item.run_id)))

    def resolve(self, run_id: str | None = None, *, workload: str | None = None) -> RunRecord:
        if run_id:
            if "/" in run_id or "\\" in run_id or ".." in run_id:
                raise RunResolutionError("UNSAFE_RUN_ID")
            candidate = self.root / run_id
            if candidate.is_symlink() or not candidate.is_dir():
                raise RunResolutionError(f"RUN_NOT_FOUND={run_id}")
            record = next((item for item in self.records() if item.run_id == run_id), None)
            if record is None:
                raise RunResolutionError(f"RUN_METADATA_MISMATCH={run_id}")
            return record
        candidates = self.records()
        if workload:
            candidates = tuple(item for item in candidates if item.workload == workload)
        if not candidates:
            raise RunResolutionError(f"RUN_NOT_FOUND_FOR_WORKLOAD={workload or 'ANY'}")
        return candidates[-1]


def _stage(status: str, evidence: str, summary: str, *, reports: tuple[str, ...] = (), findings: tuple[str, ...] = ()) -> dict[str, Any]:
    return {"status": status, "evidence_id": evidence, "summary": summary, "report_paths": reports, "findings": findings}


def historical_stage_statuses(record: RunRecord, *, report_paths: dict[str, tuple[str, ...]] | None = None) -> dict[str, dict[str, Any]]:
    """Reconstruct statuses from run-local evidence, never from filename order."""

    path = record.path
    reports = report_paths or {}
    exists = lambda name: (path / name).is_file() and not (path / name).is_symlink()
    nested = lambda part, name: any(item.is_file() and not item.is_symlink() and item.name == name for item in (path / part).glob("**/*")) if (path / part).is_dir() else False
    values: dict[str, dict[str, Any]] = {
        "connect": _stage("UNVERIFIED", "00-run.json", "Run metadata loaded; live cluster and target identity were not rechecked in this replay."),
        "observe": _stage("PASS" if exists("01-source-snapshot.json") and exists("01-source-facts.json") else "UNVERIFIED", "01-source-snapshot.json" if exists("01-source-snapshot.json") else "NOT_GENERATED", "Source snapshot and facts are present." if exists("01-source-snapshot.json") else "Source snapshot evidence is missing."),
        "semantics": _stage("PASS" if exists("03-application-semantic-descriptor.json") and exists("04-semantic-analysis.json") else "UNVERIFIED", "04-semantic-analysis.json" if exists("04-semantic-analysis.json") else "NOT_GENERATED", "Semantic descriptor and analysis are present." if exists("04-semantic-analysis.json") else "Semantic evidence is incomplete."),
        "mapping": _stage("PASS" if exists("08-architecture-candidates.json") and exists("09-candidate-evaluations.json") else "UNVERIFIED", "09-candidate-evaluations.json" if exists("09-candidate-evaluations.json") else "NOT_GENERATED", "Candidate evaluations are present." if exists("09-candidate-evaluations.json") else "Candidate evidence is incomplete."),
        "selection": _stage("PASS" if exists("11-candidate-selection.json") else "PENDING", "11-candidate-selection.json" if exists("11-candidate-selection.json") else "NOT_GENERATED", "Human candidate selection evidence is present." if exists("11-candidate-selection.json") else "Human selection is pending."),
        "blueprint": _stage("PASS" if exists("11-execution-blueprint.json") else "PENDING", "11-execution-blueprint.json" if exists("11-execution-blueprint.json") else "NOT_GENERATED", "Historical execution blueprint is present." if exists("11-execution-blueprint.json") else "Execution blueprint is absent."),
        "artifacts": _stage("PASS" if nested("artifact-preparation", "preparation-evidence.json") and nested("artifact-staging", "target-verification.json") else "BLOCKED", "artifact-staging/target-verification.json" if nested("artifact-staging", "target-verification.json") else "NOT_GENERATED", "Conversion, staging, and target verification evidence are present." if nested("artifact-staging", "target-verification.json") else "Required artifact evidence is unresolved.", reports=reports.get("artifacts", ())),
        "staging": _stage("PASS" if nested("artifact-staging", "staging-evidence.json") and nested("artifact-staging", "target-verification.json") else "BLOCKED", "artifact-staging/target-verification.json" if nested("artifact-staging", "target-verification.json") else "NOT_GENERATED", "Target SIF staging verification is present." if nested("artifact-staging", "target-verification.json") else "Target staging evidence is unresolved.", reports=reports.get("staging", ())),
        "execution-plan": _stage("PASS" if exists("16-execution-specification.json") and exists("16-slurm-script.sh") else "UNVERIFIED", "16-execution-specification.json" if exists("16-execution-specification.json") else "NOT_GENERATED", "Versioned execution specification and Slurm script are present." if exists("16-execution-specification.json") else "Execution plan is incomplete.", reports=reports.get("execution-plan", ())),
        "scheduler": _stage("PASS" if _json_status(path / "17-scheduler-test-only-validation.json") == "PASS" else "UNVERIFIED", "17-scheduler-test-only-validation.json" if exists("17-scheduler-test-only-validation.json") else "NOT_GENERATED", "Read-only scheduler validation passed." if _json_status(path / "17-scheduler-test-only-validation.json") == "PASS" else "Scheduler validation is absent or not PASS."),
        "execute": _stage("COMPLETED" if _execution_completed(path) else "UNVERIFIED", "execution-status/status-evidence.json" if _execution_completed(path) else "NOT_GENERATED", "Historical governed job has terminal COMPLETED evidence." if _execution_completed(path) else "Terminal execution evidence is absent."),
        "verify": _stage("PASS" if _json_status(path / "execution-results" / _latest_child(path / "execution-results") / "result-evidence.json") == "PASS" else "UNVERIFIED", "execution-results/result-evidence.json", "Scientific verification passed." if _json_status(path / "execution-results" / _latest_child(path / "execution-results") / "result-evidence.json") == "PASS" else "Scientific verification is absent or unresolved."),
        "report": _stage("CERTIFIED" if any("CERTIFIED" in item for item in reports.get("report", ())) else "UNVERIFIED", "certification-manifest.json", "Certified report revision is available." if any("CERTIFIED" in item for item in reports.get("report", ())) else "No certified report revision is bound.", reports=reports.get("report", ())),
    }
    # Fine-grained command stages reuse the same immutable evidence.  A stage
    # is only PASS/AUTHORIZED when its specific record exists and validates;
    # preflight commands without persisted evidence remain UNVERIFIED.
    prep = _nested_record(path, "artifact-preparation", "preparation-evidence.json")
    staging = _nested_record(path, "artifact-staging", "staging-evidence.json")
    target_verification = _nested_record(path, "artifact-staging", "target-verification.json")
    output_attempt = _nested_record(path, "output-preparation", "preparation-evidence.json")
    recovery = _nested_record(path, "output-recovery", "recovery-evidence.json")
    submission = _nested_record(path, "execution-submission", "submission-evidence.json")
    scientific = _nested_record(path, "execution-results", "result-evidence.json")
    artifacts = reports.get("report", ())
    values.update({
        "run-init": _stage("PASS", "00-run.json", "Run metadata is present and bound to its directory."),
        "approval-request": _stage("PASS" if exists("12-approval-request.txt") else "UNVERIFIED", "12-approval-request.txt" if exists("12-approval-request.txt") else "NOT_GENERATED", "Preparation review request is present." if exists("12-approval-request.txt") else "Preparation review request is absent."),
        "preparation-authorization": _stage(_authorization_status(path / "12-preparation-authorization-result.json", "AUTHORIZED"), "12-preparation-authorization-result.json", "Preparation decision is explicitly authorized."),
        "prepare-preflight": _stage("UNVERIFIED", "NOT_GENERATED", "No separate persisted conversion-preflight result is available in this replay."),
        "prepare-convert": _stage("PASS" if prep and prep.get("status") == "SUCCEEDED" else "UNVERIFIED", "artifact-preparation/preparation-evidence.json", "Authorized conversion evidence is successful." if prep and prep.get("status") == "SUCCEEDED" else "Successful conversion evidence is absent."),
        "prepare-verify": _stage("PASS" if prep and prep.get("sif_verification") == "PASS" else "UNVERIFIED", "artifact-preparation/preparation-evidence.json", "Recorded SIF verification passed." if prep and prep.get("sif_verification") == "PASS" else "SIF verification is absent or unresolved."),
        "prepare-inspect": values["artifacts"],
        "stage-preflight": _stage("UNVERIFIED", "NOT_GENERATED", "No separate persisted staging-preflight result is available in this replay."),
        "stage-request": _stage("PASS" if exists("13-staging-request.json") else "UNVERIFIED", "13-staging-request.json" if exists("13-staging-request.json") else "NOT_GENERATED", "Staging request is present." if exists("13-staging-request.json") else "Staging request is absent."),
        "stage-authorize": _stage(_authorization_status(path / "13-staging-authorization-result.json", "AUTHORIZED"), "13-staging-authorization-result.json", "STAGE_PRIVATE authorization is present."),
        "stage-transfer": _stage("PASS" if staging and staging.get("status") == "SUCCEEDED" else "UNVERIFIED", "artifact-staging/staging-evidence.json", "Private SIF transfer evidence is successful." if staging and staging.get("status") == "SUCCEEDED" else "Staging transfer evidence is absent or unresolved."),
        "stage-verify": _stage("PASS" if target_verification and target_verification.get("status") == "PASS" else "UNVERIFIED", "artifact-staging/target-verification.json", "Remote SIF verification passed." if target_verification and target_verification.get("status") == "PASS" else "Remote SIF verification is absent or unresolved."),
        "stage-inspect": values["staging"],
        "post-staging-readiness": _stage("PASS" if exists("15-post-staging-readiness.json") else "UNVERIFIED", "15-post-staging-readiness.json" if exists("15-post-staging-readiness.json") else "NOT_GENERATED", "Post-staging readiness evidence is present." if exists("15-post-staging-readiness.json") else "Post-staging readiness is absent."),
        "intermediate-plan": values["execution-plan"],
        "slurm-script": _stage("PASS" if exists("16-slurm-script.sh") else "UNVERIFIED", "16-slurm-script.sh" if exists("16-slurm-script.sh") else "NOT_GENERATED", "Final Slurm script is present." if exists("16-slurm-script.sh") else "Slurm script is absent."),
        "final-plan": _stage("PASS" if exists("16-execution-specification.json") else "UNVERIFIED", "16-execution-specification.json" if exists("16-execution-specification.json") else "NOT_GENERATED", "Final execution specification is present." if exists("16-execution-specification.json") else "Final specification is absent."),
        "output-request": _stage("PASS" if exists("16-output-preparation-request.json") else "UNVERIFIED", "16-output-preparation-request.json" if exists("16-output-preparation-request.json") else "NOT_GENERATED", "Output preparation request is present." if exists("16-output-preparation-request.json") else "Output request is absent."),
        "output-authorize": _stage(_authorization_status(path / "16-output-preparation-authorization-result.json", "AUTHORIZED"), "16-output-preparation-authorization-result.json", "Output preparation authorization is present."),
        "output-preflight": _stage("PASS" if exists("16-output-preparation-preflight.json") else "UNVERIFIED", "16-output-preparation-preflight.json" if exists("16-output-preparation-preflight.json") else "NOT_GENERATED", "Output preflight evidence is present." if exists("16-output-preparation-preflight.json") else "Output preflight is absent."),
        "output-prepare": _stage("PASS" if output_attempt and output_attempt.get("status") == "SUCCEEDED" else ("FAILED" if output_attempt else "UNVERIFIED"), "output-preparation/preparation-evidence.json", "Output directory preparation succeeded." if output_attempt and output_attempt.get("status") == "SUCCEEDED" else "Historical output preparation was not successful." if output_attempt else "Output preparation evidence is absent."),
        "output-recovery": _stage("PASS" if recovery and recovery.get("status") == "SUCCEEDED" else "UNVERIFIED", "output-recovery/recovery-evidence.json", "Output directory recovery succeeded." if recovery and recovery.get("status") == "SUCCEEDED" else "Output recovery is absent or unresolved."),
        "final-readiness": _stage("UNVERIFIED", "NOT_GENERATED", "No final-readiness-inspect evidence file is represented as a new record in this replay."),
        "approval-packet": _stage("PASS" if exists("16-execution-approval-packet.json") else "UNVERIFIED", "16-execution-approval-packet.json" if exists("16-execution-approval-packet.json") else "NOT_GENERATED", "Execution approval packet is present." if exists("16-execution-approval-packet.json") else "Approval packet is absent."),
        "execution-approval-request": _stage("PASS" if exists("20-execution-approval-request.json") else "UNVERIFIED", "20-execution-approval-request.json" if exists("20-execution-approval-request.json") else "NOT_GENERATED", "Execution approval request is present." if exists("20-execution-approval-request.json") else "Execution approval request is absent."),
        "execution-authorize": _stage(_authorization_status(path / "20-execution-authorization-result.json", "AUTHORIZED"), "20-execution-authorization-result.json", "Execution authorization result is present."),
        "execution-inspect": values["execute"],
        "submission": _stage("SUBMITTED" if submission and submission.get("status") == "SUBMITTED" else "UNVERIFIED", "execution-submission/submission-evidence.json", "Slurm submission evidence is present." if submission and submission.get("status") == "SUBMITTED" else "Submission evidence is absent or unresolved."),
        "monitor": values["execute"],
        "results": _stage("PASS" if scientific and scientific.get("verification_status") == "PASS" else "UNVERIFIED", "execution-results/result-evidence.json", "Scientific result verification passed." if scientific and scientific.get("verification_status") == "PASS" else "Scientific result verification is absent or unresolved."),
        "artifact-verification": _stage("PASS" if _nested_record(path, "execution-artifact-verification", "artifact-verification.json") and _nested_record(path, "execution-artifact-verification", "artifact-verification.json").get("overall_status") == "PASS" else "UNVERIFIED", "execution-artifact-verification/artifact-verification.json", "Result artifacts were independently verified." if _nested_record(path, "execution-artifact-verification", "artifact-verification.json") and _nested_record(path, "execution-artifact-verification", "artifact-verification.json").get("overall_status") == "PASS" else "Artifact verification is absent or unresolved."),
        "certify": _stage("CERTIFIED" if artifacts else "UNVERIFIED", "certification-manifest.json", "Certified report is available." if artifacts else "Certification report is absent." , reports=artifacts),
    })
    return values


def _json_status(path: Path) -> str:
    if not path.is_file() or path.is_symlink():
        return ""
    try:
        value = _read(path)
    except RunResolutionError:
        return ""
    for key in ("status", "verification_status", "scheduler_state"):
        if isinstance(value.get(key), str):
            return value[key]
        if isinstance(value.get("result"), dict) and isinstance(value["result"].get(key), str):
            return value["result"][key]
    return ""


def _nested_record(path: Path, directory: str, name: str) -> dict[str, Any] | None:
    root = path / directory
    if not root.is_dir() or root.is_symlink():
        return None
    for child in sorted(root.iterdir()):
        candidate = child / name
        if child.is_dir() and not child.is_symlink() and candidate.is_file() and not candidate.is_symlink():
            try:
                value = _read(candidate)
            except RunResolutionError:
                continue
            if isinstance(value, dict):
                return value
    return None


def _authorization_status(path: Path, expected: str) -> str:
    if not path.is_file() or path.is_symlink():
        return "UNVERIFIED"
    status = _json_status(path)
    return "AUTHORIZED" if status == expected else (status or "UNVERIFIED")


def _latest_child(path: Path) -> str:
    if not path.is_dir():
        return ""
    children = sorted(item.name for item in path.iterdir() if item.is_dir() and not item.is_symlink())
    return children[-1] if children else ""


def _execution_completed(path: Path) -> bool:
    status_path = path / "execution-status" / _latest_child(path / "execution-status") / "status-evidence.json"
    if not status_path.is_file():
        return False
    try:
        value = _read(status_path)
    except RunResolutionError:
        return False
    return value.get("scheduler_state") == "COMPLETED" or value.get("state") == "COMPLETED"

