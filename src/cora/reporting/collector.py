"""Read-only collection and integrity validation for CORA run evidence."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .models import EvidenceRecord


class EvidenceCollectionError(ValueError):
    """The run cannot be safely reconstructed from local evidence."""


@dataclass(frozen=True)
class CollectedRunEvidence:
    run_path: Path
    run_id: str
    selected_paths: dict[str, Path]
    selected: dict[str, Any]
    records: tuple[EvidenceRecord, ...]
    findings: tuple[str, ...]


_NUMBERED = re.compile(r"^(?P<revision>[0-9]+)-(?P<stem>.+)\.json$")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _numbered_path(run_path: Path, suffix: str) -> Path | None:
    candidates: list[tuple[int, Path]] = []
    for path in run_path.glob(f"*-{suffix}.json"):
        match = _NUMBERED.fullmatch(path.name)
        if match and match.group("stem") == suffix:
            candidates.append((int(match.group("revision")), path))
    return max(candidates, default=(0, None))[1]


def _latest_nested(run_path: Path, relative_pattern: str, time_key: str) -> Path | None:
    candidates: list[tuple[str, Path]] = []
    for path in run_path.glob(relative_pattern):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
            timestamp = str(value.get(time_key, ""))
        except Exception:
            timestamp = ""
        candidates.append((timestamp, path))
    return max(candidates, default=("", None))[1]


def _relative(run_path: Path, path: Path) -> str:
    return path.relative_to(run_path).as_posix()


def _json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise EvidenceCollectionError(f"invalid JSON evidence: {path.name}: {exc}") from exc


def _known_validator(path: Path) -> Callable[[dict[str, Any]], None] | None:
    """Return a validator only for evidence with a stable typed CORA model."""

    name = path.name
    if name == "16-execution-specification.json":
        from cora.providers.mn5_slurm.final_readiness import FinalExecutionSpecification, assert_canonical_hash
        return lambda value: assert_canonical_hash(FinalExecutionSpecification.model_validate(value))
    if re.fullmatch(r"[0-9]+-final-execution-readiness\.json", name):
        from cora.providers.mn5_slurm.final_readiness import FinalExecutionReadiness, assert_canonical_hash
        return lambda value: assert_canonical_hash(FinalExecutionReadiness.model_validate(value))
    if re.fullmatch(r"[0-9]+-execution-approval-request\.json", name):
        from cora.providers.mn5_slurm.execution_governance import ExecutionApprovalRequest, assert_hash
        return lambda value: assert_hash(ExecutionApprovalRequest.model_validate(value))
    if re.fullmatch(r"[0-9]+-execution-authorization\.json", name):
        from cora.providers.mn5_slurm.execution_governance import ExecutionAuthorizationDecision, assert_hash
        return lambda value: assert_hash(ExecutionAuthorizationDecision.model_validate(value))
    if re.fullmatch(r"[0-9]+-execution-authorization-result\.json", name):
        from cora.providers.mn5_slurm.execution_governance import ExecutionAuthorizationResult, assert_hash
        return lambda value: assert_hash(ExecutionAuthorizationResult.model_validate(value))
    if path.name == "submission-evidence.json" and path.parent.parent.name == "execution-submission":
        from cora.providers.mn5_slurm.execution_governance import ExecutionSubmissionEvidence, assert_hash
        return lambda value: assert_hash(ExecutionSubmissionEvidence.model_validate(value))
    if path.name == "status-evidence.json" and path.parent.parent.name == "execution-status":
        from cora.providers.mn5_slurm.execution_governance import ExecutionStatusEvidence, assert_hash
        return lambda value: assert_hash(ExecutionStatusEvidence.model_validate(value))
    if path.name == "result-evidence.json" and path.parent.parent.name == "execution-results":
        from cora.providers.mn5_slurm.execution_governance import ExecutionResultEvidence, assert_hash
        return lambda value: assert_hash(ExecutionResultEvidence.model_validate(value))
    if path.name == "recovery-evidence.json" and path.parent.parent.name == "output-recovery":
        from cora.governance.output import OutputRecoveryEvidence
        from cora.providers.mn5_slurm.final_readiness import assert_canonical_hash
        return lambda value: assert_canonical_hash(OutputRecoveryEvidence.model_validate(value))
    if path.name == "authorization-correction.json" and path.parent.parent.name == "output-authorization-corrections":
        from cora.governance.output import OutputPreparationAuthorizationCorrection
        from cora.governance.output import assert_correction_hash
        return lambda value: assert_correction_hash(OutputPreparationAuthorizationCorrection.model_validate(value))
    if path.name == "authorization-correction-result.json" and path.parent.parent.name == "output-authorization-corrections":
        from cora.governance.output import OutputPreparationAuthorizationCorrectionResult
        from cora.governance.output import assert_correction_result_hash
        return lambda value: assert_correction_result_hash(OutputPreparationAuthorizationCorrectionResult.model_validate(value))
    if path.name == "authorization-correction.json" and path.parent.parent.name == "execution-authorization-corrections":
        from cora.providers.mn5_slurm.execution_governance import ExecutionAuthorizationCorrection, assert_execution_authorization_correction_hash
        return lambda value: assert_execution_authorization_correction_hash(ExecutionAuthorizationCorrection.model_validate(value))
    if path.name == "authorization-correction-result.json" and path.parent.parent.name == "execution-authorization-corrections":
        from cora.providers.mn5_slurm.execution_governance import ExecutionAuthorizationCorrectionResult, assert_execution_authorization_correction_result_hash
        return lambda value: assert_execution_authorization_correction_result_hash(ExecutionAuthorizationCorrectionResult.model_validate(value))
    if path.name == "preflight.json" and path.parent.parent.name == "output-authorization-corrections":
        from cora.governance.output import OutputPreflightEvidence
        from cora.providers.mn5_slurm.final_readiness import assert_canonical_hash
        return lambda value: assert_canonical_hash(OutputPreflightEvidence.model_validate(value))
    if name == "11-execution-blueprint.json":
        from cora.core.models import ExecutionBlueprint
        from cora.core.canonical import assert_blueprint_hash
        return lambda value: assert_blueprint_hash(ExecutionBlueprint.model_validate(value))
    if name == "05-artifact-manifest.json":
        from cora.core.models import ArtifactManifest
        return lambda value: ArtifactManifest.model_validate(value)
    if name == "05-artifact-resolution-plan.json":
        from cora.artifacts.resolution import ArtifactResolutionPlan
        return lambda value: ArtifactResolutionPlan.model_validate(value)
    if path.name == "artifact-verification.json" and path.parent.parent.name == "execution-artifact-verification":
        from .artifact_verification import ExecutionArtifactVerification, assert_artifact_verification_hash
        return lambda value: assert_artifact_verification_hash(ExecutionArtifactVerification.model_validate(value))
    return None


def _record(run_path: Path, path: Path, *, role: str, validate: bool = False) -> tuple[EvidenceRecord, dict[str, Any] | None]:
    relative = _relative(run_path, path)
    if path.is_symlink():
        return EvidenceRecord(
            source_path=relative,
            evidence_role=role,
            exists=False,
            canonical_hash_status="UNAVAILABLE",
            validation_findings=("SYMLINK_SOURCE_REJECTED",),
        ), None
    if not path.is_file():
        return EvidenceRecord(
            source_path=relative,
            evidence_role=role,
            exists=False,
            canonical_hash_status="UNAVAILABLE",
            validation_findings=("EVIDENCE_MISSING",),
        ), None
    value = _json(path)
    findings: list[str] = []
    canonical_status = "NOT_APPLICABLE"
    canonical_value = value.get("canonical_hash") if isinstance(value, dict) else None
    if validate:
        validator = _known_validator(path)
        if validator is not None:
            try:
                validator(value)
                canonical_status = "VALID"
            except Exception as exc:
                canonical_status = "INVALID"
                findings.append(f"CANONICAL_HASH_INVALID:{type(exc).__name__}")
        elif canonical_value:
            canonical_status = "UNAVAILABLE"
            findings.append("TYPED_VALIDATOR_UNAVAILABLE")
    return EvidenceRecord(
        source_path=relative,
        source_sha256=_sha256(path),
        evidence_role=role,
        exists=True,
        canonical_hash=canonical_value if isinstance(canonical_value, str) else None,
        canonical_hash_status=canonical_status,
        validation_findings=tuple(findings),
    ), value


def _selected_paths(run_path: Path) -> dict[str, Path]:
    paths: dict[str, Path] = {}
    direct = {
        "run": "00-run.json",
        "source_facts": "01-source-facts.json",
        "source_snapshot": "01-source-snapshot.json",
        "semantic_runtime": "02-runtime-semantic-analysis.json",
        "semantic_descriptor": "03-application-semantic-descriptor.json",
        "semantic_analysis": "04-semantic-analysis.json",
        "artifact_manifest": "05-artifact-manifest.json",
        "artifact_resolution": "05-artifact-resolution-plan.json",
        "target_passport": "06-target-capability-passport.json",
        "target_validation": "06-target-validation.json",
        "partition_plan": "07-work-partition-plan.json",
        "candidates": "08-architecture-candidates.json",
        "candidate_evaluations": "09-candidate-evaluations.json",
        "review_packet": "10-candidate-review-packet.json",
        "selection": "11-candidate-selection.json",
        "blueprint": "11-execution-blueprint.json",
        "preparation_authorization": "12-preparation-authorization.json",
        "preparation_authorization_result": "12-preparation-authorization-result.json",
        "staging_request": "13-staging-request.json",
        "staging_authorization": "13-staging-authorization.json",
        "staging_authorization_result": "13-staging-authorization-result.json",
    }
    for key, name in direct.items():
        path = run_path / name
        paths[key] = path
    for key, suffix in (("execution_specification", "execution-specification"), ("final_readiness", "final-execution-readiness")):
        path = _numbered_path(run_path, suffix)
        if path is not None:
            paths[key] = path
    request = _numbered_path(run_path, "execution-approval-request")
    if request is not None:
        paths["execution_approval_request"] = request
        revision = request.name.split("-", 1)[0]
        for key, suffix in (("execution_authorization", "execution-authorization"), ("execution_authorization_result", "execution-authorization-result")):
            path = run_path / f"{revision}-{suffix}.json"
            if path.exists():
                paths[key] = path
    nested = {
        "preparation_evidence": ("artifact-preparation/*/preparation-evidence.json", "finished_at"),
        "staging_evidence": ("artifact-staging/*/staging-evidence.json", "finished_at"),
        "staging_verification": ("artifact-staging/*/target-verification.json", "verified_at"),
        "output_recovery": ("output-recovery/*/recovery-evidence.json", "finished_at"),
        "submission": ("execution-submission/*/submission-evidence.json", "started_at"),
        "status": ("execution-status/*/status-evidence.json", "observed_at"),
        "result": ("execution-results/*/result-evidence.json", "observed_at"),
        "artifact_verification": ("execution-artifact-verification/*/artifact-verification.json", "verified_at"),
    }
    for key, (pattern, time_key) in nested.items():
        path = _latest_nested(run_path, pattern, time_key)
        if path is not None:
            paths[key] = path
    correction_root = run_path / "output-authorization-corrections"
    if correction_root.is_dir() and not correction_root.is_symlink():
        for correction_directory in sorted(correction_root.iterdir()):
            if not correction_directory.is_dir() or correction_directory.is_symlink():
                continue
            for evidence_name in (
                "authorization-correction.json",
                "authorization-correction-result.json",
                "preflight.json",
            ):
                evidence_path = correction_directory / evidence_name
                if evidence_path.is_file():
                    paths[f"output_authorization_correction:{correction_directory.name}:{evidence_name}"] = evidence_path
    execution_correction_root = run_path / "execution-authorization-corrections"
    if execution_correction_root.is_dir() and not execution_correction_root.is_symlink():
        for correction_directory in sorted(execution_correction_root.iterdir()):
            if not correction_directory.is_dir() or correction_directory.is_symlink():
                continue
            for evidence_name in (
                "authorization-correction.json",
                "authorization-correction-result.json",
            ):
                evidence_path = correction_directory / evidence_name
                if evidence_path.is_file():
                    paths[f"execution_authorization_correction:{correction_directory.name}:{evidence_name}"] = evidence_path
    return paths


def collect_run_evidence(run_path: str | Path) -> CollectedRunEvidence:
    """Collect a run without contacting Kubernetes, MN5, or any remote service."""

    path = Path(run_path)
    if not path.is_dir() or path.is_symlink():
        raise EvidenceCollectionError(f"run directory is not a safe local directory: {path}")
    run_json = path / "00-run.json"
    if not run_json.is_file():
        raise EvidenceCollectionError("00-run.json is required")
    run_value = _json(run_json)
    run_id = str(run_value.get("run_id") or path.name)
    selected_paths = _selected_paths(path)
    records: list[EvidenceRecord] = []
    selected: dict[str, Any] = {}
    findings: list[str] = []
    for key, selected_path in selected_paths.items():
        record, value = _record(path, selected_path, role=key, validate=True)
        records.append(record)
        if value is not None:
            selected[key] = value
        findings.extend(f"{key}:{finding}" for finding in record.validation_findings)

    # A correction is an append-only wrapper, while certification consumers
    # expect the effective authorization/result shape.  Resolve that wrapper
    # through the same independent governance path used by execution status,
    # results, and artifact verification.  Submission history is deliberately
    # not a historical authorization gate: it blocks new corrections/submits,
    # but cannot invalidate the authorization under which an existing job ran.
    correction_auth_paths = [
        selected_path
        for key, selected_path in selected_paths.items()
        if key.startswith("execution_authorization_correction:")
        and key.endswith(":authorization-correction.json")
    ]
    correction_result_paths = [
        selected_path
        for key, selected_path in selected_paths.items()
        if key.startswith("execution_authorization_correction:")
        and key.endswith(":authorization-correction-result.json")
    ]
    if correction_auth_paths or correction_result_paths:
        if len(correction_auth_paths) != 1 or len(correction_result_paths) != 1:
            findings.append("execution_authorization_correction:CORRECTION_EVIDENCE_AMBIGUOUS_OR_INCOMPLETE")
        elif all(
            key in selected
            for key in ("execution_specification", "final_readiness", "execution_approval_request")
        ) and (path / "16-slurm-script.sh").is_file():
            try:
                from cora.providers.mn5_slurm.execution_governance import (
                    ExecutionApprovalRequest,
                    load_effective_execution_authorization,
                )
                from cora.providers.mn5_slurm.final_readiness import (
                    FinalExecutionReadiness,
                    FinalExecutionSpecification,
                )

                specification = FinalExecutionSpecification.model_validate(selected["execution_specification"])
                readiness = FinalExecutionReadiness.model_validate(selected["final_readiness"])
                request = ExecutionApprovalRequest.model_validate(selected["execution_approval_request"])
                effective_authorization, effective_result, _correction_directory = load_effective_execution_authorization(
                    path,
                    selected_paths["execution_approval_request"],
                    specification,
                    readiness,
                    request,
                    script=(path / "16-slurm-script.sh").read_text(encoding="utf-8"),
                )
                selected["execution_authorization"] = effective_authorization.model_dump(mode="json")
                selected["execution_authorization_result"] = effective_result.model_dump(mode="json")
            except Exception as exc:
                findings.append(
                    f"execution_authorization_correction:EFFECTIVE_AUTHORIZATION_INVALID:{type(exc).__name__}"
                )
        else:
            findings.append("execution_authorization_correction:REQUIRED_BINDING_EVIDENCE_MISSING")
    # Inventory all local JSON evidence, including historical revisions.  Raw
    # stdout/stderr are never copied into report payloads.
    selected_set = set(selected_paths.values())
    for evidence_path in sorted(path.rglob("*.json")):
        if evidence_path in selected_set or "reports" in evidence_path.parts:
            continue
        if evidence_path.is_symlink():
            records.append(EvidenceRecord(source_path=_relative(path, evidence_path), evidence_role="inventory", exists=False, canonical_hash_status="UNAVAILABLE", validation_findings=("SYMLINK_SOURCE_REJECTED",)))
            continue
        try:
            records.append(EvidenceRecord(source_path=_relative(path, evidence_path), source_sha256=_sha256(evidence_path), evidence_role="inventory", exists=True))
        except OSError as exc:
            records.append(EvidenceRecord(source_path=_relative(path, evidence_path), evidence_role="inventory", exists=False, canonical_hash_status="UNAVAILABLE", validation_findings=(f"READ_FAILED:{type(exc).__name__}",)))
    return CollectedRunEvidence(
        run_path=path,
        run_id=run_id,
        selected_paths=selected_paths,
        selected=selected,
        records=tuple(sorted(records, key=lambda item: item.source_path)),
        findings=tuple(sorted(set(findings))),
    )
