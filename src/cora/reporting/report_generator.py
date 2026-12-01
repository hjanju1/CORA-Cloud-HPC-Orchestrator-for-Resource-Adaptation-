"""Canonical report construction and append-only multi-format rendering."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cora.core.canonical import sha256_digest

from .certification import CertificationAssessment, certify_collected_run
from .collector import CollectedRunEvidence, collect_run_evidence
from .mapping_analysis import analyze_mapping
from .models import (
    CORAReport,
    CertificationManifest,
    EvidenceIndex,
    EvidenceRecord,
    ReportVisibility,
    assert_certification_hash,
    assert_evidence_index_hash,
    assert_report_hash,
    certification_hash,
    evidence_index_hash,
    report_hash,
)
from .pdf_renderer import render_pdf


@dataclass(frozen=True)
class ReportBundle:
    output_dir: Path
    report: CORAReport
    evidence_index: EvidenceIndex
    certification: CertificationManifest
    files: dict[str, Path]


def _safe_text(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _safe_text(child) for key, child in value.items() if key not in {"stdout", "stderr", "raw_output", "credentials", "secret", "token"}}
    if isinstance(value, list):
        return [_safe_text(child) for child in value]
    if isinstance(value, tuple):
        return [_safe_text(child) for child in value]
    return value


def _redact_public(value: Any, *, key: str = "") -> Any:
    lower = key.lower()
    if isinstance(value, str) and any(token in value for token in ("/gpfs/", "/home/", "login.example", "operator", "transfer.example")):
        return "<REDACTED_INTERNAL>"
    if any(token in lower for token in ("password", "credential", "secret", "token", "stderr", "stdout")):
        return "<REDACTED>"
    if any(token in lower for token in ("path", "endpoint", "username", "user", "identity", "home_reference", "source_path", "namespace", "container_images", "services_or_endpoints", "execution_objects", "account", "partition", "qos", "node_list", "placement")) and "sha256" not in lower:
        return "<REDACTED_INTERNAL>"
    if isinstance(value, dict):
        return {str(child_key): _redact_public(child, key=str(child_key)) for child_key, child in value.items()}
    if isinstance(value, list):
        return [_redact_public(child, key=key) for child in value]
    if isinstance(value, tuple):
        return [_redact_public(child, key=key) for child in value]
    return value


def _projection(value: Any, visibility: ReportVisibility) -> Any:
    safe = _safe_text(value)
    return _redact_public(safe) if visibility is ReportVisibility.PUBLIC_REDACTED else safe


def _field(value: dict[str, Any], *keys: str, default: Any = "UNVERIFIED") -> Any:
    for key in keys:
        if value.get(key) is not None:
            return value[key]
    return default


def _report_text(report: CORAReport) -> str:
    data = report.model_dump(mode="json")
    lines = [
        "CORA TECHNICAL REPORT",
        f"Report: {report.report_id}",
        f"Run: {report.run_id}",
        f"Certification: {report.certification_status.value}",
        f"Visibility: {report.visibility.value}",
        "",
    ]
    for title, key in (
        ("Executive summary", "executive_summary"),
        ("AI workload specification", "workload_specification"),
        ("Kubernetes source configuration", "kubernetes_source"),
        ("Semantic analysis", "semantic_analysis"),
        ("CORA mapping", "orchestration_mapping"),
        ("MN5 execution", "mn5_execution"),
        ("Governance and provenance", "governance_and_provenance"),
        ("Execution evidence", "execution_evidence"),
        ("Scientific verification", "scientific_verification"),
    ):
        lines.extend([f"## {title}", json.dumps(data[key], indent=2, sort_keys=True, ensure_ascii=False), ""])
    limitations = [f"- {item}" for item in report.limitations] or ["- None recorded"]
    reproducibility = [f"- {item}" for item in report.reproducibility] or ["- Evidence paths are listed in the evidence index."]
    lines.extend(["## Limitations", *limitations, "", "## Reproducibility", *reproducibility, ""])
    return "\n".join(lines)


def _markdown(report: CORAReport) -> str:
    text = _report_text(report)
    return text.replace("## ", "## ")


def _evidence_index(collected: CollectedRunEvidence, generated_at: datetime) -> EvidenceIndex:
    unsigned = EvidenceIndex(run_id=collected.run_id, generated_at=generated_at, records=collected.records)
    return unsigned.model_copy(update={"canonical_hash": evidence_index_hash(unsigned)})


def _report_root(run_path: Path, output_root: str | Path | None = None) -> Path:
    return Path(output_root) if output_root is not None else Path(__file__).resolve().parents[3] / "reports"


def _next_report_dir(run_path: Path, fingerprint: str, output_root: str | Path | None = None) -> tuple[int, Path, str]:
    root = _report_root(run_path, output_root) / run_path.name
    if root.exists() and root.is_symlink():
        raise ValueError("report root cannot be a symlink")
    root.mkdir(parents=True, exist_ok=True)
    existing: list[int] = []
    for child in root.iterdir():
        match = re.fullmatch(r"report-r([0-9]+)-[0-9a-f]+", child.name)
        if match:
            existing.append(int(match.group(1)))
    revision = max(existing, default=0) + 1
    while True:
        report_id = f"report-r{revision:03d}-{fingerprint[:16]}"
        output = root / report_id
        try:
            output.mkdir()
            return revision, output, report_id
        except FileExistsError:
            revision += 1


def _write_exclusive(path: Path, content: bytes) -> None:
    with path.open("xb") as handle:
        handle.write(content)


def _build_report(collected: CollectedRunEvidence, evidence_index: EvidenceIndex, assessment: CertificationAssessment, *, report_id: str, revision: int, generated_at: datetime, visibility: ReportVisibility) -> CORAReport:
    selected = collected.selected
    source_snapshot = selected.get("source_snapshot", {})
    semantic = selected.get("semantic_descriptor", {})
    spec = selected.get("execution_specification", {})
    plan = spec.get("provider_execution_plan", {})
    target = spec.get("provider_validation_report", {})
    result = selected.get("result", {})
    artifact_verification = selected.get("artifact_verification", {})
    status = selected.get("status", {})
    candidate_options = selected.get("candidates", {}).get("candidates", [])
    selected_candidate_id = selected.get("selection", {}).get("selection", {}).get("selected_candidate_id")
    candidate = next((item for item in candidate_options if item.get("candidate_id") == selected_candidate_id), None)
    candidate = candidate or next((item for item in candidate_options if item.get("candidate_id") == spec.get("candidate_id")), None)
    candidate = candidate or {"candidate_id": spec.get("candidate_id", "UNVERIFIED"), "candidate_family": spec.get("candidate_family", "UNVERIFIED")}
    mapping = analyze_mapping(source_snapshot, semantic, candidate, plan, spec.get("source_contract"), result)
    if visibility is ReportVisibility.PUBLIC_REDACTED:
        mapping = _redact_public(mapping)
    source_contract = spec.get("source_contract", {})
    workload = {
        "application": selected.get("run", {}).get("workload", "UNVERIFIED"),
        "workload_id": source_snapshot.get("workload_identity", "UNVERIFIED"),
        "model": {key: source_contract.get(key, "UNVERIFIED") for key in ("model_id", "model_revision", "model_config_sha256", "model_weight_sha256")},
        "dataset": {key: source_contract.get(key, "UNVERIFIED") for key in ("dataset_identity", "dataset_record_count", "dataset_sha256")},
        "parameters": {key: source_contract.get(key, "UNVERIFIED") for key in ("backend", "world_size", "training_steps", "seed", "micro_batch_size", "sequence_length", "learning_rate", "cpu_threads", "hold_seconds")},
        "container": {key: source_contract.get(key, "UNVERIFIED") for key in ("image_reference", "image_manifest_digest", "entrypoint")},
    }
    kubernetes = {
        "platform": source_snapshot.get("source_platform", "UNVERIFIED"),
        "namespace": source_snapshot.get("namespace_or_scope", "UNVERIFIED"),
        "workload_identity": source_snapshot.get("workload_identity", "UNVERIFIED"),
        "execution_objects": source_snapshot.get("execution_objects", []),
        "container_images": source_snapshot.get("container_images", []),
        "resource_requests": source_snapshot.get("resource_requests", {}),
        "resource_limits": source_snapshot.get("resource_limits", {}),
        "parallelism_hints": source_snapshot.get("parallelism_hints", {}),
        "services_or_endpoints": source_snapshot.get("services_or_endpoints", []),
        "placement": [item.get("metadata", {}).get("node_name", "UNVERIFIED") for item in source_snapshot.get("execution_objects", []) if item.get("kind") == "Pod"],
    }
    mn5 = {
        "target_id": target.get("target_id", "UNVERIFIED"),
        "target_identity": target.get("target_identity", "UNVERIFIED"),
        "slurm": {key: plan.get(key, "UNVERIFIED") for key in ("account", "partition", "qos", "nodes", "tasks", "tasks_per_node", "cpus_per_task", "walltime", "memory_policy", "derived_memory_per_rank_gb", "derived_memory_per_node_gb", "derived_memory_aggregate_gb")},
        "container": {key: spec.get("artifact_binding", {}).get(key, "UNVERIFIED") for key in ("target_sif_path", "target_sif_sha256", "target_runtime_module", "target_runtime_version", "target_verification_status")},
        "runtime": {key: plan.get(key, "UNVERIFIED") for key in ("container_runtime_binary", "container_runtime_module", "container_runtime_version", "rendezvous_address_source", "master_port", "environment_mapping")},
        "scheduler_facts": assessment.scheduler_facts,
    }
    governance = {
        "original_blueprint": {key: selected.get("blueprint", {}).get(key, "UNVERIFIED") for key in ("blueprint_id", "canonical_hash", "selected_candidate", "approval_status", "execution_readiness")},
        "selection": selected.get("selection", {}),
        "preparation_authorization": selected.get("preparation_authorization", {}),
        "staging_authorization": selected.get("staging_authorization", {}),
        "execution_specification": {key: spec.get(key, "UNVERIFIED") for key in ("specification_id", "canonical_hash", "rendered_script_sha256", "original_blueprint_id", "original_blueprint_hash")},
        "readiness": {key: selected.get("final_readiness", {}).get(key, "UNVERIFIED") for key in ("readiness_id", "canonical_hash", "execution_readiness", "artifact_readiness", "output_directory_readiness", "scheduler_eligibility", "findings")},
        "execution_authorization": {key: selected.get("execution_authorization", {}).get(key, "UNVERIFIED") for key in ("authorization_id", "approval_request_id", "decision", "authorized_by", "action_scope", "script_sha256", "specification_hash", "readiness_hash")},
        "evidence_index_hash": evidence_index.canonical_hash,
    }
    execution = {
        "submission": {key: selected.get("submission", {}).get(key, "UNVERIFIED") for key in ("attempt_id", "status", "job_id", "submission_attempts", "script_sha256", "remote_mutation_performed")},
        "terminal_status": assessment.scheduler_facts,
        "result_id": result.get("result_id", "UNVERIFIED"),
        "result_evidence_status": result.get("verification_status", "UNVERIFIED"),
        "result_files_observed": result.get("files_observed", []),
        "artifact_verification": artifact_verification or {"status": "UNVERIFIED"},
    }
    scientific = {
        "verification_status": result.get("verification_status", "UNVERIFIED"),
        "findings": result.get("findings", []),
        "training_summary": result.get("training_summary", {}),
        "rank_summaries": result.get("rank_summaries", []),
        "scientific_checks": result.get("scientific_checks", []),
        "output_hashes": {
            item.get("relative_path"): item.get("sha256")
            for item in artifact_verification.get("artifacts", [])
            if isinstance(item, dict) and item.get("relative_path") and item.get("sha256")
        } or result.get("output_sha256", {}),
        "artifact_verification": artifact_verification or {"status": "UNVERIFIED"},
    }
    report = CORAReport(
        report_id=report_id,
        report_revision=revision,
        run_id=collected.run_id,
        generated_at=generated_at,
        visibility=visibility,
        certification_status=assessment.manifest.status,
        executive_summary={
            "certification_status": assessment.manifest.status.value,
            "job_id": execution["submission"].get("job_id", "UNVERIFIED"),
            "scientific_verification": scientific["verification_status"],
            "candidate_family": mapping.get("cora_transformation", {}).get("candidate_family", "UNVERIFIED"),
            "mapping_strategy": mapping.get("cora_transformation", {}).get("selected_strategy", "UNVERIFIED"),
        },
        workload_specification=_projection(workload, visibility),
        kubernetes_source=_projection(kubernetes, visibility),
        semantic_analysis=_projection({"descriptor": semantic, "runtime_analysis": selected.get("semantic_runtime", {}), "analysis": selected.get("semantic_analysis", {})}, visibility),
        orchestration_mapping=_projection(mapping, visibility),
        mn5_execution=_projection(mn5, visibility),
        governance_and_provenance=_projection(governance, visibility),
        execution_evidence=_projection(execution, visibility),
        scientific_verification=_projection(scientific, visibility),
        limitations=assessment.limitations,
        reproducibility=(
            "Re-run the read-only replay against the same run directory and verify the evidence-index and report hashes.",
            "The Slurm script and execution specification are identified by their recorded SHA-256 values.",
            "Scientific output bytes must be imported through a separately governed read-only evidence operation when they are not local.",
        ),
        evidence_index_hash=evidence_index.canonical_hash or "0" * 64,
    )
    return report.model_copy(update={"canonical_hash": report_hash(report)})


def generate_report_bundle(run_path: str | Path, *, visibility: ReportVisibility = ReportVisibility.PRIVATE_INTERNAL, generated_at: datetime | None = None, output_root: str | Path | None = None) -> ReportBundle:
    collected = collect_run_evidence(run_path)
    now = generated_at or datetime.now(timezone.utc)
    index = _evidence_index(collected, now)
    assessment = certify_collected_run(collected, index)
    fingerprint = hashlib.sha256((index.canonical_hash or "").encode("ascii")).hexdigest()
    revision, output_dir, report_id = _next_report_dir(collected.run_path, fingerprint, output_root)
    report = _build_report(collected, index, assessment, report_id=report_id, revision=revision, generated_at=now, visibility=visibility)
    manifest_unsigned = assessment.manifest.model_copy(update={"report_id": report.report_id, "report_hash": report.canonical_hash or "0" * 64, "evidence_index_hash": index.canonical_hash or "0" * 64, "canonical_hash": None})
    manifest = manifest_unsigned.model_copy(update={"canonical_hash": certification_hash(manifest_unsigned)})
    text = _report_text(report)
    markdown = _markdown(report)
    files = {
        "report_json": output_dir / "report.json",
        "report_md": output_dir / "report.md",
        "report_txt": output_dir / "report.txt",
        "report_pdf": output_dir / "report.pdf",
        "certification": output_dir / "certification-manifest.json",
        "evidence_index": output_dir / "evidence-index.json",
    }
    _write_exclusive(files["report_json"], (json.dumps(report.model_dump(mode="json"), indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8"))
    _write_exclusive(files["report_md"], (markdown + "\n").encode("utf-8"))
    _write_exclusive(files["report_txt"], (text + "\n").encode("utf-8"))
    _write_exclusive(files["report_pdf"], render_pdf(text, title=f"CORA {report.run_id}"))
    _write_exclusive(files["certification"], (json.dumps(manifest.model_dump(mode="json"), indent=2, sort_keys=True) + "\n").encode("utf-8"))
    _write_exclusive(files["evidence_index"], (json.dumps(index.model_dump(mode="json"), indent=2, sort_keys=True) + "\n").encode("utf-8"))
    return ReportBundle(output_dir=output_dir, report=report, evidence_index=index, certification=manifest, files=files)


def inspect_latest_report(run_path: str | Path, *, output_root: str | Path | None = None) -> ReportBundle:
    path = Path(run_path)
    root = _report_root(path, output_root) / path.name
    candidates: list[tuple[int, Path]] = []
    for child in root.iterdir() if root.is_dir() else ():
        match = re.fullmatch(r"report-r([0-9]+)-[0-9a-f]+", child.name)
        if match and (child / "report.json").is_file():
            try:
                report = CORAReport.model_validate(json.loads((child / "report.json").read_text(encoding="utf-8")))
                assert_report_hash(report)
                candidates.append((int(match.group(1)), child))
            except Exception:
                continue
    if not candidates:
        raise FileNotFoundError("no valid CORA report exists for the run")
    output = max(candidates)[1]
    report = CORAReport.model_validate(json.loads((output / "report.json").read_text(encoding="utf-8")))
    index_data = json.loads((output / "evidence-index.json").read_text(encoding="utf-8"))
    certification_data = json.loads((output / "certification-manifest.json").read_text(encoding="utf-8"))
    index = EvidenceIndex.model_validate(index_data)
    certification = CertificationManifest.model_validate(certification_data)
    assert_evidence_index_hash(index)
    assert_certification_hash(certification)
    return ReportBundle(
        output_dir=output,
        report=report,
        evidence_index=index,
        certification=certification,
        files={key: output / name for key, name in {"report_json": "report.json", "report_md": "report.md", "report_txt": "report.txt", "report_pdf": "report.pdf", "certification": "certification-manifest.json", "evidence_index": "evidence-index.json"}.items()},
    )
