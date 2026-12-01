"""Read-only Cloud→HPC environment diagnostics.

The doctor is deliberately an assessment layer.  It consumes run-local CORA
evidence, optionally performs bounded Kubernetes/MN5 read-only probes, and
never creates evidence, directories, allocations, or jobs.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.canonical import assert_blueprint_hash, sha256_digest
from cora.core.models import CloudWorkloadSnapshot
from cora.governance.rendering import load_blueprint_json
from cora.providers.mn5_slurm.final_readiness import (
    FinalReadinessValidationError,
    load_output_request,
    output_preflight,
)
from cora.providers.mn5_slurm.models import MN5ProviderConfig, ValidationStatus
from cora.providers.mn5_slurm.provider import MN5SlurmProvider


class DoctorStatus(str, Enum):
    READY = "READY"
    READY_WITH_RUNTIME_GUARDS = "READY_WITH_RUNTIME_GUARDS"
    BLOCKED = "BLOCKED"


class DoctorFinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    code: str = Field(min_length=1)
    status: str = Field(min_length=1)
    message: str = Field(min_length=1)
    source: tuple[str, ...] = ()
    pre_allocation: bool = True
    requires_compute_node: bool = False
    can_resolve_before_submission: bool = True
    human_approval_needed: bool = False


class DoctorReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.mn5-doctor/v1"
    run_id: str = Field(min_length=1)
    status: DoctorStatus
    live: bool = False
    checked_at: datetime
    findings: tuple[DoctorFinding, ...] = ()
    evidence_bindings: dict[str, str] = Field(default_factory=dict)
    target_identity: str | None = None
    target_user: str | None = None
    canonical_hash: str | None = None

    @field_validator("checked_at")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("doctor timestamps must be timezone-aware")
        return value.astimezone(timezone.utc)


def canonical_hash(value: DoctorReport) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def _finding(
    code: str,
    status: str,
    message: str,
    *source: str,
    pre_allocation: bool = True,
    requires_compute_node: bool = False,
    can_resolve_before_submission: bool = True,
    human_approval_needed: bool = False,
) -> DoctorFinding:
    return DoctorFinding(
        code=code,
        status=status,
        message=message,
        source=tuple(source),
        pre_allocation=pre_allocation,
        requires_compute_node=requires_compute_node,
        can_resolve_before_submission=can_resolve_before_submission,
        human_approval_needed=human_approval_needed,
    )


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _local_findings(run_path: Path, repo_root: Path) -> tuple[list[DoctorFinding], dict[str, str]]:
    findings: list[DoctorFinding] = []
    bindings: dict[str, str] = {}

    run_meta_path = run_path / "00-run.json"
    if not run_meta_path.is_file():
        findings.append(_finding("RUN_METADATA_MISSING", "BLOCKED", "run metadata is missing", str(run_meta_path)))
        return findings, bindings
    try:
        run_meta = _read_json(run_meta_path)
        if run_meta.get("run_id") != run_path.name:
            findings.append(_finding("RUN_ID_MISMATCH", "BLOCKED", "run metadata does not match the selected run directory", str(run_meta_path)))
        else:
            findings.append(_finding("RUN_ID_BOUND", "PASS", "run identity matches the selected run directory", str(run_meta_path)))
    except Exception:
        findings.append(_finding("RUN_METADATA_INVALID", "BLOCKED", "run metadata is not valid JSON", str(run_meta_path)))

    snapshot_path = run_path / "01-source-snapshot.json"
    try:
        snapshot = CloudWorkloadSnapshot.model_validate(_read_json(snapshot_path))
        if snapshot.snapshot_id:
            bindings["source_snapshot_id"] = snapshot.snapshot_id
        findings.append(_finding("SOURCE_SNAPSHOT_VALID", "PASS", "source snapshot is present and typed", str(snapshot_path)))
    except Exception as exc:
        findings.append(_finding("SOURCE_SNAPSHOT_INVALID", "BLOCKED", f"source snapshot is unavailable or invalid: {type(exc).__name__}", str(snapshot_path)))
        snapshot = None

    blueprint_path = run_path / "11-execution-blueprint.json"
    try:
        blueprint = load_blueprint_json(blueprint_path.read_text(encoding="utf-8"))
        assert_blueprint_hash(blueprint)
        bindings["blueprint_id"] = blueprint.blueprint_id
        bindings["blueprint_hash"] = blueprint.canonical_hash
        findings.append(_finding("BLUEPRINT_INTEGRITY", "PASS", "active blueprint canonical hash is valid", str(blueprint_path)))
    except Exception as exc:
        findings.append(_finding("BLUEPRINT_INTEGRITY", "BLOCKED", f"active blueprint is unavailable or invalid: {type(exc).__name__}", str(blueprint_path)))

    required_local = (
        "04-semantic-analysis.json",
        "05-artifact-manifest.json",
        "05-artifact-resolution-plan.json",
        "06-target-capability-passport.json",
        "11-candidate-selection.json",
    )
    for name in required_local:
        path = run_path / name
        if path.is_file():
            findings.append(_finding(f"EVIDENCE_{name.replace('-', '_').replace('.', '_').upper()}", "PASS", "required run-local evidence is present", str(path)))
        else:
            findings.append(_finding(f"EVIDENCE_{name.replace('-', '_').replace('.', '_').upper()}", "BLOCKED", "required run-local evidence is missing", str(path)))

    preparation_root = run_path / "artifact-preparation"
    conversion_success = []
    if preparation_root.is_dir():
        from cora.artifacts.preparation import load_preparation_evidence

        for child in sorted(preparation_root.iterdir()):
            evidence_path = child / "preparation-evidence.json"
            if not child.is_dir() or not evidence_path.is_file():
                continue
            try:
                evidence = load_preparation_evidence(run_path, child.name)
                if evidence.status.value == "SUCCEEDED" and evidence.sif_verification.value == "PASS":
                    conversion_success.append(evidence)
            except Exception:
                continue
    if len(conversion_success) == 1:
        bindings["conversion_attempt_id"] = conversion_success[0].attempt_id
        bindings["sif_sha256"] = conversion_success[0].output_sif_sha256 or "UNVERIFIED"
        findings.append(_finding("CONVERSION_VERIFIED", "PASS", "exactly one successful verified conversion is bound to the run", str(preparation_root)))
    elif not conversion_success:
        findings.append(_finding("CONVERSION_VERIFIED", "BLOCKED", "no successful verified conversion is bound to the run", str(preparation_root)))
    else:
        findings.append(_finding("CONVERSION_AMBIGUOUS", "BLOCKED", "more than one successful verified conversion requires explicit operator selection", str(preparation_root)))

    staging_root = run_path / "artifact-staging"
    staging_success = []
    if staging_root.is_dir():
        from cora.artifacts.staging import load_staging_evidence

        for child in sorted(staging_root.iterdir()):
            evidence_path = child / "staging-evidence.json"
            if not child.is_dir() or not evidence_path.is_file():
                continue
            try:
                evidence = load_staging_evidence(run_path, child.name)
                if evidence.status.value == "SUCCEEDED":
                    staging_success.append(evidence)
            except Exception:
                continue
    if len(staging_success) == 1:
        bindings["staging_attempt_id"] = staging_success[0].attempt_id
        bindings["target_sif_path"] = staging_success[0].destination_path
        findings.append(_finding("STAGING_VERIFIED", "PASS", "exactly one successful staging attempt is bound to the run", str(staging_root)))
    elif not staging_success:
        findings.append(_finding("STAGING_VERIFIED", "BLOCKED", "no successful staging attempt is bound to the run", str(staging_root)))
    else:
        findings.append(_finding("STAGING_AMBIGUOUS", "BLOCKED", "more than one successful staging attempt requires explicit operator selection", str(staging_root)))

    readiness_path = run_path / "15-post-staging-readiness.json"
    specification_path = run_path / "15-execution-specification.json"
    if readiness_path.is_file() and specification_path.is_file():
        try:
            from cora.providers.mn5_slurm.readiness import load_readiness, load_specification

            readiness = load_readiness(readiness_path)
            specification = load_specification(specification_path)
            if specification.readiness_hash != readiness.canonical_hash:
                raise FinalReadinessValidationError("execution specification/readiness binding mismatch")
            bindings["readiness_hash"] = readiness.canonical_hash
            bindings["specification_hash"] = specification.canonical_hash
            findings.append(_finding("PLAN_BINDINGS_VALID", "PASS", "intermediate execution plan is bound to the immutable readiness record", str(readiness_path), str(specification_path)))
            for code in ("NODE_CAPACITY_UNVERIFIED", "COMPUTE_NODE_RUNTIME_UNVERIFIED"):
                if code in {item.code for item in readiness.findings}:
                    findings.append(_finding(code, "UNVERIFIED", "condition is guarded by the Slurm script and must be checked in an allocation", str(readiness_path), pre_allocation=False, requires_compute_node=True, can_resolve_before_submission=False))
        except Exception as exc:
            findings.append(_finding("PLAN_BINDINGS_INVALID", "BLOCKED", f"execution plan/readiness evidence is invalid: {type(exc).__name__}", str(readiness_path), str(specification_path)))
    else:
        findings.append(_finding("PLAN_BINDINGS_REQUIRED", "BLOCKED", "post-staging readiness and intermediate execution plan are required before live execution", str(readiness_path), str(specification_path)))

    output_request_path = run_path / "16-output-preparation-request.json"
    output_auth_path = run_path / "16-output-preparation-authorization-result.json"
    if output_request_path.is_file() and output_auth_path.is_file():
        try:
            request = load_output_request(output_request_path)
            auth = _read_json(output_auth_path)
            if auth.get("request_id") != request.request_id or auth.get("request_hash") != request.canonical_hash or auth.get("status") != "AUTHORIZED":
                raise ValueError("output authorization is missing or mismatched")
            findings.append(_finding("OUTPUT_AUTHORIZATION_VALID", "PASS", "output preparation authorization is bound to the current request", str(output_request_path), str(output_auth_path), human_approval_needed=True))
            bindings["output_request_hash"] = request.canonical_hash or "UNVERIFIED"
        except Exception as exc:
            findings.append(_finding("OUTPUT_AUTHORIZATION_INVALID", "BLOCKED", f"output preparation authorization is invalid: {type(exc).__name__}", str(output_request_path), str(output_auth_path)))
    else:
        findings.append(_finding("OUTPUT_AUTHORIZATION_REQUIRED", "BLOCKED", "output preparation request and authorization are required", str(output_request_path), str(output_auth_path), human_approval_needed=True))

    preparation_attempts = []
    preparation_root = run_path / "output-preparation"
    if preparation_root.is_dir():
        from cora.governance.output import OutputPreparationAttemptEvidence
        from cora.providers.mn5_slurm.final_readiness import assert_canonical_hash

        for child in sorted(preparation_root.iterdir()):
            evidence_path = child / "preparation-evidence.json"
            if not child.is_dir() or not evidence_path.is_file():
                continue
            try:
                value = OutputPreparationAttemptEvidence.model_validate(_read_json(evidence_path))
                assert_canonical_hash(value)
                preparation_attempts.append((value, evidence_path))
            except Exception as exc:
                findings.append(_finding("OUTPUT_PREPARATION_EVIDENCE_INVALID", "BLOCKED", f"output preparation evidence is invalid: {type(exc).__name__}", str(evidence_path)))
    if preparation_attempts:
        preparation_attempts.sort(key=lambda item: item[0].finished_at)
        latest_attempt, latest_attempt_path = preparation_attempts[-1]
        if latest_attempt.status.value == "SUCCEEDED":
            findings.append(_finding("OUTPUT_DIRECTORY_MATERIALIZED", "PASS", "latest output preparation attempt verified the directory", str(latest_attempt_path)))
        else:
            recovery_success = False
            recovery_root = run_path / "output-recovery"
            if recovery_root.is_dir():
                from cora.governance.output import OutputRecoveryEvidence

                for child in sorted(recovery_root.iterdir()):
                    evidence_path = child / "recovery-evidence.json"
                    if not child.is_dir() or not evidence_path.is_file():
                        continue
                    try:
                        recovery = OutputRecoveryEvidence.model_validate(_read_json(evidence_path))
                        assert_canonical_hash(recovery)
                        if recovery.failed_attempt_id == latest_attempt.attempt_id and recovery.status.value == "SUCCEEDED":
                            recovery_success = True
                            findings.append(_finding("OUTPUT_DIRECTORY_RECOVERED", "PASS", "failed output preparation was followed by a verified authorized recovery", str(evidence_path)))
                    except Exception as exc:
                        findings.append(_finding("OUTPUT_RECOVERY_EVIDENCE_INVALID", "BLOCKED", f"output recovery evidence is invalid: {type(exc).__name__}", str(evidence_path)))
            if not recovery_success:
                findings.append(_finding("OUTPUT_DIRECTORY_MATERIALIZED", "BLOCKED", "latest output preparation failed and no successful recovery is bound to it", str(latest_attempt_path), can_resolve_before_submission=True, human_approval_needed=True))
    else:
        findings.append(_finding("OUTPUT_DIRECTORY_MATERIALIZED", "BLOCKED", "no output preparation attempt evidence is present", str(preparation_root), can_resolve_before_submission=True, human_approval_needed=True))

    return findings, bindings


def _live_findings(
    run_path: Path,
    *,
    profile_path: Path | None,
    config: MN5ProviderConfig | None,
    checked_at: datetime,
) -> tuple[list[DoctorFinding], str | None, str | None]:
    findings: list[DoctorFinding] = []
    observed_host = observed_user = None
    if profile_path is None or not profile_path.is_file():
        findings.append(_finding("MN5_PROFILE_MISSING", "BLOCKED", "target capability profile is unavailable for live discovery", str(profile_path or "UNSET")))
    else:
        try:
            provider = MN5SlurmProvider.from_profile(profile_path, config=config)
            report = provider.discover_capabilities(captured_at=checked_at)
            observed_host = report.target_identity
            observed_user = report.authenticated_user
            if config and config.host and observed_host and observed_host != config.host:
                findings.append(_finding("MN5_CONTROL_HOST_MISMATCH", "BLOCKED", "observed control hostname differs from the configured target endpoint", str(profile_path)))
            if config and config.user and observed_user and observed_user != config.user:
                findings.append(_finding("MN5_CONTROL_USER_MISMATCH", "BLOCKED", "observed authenticated user differs from the configured target user", str(profile_path)))
            if report.status is ValidationStatus.PASS:
                findings.append(_finding("MN5_READ_ONLY_DISCOVERY", "PASS", "MN5 identity, scheduler, runtime and staging-root discovery passed", str(profile_path)))
            else:
                findings.append(_finding("MN5_READ_ONLY_DISCOVERY", "BLOCKED", "MN5 discovery is partial or blocked; unresolved findings remain", str(profile_path)))
            for code in report.unresolved_findings:
                findings.append(_finding(code, "UNVERIFIED", "MN5 capability remains unresolved by read-only discovery", str(profile_path), pre_allocation=True, can_resolve_before_submission=True))
        except Exception as exc:
            findings.append(_finding("MN5_READ_ONLY_DISCOVERY", "BLOCKED", f"MN5 discovery failed: {type(exc).__name__}"))

    metadata_path = run_path / "00-run.json"
    if metadata_path.is_file():
        try:
            source = _read_json(metadata_path).get("source", {})
            from cora.sources.kubernetes.adapter import KubernetesSourceAdapter
            from cora.sources.kubernetes.client import OfficialKubernetesReadClient
            from cora.sources.kubernetes.models import KubernetesDiscoveryRequest, KubernetesWorkloadKind

            adapter = KubernetesSourceAdapter(OfficialKubernetesReadClient.from_kube_config(in_cluster=False))
            result = adapter.discover_with_evidence(KubernetesDiscoveryRequest(
                namespace=source["namespace"],
                workload_kind=KubernetesWorkloadKind(source["kind"]),
                workload_name=source["name"],
                include_events=False,
                include_configmaps=True,
            ))
            snapshot = CloudWorkloadSnapshot.model_validate(_read_json(run_path / "01-source-snapshot.json"))
            if result.snapshot.workload_identity != snapshot.workload_identity:
                findings.append(_finding("KUBERNETES_WORKLOAD_IDENTITY_MISMATCH", "BLOCKED", "live Kubernetes observation differs from the captured source identity", str(run_path / "01-source-snapshot.json")))
            else:
                findings.append(_finding("KUBERNETES_SOURCE_REOBSERVATION", "PASS", "Kubernetes namespace, workload, topology and artifacts were re-observed read-only", str(run_path / "01-source-snapshot.json")))
            if not result.facts.pods:
                findings.append(_finding("KUBERNETES_PODS_UNOBSERVED", "BLOCKED", "selected workload has no observed pods", str(run_path / "01-source-snapshot.json")))
            elif any((pod.phase or "UNKNOWN") not in {"Running", "Succeeded"} for pod in result.facts.pods):
                findings.append(_finding("KUBERNETES_POD_READINESS_UNVERIFIED", "UNVERIFIED", "one or more observed pods are not Running or Succeeded", str(run_path / "01-source-snapshot.json")))
            else:
                findings.append(_finding("KUBERNETES_POD_READINESS", "PASS", "observed source pods are Running or Succeeded", str(run_path / "01-source-snapshot.json")))
        except Exception as exc:
            findings.append(_finding("KUBERNETES_READ_ONLY_DISCOVERY", "BLOCKED", f"Kubernetes read-only discovery failed: {type(exc).__name__}"))

    output_request_path = run_path / "16-output-preparation-request.json"
    if output_request_path.is_file() and config is not None:
        try:
            request = load_output_request(output_request_path)
            auth_path = run_path / "16-output-preparation-authorization-result.json"
            auth_value = None
            if auth_path.is_file():
                from cora.governance.output import OutputPreparationAuthorizationResult

                auth_value = OutputPreparationAuthorizationResult.model_validate(_read_json(auth_path))
            evidence = output_preflight(request, authorization_result_value=auth_value, config=config, live=True, checked_at=checked_at)
            if evidence.filesystem_type:
                findings.append(_finding("OUTPUT_PARENT_FILESYSTEM", "PASS", f"parent filesystem identified as {evidence.filesystem_type}", str(output_request_path)))
            else:
                findings.append(_finding("OUTPUT_PARENT_FILESYSTEM", "BLOCKED", "parent filesystem type could not be verified", str(output_request_path)))
            if evidence.parent_setgid_observed:
                findings.append(_finding("OUTPUT_PARENT_SETGID_OBSERVED", "UNVERIFIED", "parent directory inherits setgid; exact-mode normalization must be authorized and verified", str(output_request_path), human_approval_needed=True))
            if evidence.acl_status != "BASE_ONLY":
                findings.append(_finding("OUTPUT_ACL_POLICY_UNVERIFIED", "BLOCKED", "ACL evidence does not establish private access from mode bits alone", str(output_request_path)))
            if evidence.output_exists:
                findings.append(_finding("OUTPUT_DESTINATION_EXISTS", "UNVERIFIED", "destination already exists; no-overwrite policy requires explicit inspection", str(output_request_path), human_approval_needed=True))
        except Exception as exc:
            findings.append(_finding("OUTPUT_PARENT_PREFLIGHT_FAILED", "BLOCKED", f"output parent read-only preflight failed: {type(exc).__name__}", str(output_request_path)))
    return findings, observed_host, observed_user


def run_doctor(
    run_path: Path,
    *,
    repo_root: Path,
    live: bool = False,
    profile_path: Path | None = None,
    config: MN5ProviderConfig | None = None,
    checked_at: datetime | None = None,
) -> DoctorReport:
    run_path = run_path.resolve()
    checked = checked_at or datetime.now(timezone.utc)
    findings, bindings = _local_findings(run_path, repo_root)
    observed_host = observed_user = None
    if live:
        live_findings, observed_host, observed_user = _live_findings(
            run_path,
            profile_path=profile_path,
            config=config,
            checked_at=checked,
        )
        findings.extend(live_findings)

    blocking = [item for item in findings if item.status == "BLOCKED"]
    runtime = [item for item in findings if item.requires_compute_node and item.status == "UNVERIFIED"]
    status = DoctorStatus.BLOCKED if blocking else DoctorStatus.READY_WITH_RUNTIME_GUARDS if runtime else DoctorStatus.READY
    report = DoctorReport(
        run_id=run_path.name,
        status=status,
        live=live,
        checked_at=checked,
        findings=tuple(findings),
        evidence_bindings=bindings,
        target_identity=observed_host,
        target_user=observed_user,
    )
    return report.model_copy(update={"canonical_hash": canonical_hash(report)})
