"""Authorization-gated local OCI-to-SIF preparation.

This module deliberately does not provide transfer, Kubernetes, or Slurm
actions.  A conversion is a local, explicitly invoked operation against the
exact source archive bound in the selected run evidence.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.canonical import assert_blueprint_hash
from cora.core.enums import ArtifactAction, ArtifactClass
from cora.core.models import (
    ArtifactDescriptor,
    ArtifactManifest,
    CandidateSelection,
    ExecutionBlueprint,
    TargetCapabilityPassport,
    require_sha256,
    require_utc,
)
from cora.governance.models import (
    CandidateReviewPacket,
    PreparationAuthorizationRecord,
    PreparationAuthorizationResult,
    PreparationAuthorizationStatus,
)
from cora.governance.preparation import authorize_artifact_preparation
from cora.artifacts.resolution import ArtifactResolutionPlan
from cora.providers.mn5_slurm.commands import (
    build_runtime_inspect_command,
    build_runtime_version_command,
    build_sif_list_command,
    build_singularity_build_command,
)
from cora.providers.mn5_slurm.execution import sha256_file


class PreparationValidationError(ValueError):
    """The selected run cannot authorize artifact preparation."""


class PreparationBlockedError(RuntimeError):
    """Preparation preflight did not establish safe conversion prerequisites."""


class PreparationStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


class PreparationAttemptStatus(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


class SIFVerificationStatus(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    NOT_RUN = "NOT_RUN"


class PreparationPreflight(BaseModel):
    """Read-only result; it never creates an output or invokes conversion."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    authorization_type: str = Field(min_length=1)
    authorized_by: str = Field(min_length=1)
    action: ArtifactAction
    source_artifact_id: str = Field(min_length=1)
    source_artifact_reference: str = Field(min_length=1)
    source_sha256_expected: str = Field(min_length=64, max_length=64)
    source_sha256_observed: str | None = None
    source_sha256_verified: bool = False
    conversion_location: str = "LOCAL_CONVERSION_FACILITY"
    conversion_binary: str | None = None
    conversion_tool_version: str | None = None
    conversion_command: tuple[str, ...] = ()
    output_sif_path: str | None = None
    status: PreparationStatus
    blockers: tuple[str, ...] = ()
    target_runtime: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0
    generated_at: datetime

    _utc_generated_at = field_validator("generated_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)
    _sha256_source_expected = field_validator("source_sha256_expected")(require_sha256)
    _sha256_source_observed = field_validator("source_sha256_observed")(require_sha256)


class PreparationAttemptEvidence(BaseModel):
    """Immutable evidence for one explicit conversion attempt."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.artifact-preparation/v1"
    attempt_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    preparation_authorized_by: str = Field(min_length=1)
    authorized_action: ArtifactAction
    source_artifact_id: str = Field(min_length=1)
    source_artifact_reference: str = Field(min_length=1)
    source_sha256_expected: str = Field(min_length=64, max_length=64)
    source_sha256_observed: str | None = None
    source_sha256_verified: bool = False
    conversion_tool: str = Field(min_length=1)
    conversion_tool_version: str | None = None
    conversion_command: tuple[str, ...] = ()
    execution_location: str = "LOCAL_CONVERSION_FACILITY"
    conversion_started_at: datetime
    conversion_finished_at: datetime
    conversion_exit_status: int | None = None
    output_sif_path: str | None = None
    output_sif_sha256: str | None = None
    sif_verification: SIFVerificationStatus = SIFVerificationStatus.NOT_RUN
    status: PreparationAttemptStatus
    failures: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0

    _utc_conversion_started_at = field_validator("conversion_started_at")(require_utc)
    _utc_conversion_finished_at = field_validator("conversion_finished_at")(require_utc)
    _sha256_blueprint_hash = field_validator("blueprint_hash")(require_sha256)
    _sha256_source_expected = field_validator("source_sha256_expected")(require_sha256)
    _sha256_source_observed = field_validator("source_sha256_observed")(require_sha256)
    _sha256_output = field_validator("output_sif_sha256")(require_sha256)


@dataclass(frozen=True)
class PreparationContext:
    run_path: Path
    run_id: str
    blueprint: ExecutionBlueprint
    manifest: ArtifactManifest
    resolution_plan: ArtifactResolutionPlan
    target: TargetCapabilityPassport
    selection: CandidateSelection
    packet: CandidateReviewPacket
    authorization: PreparationAuthorizationRecord
    authorization_result: PreparationAuthorizationResult
    source_artifact: ArtifactDescriptor


@dataclass(frozen=True)
class _CommandObservation:
    return_code: int
    stdout: str
    stderr: str


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # pragma: no cover - error is normalized below
        raise PreparationValidationError(f"invalid JSON evidence: {path.name}") from exc


def _require_file(path: Path) -> None:
    if not path.is_file():
        raise PreparationValidationError(f"required evidence missing: {path.name}")


def _validated(model: Any, path: Path, label: str) -> Any:
    try:
        return model.model_validate(_read_json(path))
    except PreparationValidationError:
        raise
    except Exception as exc:
        raise PreparationValidationError(f"malformed {label}: {path.name}") from exc


def _selection_from_run(run_path: Path, packet: CandidateReviewPacket) -> CandidateSelection:
    path = run_path / "11-candidate-selection.json"
    _require_file(path)
    payload = _read_json(path)
    if payload.get("run_id") != run_path.name:
        raise PreparationValidationError("candidate selection run binding mismatch")
    if payload.get("review_id") != packet.review_id:
        raise PreparationValidationError("candidate selection review binding mismatch")
    try:
        selection = CandidateSelection.model_validate(payload["selection"])
    except Exception as exc:
        raise PreparationValidationError("candidate selection is malformed") from exc
    if selection.selected_candidate_id not in {
        item.candidate.candidate_id for item in packet.candidate_options
    }:
        raise PreparationValidationError("selected candidate is not in the review packet")
    return selection


def load_preparation_context(run_path: Path) -> PreparationContext:
    """Load and fail-closed validate all governance bindings for one run."""

    run_path = run_path.resolve()
    if not run_path.is_dir():
        raise PreparationValidationError(f"run directory missing: {run_path}")
    run_id = run_path.name
    for name in (
        "01-source-snapshot.json",
        "05-artifact-manifest.json",
        "05-artifact-resolution-plan.json",
        "06-target-capability-passport.json",
        "10-candidate-review-packet.json",
        "11-candidate-selection.json",
        "11-execution-blueprint.json",
        "12-preparation-authorization.json",
        "12-preparation-authorization-result.json",
    ):
        _require_file(run_path / name)

    from cora.core.models import CloudWorkloadSnapshot

    snapshot = _validated(CloudWorkloadSnapshot, run_path / "01-source-snapshot.json", "source snapshot")
    manifest = _validated(ArtifactManifest, run_path / "05-artifact-manifest.json", "artifact manifest")
    resolution_plan = _validated(
        ArtifactResolutionPlan,
        run_path / "05-artifact-resolution-plan.json",
        "artifact resolution plan",
    )
    target = _validated(
        TargetCapabilityPassport,
        run_path / "06-target-capability-passport.json",
        "target capability passport",
    )
    packet = _validated(
        CandidateReviewPacket,
        run_path / "10-candidate-review-packet.json",
        "candidate review packet",
    )
    blueprint = _validated(ExecutionBlueprint, run_path / "11-execution-blueprint.json", "execution blueprint")
    selection = _selection_from_run(run_path, packet)

    try:
        assert_blueprint_hash(blueprint)
    except Exception as exc:
        raise PreparationValidationError("execution blueprint canonical hash mismatch") from exc

    auth_payload = _read_json(run_path / "12-preparation-authorization.json")
    result_payload = _read_json(run_path / "12-preparation-authorization-result.json")
    if auth_payload.get("run_id") != run_id or result_payload.get("run_id") != run_id:
        raise PreparationValidationError("preparation authorization run binding mismatch")
    if auth_payload.get("artifact_manifest_id") != manifest.manifest_id:
        raise PreparationValidationError("preparation authorization manifest binding mismatch")
    if auth_payload.get("artifact_resolution_plan_id") != resolution_plan.plan_id:
        raise PreparationValidationError("preparation authorization plan binding mismatch")

    try:
        authorization = PreparationAuthorizationRecord.model_validate(auth_payload["authorization"])
        stored_result = PreparationAuthorizationResult.model_validate(result_payload["result"])
    except Exception as exc:
        raise PreparationValidationError("preparation authorization evidence is malformed") from exc

    if blueprint.workload_snapshot_id != snapshot.snapshot_id:
        raise PreparationValidationError("blueprint/source snapshot binding mismatch")
    if blueprint.artifact_manifest_id != manifest.manifest_id:
        raise PreparationValidationError("blueprint/artifact manifest binding mismatch")
    if blueprint.artifact_resolution_plan_id != resolution_plan.plan_id:
        raise PreparationValidationError("blueprint/resolution plan binding mismatch")
    if blueprint.selected_candidate.candidate_id != selection.selected_candidate_id:
        raise PreparationValidationError("blueprint/selection candidate binding mismatch")
    if blueprint.target_capability_passport_id != target.passport_id:
        raise PreparationValidationError("blueprint/target passport binding mismatch")
    if resolution_plan.manifest_id != manifest.manifest_id:
        raise PreparationValidationError("resolution plan/manifest binding mismatch")
    if resolution_plan.workload_snapshot_id != snapshot.snapshot_id:
        raise PreparationValidationError("resolution plan/source snapshot binding mismatch")
    if authorization.blueprint_id != blueprint.blueprint_id:
        raise PreparationValidationError("preparation authorization blueprint binding mismatch")
    if authorization.authorization_type != "ARTIFACT_PREPARATION":
        raise PreparationValidationError("unsupported preparation authorization type")
    if authorization.blueprint_hash != blueprint.canonical_hash:
        raise PreparationValidationError("preparation authorization blueprint hash mismatch")
    if stored_result.blueprint_id != blueprint.blueprint_id:
        raise PreparationValidationError("preparation result blueprint binding mismatch")
    if stored_result.status is not PreparationAuthorizationStatus.AUTHORIZED:
        raise PreparationValidationError("stored preparation authorization is not AUTHORIZED")

    reevaluated = authorize_artifact_preparation(blueprint, resolution_plan, authorization)
    if reevaluated.status is not PreparationAuthorizationStatus.AUTHORIZED:
        raise PreparationValidationError(
            "preparation authorization re-evaluation blocked: "
            + ",".join(reevaluated.reasons)
        )
    if stored_result != reevaluated:
        raise PreparationValidationError("stored preparation result does not match re-evaluation")
    # The preparation governance contract permits one authorization to cover
    # every explicitly planned preparation action.  This context is consumed
    # only by the conversion path: it must require CONVERT_CONTAINER, but it
    # must not reject a valid combined CONVERT_CONTAINER/STAGE_PRIVATE scope.
    # STAGE_PRIVATE remains independently governed by the staging request and
    # staging authorization consumers; this module never performs staging.
    if ArtifactAction.CONVERT_CONTAINER not in authorization.action_scope:
        raise PreparationValidationError(
            "preparation authorization does not include CONVERT_CONTAINER"
        )

    conversion_items = tuple(
        item
        for item in resolution_plan.items
        if item.artifact.required and item.planned_action is ArtifactAction.CONVERT_CONTAINER
    )
    if len(conversion_items) != 1:
        raise PreparationValidationError("exactly one required CONVERT_CONTAINER item is required")
    conversion_item = conversion_items[0]
    manifest_artifacts = {
        item.artifact_id: item for item in manifest.artifacts
    }
    manifest_artifact = manifest_artifacts.get(conversion_item.artifact.artifact_id)
    if manifest_artifact is None or manifest_artifact != conversion_item.artifact:
        raise PreparationValidationError("conversion artifact does not match manifest evidence")
    if manifest_artifact.artifact_class is not ArtifactClass.PRIVATE_SOURCE_ONLY:
        raise PreparationValidationError("conversion artifact is not PRIVATE_SOURCE_ONLY")
    if manifest_artifact.metadata.get("source_format") != "OCI":
        raise PreparationValidationError("conversion artifact source format is not OCI")
    if manifest_artifact.digest is None:
        raise PreparationValidationError("conversion artifact has no bound SHA-256")

    return PreparationContext(
        run_path=run_path,
        run_id=run_id,
        blueprint=blueprint,
        manifest=manifest,
        resolution_plan=resolution_plan,
        target=target,
        selection=selection,
        packet=packet,
        authorization=authorization,
        authorization_result=reevaluated,
        source_artifact=manifest_artifact,
    )


def _safe_output_path(run_path: Path, output: Path) -> Path:
    output = output.expanduser().resolve()
    root = (run_path / "artifact-preparation").resolve()
    try:
        output.relative_to(root)
    except ValueError as exc:
        raise PreparationValidationError(
            "SIF output must be inside the active run artifact-preparation directory"
        ) from exc
    if output.suffix != ".sif":
        raise PreparationValidationError("SIF output must use the .sif suffix")
    if output.exists():
        raise PreparationValidationError("SIF output already exists; overwrite is forbidden")
    return output


def _resolve_conversion_binary(explicit: str | None) -> tuple[str | None, tuple[str, ...], str | None]:
    candidate = explicit or os.environ.get("CORA_LOCAL_SINGULARITY_BIN") or shutil.which("singularity")
    if not candidate:
        return None, (), None
    binary = str(Path(candidate).expanduser().resolve())
    if not Path(binary).is_file() or not os.access(binary, os.X_OK):
        return binary, (), "CONVERSION_BINARY_NOT_EXECUTABLE"
    try:
        argv = build_runtime_version_command(binary)
    except Exception:
        return binary, (), "UNSUPPORTED_CONVERSION_BINARY"
    observation = _run_command(argv, timeout=30)
    if observation.return_code != 0:
        return binary, argv, "CONVERSION_TOOL_VERSION_CHECK_FAILED"
    version = next((line.strip() for line in observation.stdout.splitlines() if line.strip()), "UNKNOWN")
    return binary, argv, version


def _run_command(argv: tuple[str, ...], *, timeout: int) -> _CommandObservation:
    try:
        result = subprocess.run(
            list(argv),
            capture_output=True,
            text=True,
            check=False,
            shell=False,
            timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return _CommandObservation(return_code=126, stdout="", stderr=type(exc).__name__)
    return _CommandObservation(
        return_code=result.returncode,
        stdout=result.stdout,
        stderr=result.stderr,
    )


def _planned_output(context: PreparationContext, output_sif: Path | None) -> Path:
    if output_sif is not None:
        return _safe_output_path(context.run_path, output_sif)
    return _safe_output_path(
        context.run_path,
        context.run_path
        / "artifact-preparation"
        / "pending"
        / f"{_artifact_output_stem(context.source_artifact)}.sif",
    )


def _artifact_output_stem(artifact: ArtifactDescriptor) -> str:
    value = artifact.logical_name.rsplit("/", 1)[-1]
    value = value.split("@", 1)[0].replace(":", "-")
    value = re.sub(r"[^A-Za-z0-9_.-]+", "-", value).strip(".-")
    return value or artifact.artifact_id


def _verified_oci_archive_binding(
    source: ArtifactDescriptor,
    *,
    expected_sha256: str,
    run_id: str,
    source_snapshot_id: str,
) -> bool:
    """Check the immutable OCI evidence contract used by preparation.

    Generic artifact evidence is copied onto the descriptor with the
    ``verified_*`` metadata fields.  The evidence is trusted here only when
    its run and snapshot bindings, evidence-bundle provenance, digest kind,
    and descriptor digest all agree.  The older P0-C manifest format remains
    supported through its explicit legacy digest fields.
    """

    metadata = source.metadata
    generic_bundle_id = metadata.get("evidence_bundle_id")
    generic_binding = (
        metadata.get("source_format") == "OCI"
        and metadata.get("verified_digest_kind") == "oci_archive_sha256"
        and metadata.get("verified_source_sha256") == expected_sha256
        and source.digest == expected_sha256
        and metadata.get("evidence_run_id") == run_id
        and metadata.get("source_snapshot_id") == source_snapshot_id
        and bool(generic_bundle_id)
        and f"artifact-evidence:{generic_bundle_id}" in source.provenance
    )
    legacy_binding = (
        metadata.get("source_format") == "OCI"
        and metadata.get("digest_kind") == "oci_archive_sha256"
        and metadata.get("oci_archive_sha256") == source.digest == expected_sha256
    )
    return generic_binding or legacy_binding


def preflight_preparation(
    context: PreparationContext,
    *,
    expected_source_sha256: str | None = None,
    expected_source_reference: Path | None = None,
    conversion_binary: str | None = None,
    output_sif: Path | None = None,
    generated_at: datetime | None = None,
) -> PreparationPreflight:
    """Perform read-only authorization, source, tool, and output checks."""

    generated_at = generated_at or datetime.now(timezone.utc)
    blockers: set[str] = set()
    source = context.source_artifact
    expected = expected_source_sha256 or source.digest
    if expected is None:
        blockers.add("SOURCE_SHA256_MISSING")
        expected = "0" * 64
    if source.digest != expected:
        blockers.add("SOURCE_SHA256_MANIFEST_BINDING_MISMATCH")
    metadata_hash = (
        source.metadata.get("verified_source_sha256")
        or source.metadata.get("oci_archive_sha256")
    )
    if metadata_hash != expected:
        blockers.add("SOURCE_SHA256_EVIDENCE_BINDING_MISMATCH")

    observed: str | None = None
    source_path = Path(source.uri_or_reference).expanduser()
    if not source_path.is_absolute():
        blockers.add("SOURCE_ARTIFACT_REFERENCE_NOT_ABSOLUTE")
    else:
        if expected_source_reference is not None and source_path.resolve() != expected_source_reference.expanduser().resolve():
            blockers.add("SOURCE_ARTIFACT_REFERENCE_BINDING_MISMATCH")
        if not source_path.is_file():
            blockers.add("SOURCE_ARTIFACT_NOT_FOUND")
        else:
            try:
                observed = sha256_file(source_path)
            except OSError:
                blockers.add("SOURCE_ARTIFACT_HASH_READ_FAILED")
            else:
                if observed != expected:
                    blockers.add("SOURCE_SHA256_MISMATCH")
                if source.size is not None and source_path.stat().st_size != source.size:
                    blockers.add("SOURCE_SIZE_MISMATCH")

    archive_hash_bound = _verified_oci_archive_binding(
        source,
        expected_sha256=expected,
        run_id=context.run_id,
        source_snapshot_id=context.blueprint.workload_snapshot_id,
    )
    if source.mutable and not archive_hash_bound:
        blockers.add("SOURCE_ARTIFACT_MUTABLE")
    if context.target.container_runtime and not any(
        value.upper() in {"SINGULARITY_CE", "APPTAINER", "SINGULARITY"}
        for value in context.target.container_runtime
    ):
        blockers.add("TARGET_SIF_RUNTIME_NOT_DECLARED")

    binary, _, version_or_error = _resolve_conversion_binary(conversion_binary)
    tool_version: str | None = None
    if binary is None:
        blockers.add("LOCAL_CONVERSION_FACILITY_UNAVAILABLE")
    elif version_or_error in {
        "CONVERSION_BINARY_NOT_EXECUTABLE",
        "UNSUPPORTED_CONVERSION_BINARY",
        "CONVERSION_TOOL_VERSION_CHECK_FAILED",
    }:
        blockers.add(version_or_error)
    else:
        tool_version = version_or_error

    planned_output: Path | None = None
    try:
        planned_output = _planned_output(context, output_sif)
    except PreparationValidationError as exc:
        blockers.add(str(exc))

    command: tuple[str, ...] = ()
    if binary and planned_output and not blockers:
        command = build_singularity_build_command(
            binary,
            str(planned_output),
            str(source_path.resolve()),
            source_scheme="oci-archive",
        )

    return PreparationPreflight(
        run_id=context.run_id,
        candidate_id=context.blueprint.selected_candidate.candidate_id,
        blueprint_id=context.blueprint.blueprint_id,
        blueprint_hash=context.blueprint.canonical_hash or "0" * 64,
        artifact_manifest_id=context.manifest.manifest_id,
        artifact_resolution_plan_id=context.resolution_plan.plan_id,
        authorization_type=context.authorization.authorization_type,
        authorized_by=context.authorization.authorized_by,
        action=ArtifactAction.CONVERT_CONTAINER,
        source_artifact_id=source.artifact_id,
        source_artifact_reference=str(source_path),
        source_sha256_expected=expected,
        source_sha256_observed=observed,
        source_sha256_verified=(observed == expected and not {
            "SOURCE_SHA256_MISSING",
            "SOURCE_SHA256_MANIFEST_BINDING_MISMATCH",
            "SOURCE_SHA256_EVIDENCE_BINDING_MISMATCH",
            "SOURCE_SHA256_MISMATCH",
            "SOURCE_SIZE_MISMATCH",
        } & blockers),
        conversion_binary=binary,
        conversion_tool_version=tool_version,
        conversion_command=command,
        output_sif_path=str(planned_output) if planned_output else None,
        status=PreparationStatus.READY if not blockers else PreparationStatus.BLOCKED,
        blockers=tuple(sorted(blockers)),
        target_runtime=context.target.container_runtime,
        generated_at=generated_at,
    )


def _new_attempt_id(run_path: Path, requested: str | None = None) -> str:
    value = requested or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-convert-container"
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value) is None:
        raise PreparationValidationError("unsafe preparation attempt ID")
    if (run_path / "artifact-preparation" / value).exists():
        raise PreparationValidationError("DUPLICATE_PREPARATION_ATTEMPT")
    return value


def _exclusive_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as handle:
        json.dump(
            value.model_dump(mode="json") if hasattr(value, "model_dump") else value,
            handle,
            indent=2,
            sort_keys=True,
        )
        handle.write("\n")


def _failure_message(observation: _CommandObservation) -> str:
    text = (observation.stderr or observation.stdout).strip().splitlines()
    if not text:
        return f"conversion command exited with status {observation.return_code}"
    # Conversion output is not evidence data; retain only a bounded diagnostic.
    return text[-1][:500]


def _verify_sif(binary: str, path: Path) -> tuple[str | None, SIFVerificationStatus, tuple[str, ...]]:
    failures: list[str] = []
    if not path.is_file():
        return None, SIFVerificationStatus.FAIL, ("SIF_OUTPUT_MISSING",)
    try:
        digest = sha256_file(path)
    except OSError:
        return None, SIFVerificationStatus.FAIL, ("SIF_HASH_READ_FAILED",)
    inspect = _run_command(build_runtime_inspect_command(binary, str(path.resolve())), timeout=60)
    if inspect.return_code != 0:
        failures.append("SIF_INSPECT_FAILED")
    listing = _run_command(build_sif_list_command(binary, str(path.resolve())), timeout=60)
    if listing.return_code != 0:
        failures.append("SIF_LIST_FAILED")
    return digest, SIFVerificationStatus.PASS if not failures else SIFVerificationStatus.FAIL, tuple(failures)


def execute_container_conversion(
    context: PreparationContext,
    *,
    expected_source_sha256: str,
    expected_source_reference: Path | None = None,
    conversion_binary: str,
    output_sif: Path | None = None,
    attempt_id: str | None = None,
    timeout: int = 3600,
) -> PreparationAttemptEvidence:
    """Run one explicitly authorized local conversion and verify its SIF."""

    attempt = _new_attempt_id(context.run_path, attempt_id)
    attempt_dir = context.run_path / "artifact-preparation" / attempt
    default_output = attempt_dir / f"{_artifact_output_stem(context.source_artifact)}.sif"
    selected_output = output_sif or default_output
    preflight = preflight_preparation(
        context,
        expected_source_sha256=expected_source_sha256,
        expected_source_reference=expected_source_reference,
        conversion_binary=conversion_binary,
        output_sif=selected_output,
    )
    if preflight.status is not PreparationStatus.READY:
        raise PreparationBlockedError(";".join(preflight.blockers))

    attempt_dir.mkdir(parents=True, exist_ok=False)
    output_path = Path(preflight.output_sif_path or selected_output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)
    source_path = Path(preflight.source_artifact_reference)
    command = preflight.conversion_command
    _exclusive_json(
        attempt_dir / "attempt-start.json",
        {
            "attempt_id": attempt,
            "run_id": context.run_id,
            "blueprint_id": context.blueprint.blueprint_id,
            "blueprint_hash": context.blueprint.canonical_hash,
            "authorized_by": context.authorization.authorized_by,
            "authorized_action": ArtifactAction.CONVERT_CONTAINER.value,
            "source_artifact_reference": str(source_path),
            "source_sha256_expected": expected_source_sha256,
            "conversion_command": list(command),
            "started_at": started.isoformat(),
            "remote_writes_performed": False,
            "slurm_submission_attempts": 0,
            "kubernetes_mutations": 0,
        },
    )

    observation = _run_command(command, timeout=timeout)
    finished = datetime.now(timezone.utc)
    failures: list[str] = []
    blockers: list[str] = []
    observed_source: str | None = None
    try:
        observed_source = sha256_file(source_path)
    except OSError:
        failures.append("SOURCE_HASH_READ_FAILED_AFTER_CONVERSION")
    if observed_source != expected_source_sha256:
        failures.append("SOURCE_SHA256_CHANGED_OR_MISMATCHED_AFTER_CONVERSION")
    if observation.return_code != 0:
        failures.append(_failure_message(observation))

    output_hash: str | None = None
    if output_path.is_file():
        try:
            output_hash = sha256_file(output_path)
        except OSError:
            failures.append("SIF_HASH_READ_FAILED")
    sif_status = SIFVerificationStatus.NOT_RUN
    if observation.return_code == 0 and not failures:
        output_hash, sif_status, sif_failures = _verify_sif(
            preflight.conversion_binary or conversion_binary,
            output_path,
        )
        failures.extend(sif_failures)
    else:
        blockers.append("SIF_VERIFICATION_NOT_RUN")

    status = (
        PreparationAttemptStatus.SUCCEEDED
        if observation.return_code == 0 and not failures and sif_status is SIFVerificationStatus.PASS
        else PreparationAttemptStatus.FAILED
    )
    if status is PreparationAttemptStatus.FAILED and not blockers:
        blockers.append("ARTIFACT_PREPARATION_FAILED")

    evidence = PreparationAttemptEvidence(
        attempt_id=attempt,
        run_id=context.run_id,
        candidate_id=context.blueprint.selected_candidate.candidate_id,
        blueprint_id=context.blueprint.blueprint_id,
        blueprint_hash=context.blueprint.canonical_hash or "0" * 64,
        artifact_manifest_id=context.manifest.manifest_id,
        artifact_resolution_plan_id=context.resolution_plan.plan_id,
        preparation_authorized_by=context.authorization.authorized_by,
        authorized_action=ArtifactAction.CONVERT_CONTAINER,
        source_artifact_id=context.source_artifact.artifact_id,
        source_artifact_reference=str(source_path),
        source_sha256_expected=expected_source_sha256,
        source_sha256_observed=observed_source,
        source_sha256_verified=observed_source == expected_source_sha256,
        conversion_tool=preflight.conversion_binary or conversion_binary,
        conversion_tool_version=preflight.conversion_tool_version,
        conversion_command=command,
        conversion_started_at=started,
        conversion_finished_at=finished,
        conversion_exit_status=observation.return_code,
        output_sif_path=str(output_path),
        output_sif_sha256=output_hash,
        sif_verification=sif_status,
        status=status,
        failures=tuple(failures),
        blockers=tuple(blockers),
    )
    _exclusive_json(attempt_dir / "preparation-evidence.json", evidence)
    return evidence


def load_preparation_evidence(run_path: Path, attempt_id: str) -> PreparationAttemptEvidence:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", attempt_id) is None:
        raise PreparationValidationError("unsafe preparation attempt ID")
    path = run_path / "artifact-preparation" / attempt_id / "preparation-evidence.json"
    _require_file(path)
    try:
        evidence = PreparationAttemptEvidence.model_validate(_read_json(path))
    except Exception as exc:
        raise PreparationValidationError("preparation evidence is malformed") from exc
    if evidence.run_id != run_path.name or evidence.attempt_id != attempt_id:
        raise PreparationValidationError("preparation evidence run/attempt binding mismatch")
    return evidence


def verify_recorded_sif(evidence: PreparationAttemptEvidence) -> tuple[str | None, SIFVerificationStatus, tuple[str, ...]]:
    """Read-only verification of the SIF referenced by an evidence record."""

    if evidence.output_sif_path is None or evidence.conversion_tool is None:
        return None, SIFVerificationStatus.FAIL, ("SIF_REFERENCE_MISSING",)
    digest, status, failures = _verify_sif(
        evidence.conversion_tool,
        Path(evidence.output_sif_path),
    )
    if digest != evidence.output_sif_sha256:
        failures = tuple((*failures, "SIF_SHA256_EVIDENCE_MISMATCH"))
        status = SIFVerificationStatus.FAIL
    return digest, status, failures
