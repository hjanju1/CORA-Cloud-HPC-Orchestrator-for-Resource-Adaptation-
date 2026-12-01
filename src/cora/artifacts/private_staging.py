"""Governed staging of non-container private artifacts.

The SIF staging contract is intentionally kept separate because its historical
evidence is part of the P0-C audit trail.  This module reuses the same run,
blueprint, resolution-plan, target-passport, and provider boundaries for
ordinary private files and model archives.  It never treats a Kubernetes PVC
as a file and it never grants execution authority.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
import json
from pathlib import Path, PurePosixPath
import re
import tarfile
from typing import Any, Mapping

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cora.core.canonical import assert_blueprint_hash, sha256_digest
from cora.core.enums import ApprovalDecision, ArtifactAction, ArtifactClass
from cora.core.models import (
    ArtifactDescriptor,
    ArtifactManifest,
    ExecutionBlueprint,
    TargetCapabilityPassport,
    require_sha256,
    require_utc,
)
from cora.providers.mn5_slurm.execution import sha256_file
from cora.providers.mn5_slurm.staging import (
    MN5StagingActions,
    RemoteStagingPreflight,
    StagingTransferObservation,
    TargetArtifactVerification,
)

from .resolution import ArtifactResolutionPlan


class PrivateArtifactStagingError(ValueError):
    """A private-artifact request or evidence binding is invalid."""


class PrivateArtifactStagingBlocked(RuntimeError):
    """The requested private-artifact action is not authorized or ready."""


class PrivateArtifactKind(str, Enum):
    DATASET_FILE = "DATASET_FILE"
    MODEL_ARCHIVE = "MODEL_ARCHIVE"


class PrivateStagingStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


class PrivateStagingAuthorizationStatus(str, Enum):
    AUTHORIZED = "AUTHORIZED"
    DENIED = "DENIED"
    BLOCKED = "BLOCKED"


class PrivateArtifactStagingRequest(BaseModel):
    """One exact, run-bound private dataset or model staging request."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.private-artifact-staging-request/v1"
    request_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    artifact_id: str = Field(min_length=1)
    artifact_type: str = Field(min_length=1)
    logical_name: str = Field(min_length=1)
    staging_kind: PrivateArtifactKind
    source_path: str = Field(min_length=1)
    source_sha256: str = Field(min_length=64, max_length=64)
    source_digest_kind: str = Field(min_length=1)
    approved_target_root: str = Field(min_length=1)
    destination_path: str = Field(min_length=1)
    materialization_directory: str | None = None
    target_platform: str = Field(min_length=1)
    target_identity: str = Field(min_length=1)
    ssh_host: str = Field(min_length=1)
    ssh_user: str = Field(min_length=1)
    transfer_host: str = Field(min_length=1)
    transfer_user: str = Field(min_length=1)
    expected_inventory_sha256: str | None = None
    expected_file_count: int | None = Field(default=None, ge=1)
    expected_total_bytes: int | None = Field(default=None, ge=1)
    expected_member_sha256: dict[str, str] = Field(default_factory=dict)
    model_revision: str | None = None
    action_scope: tuple[ArtifactAction, ...] = (ArtifactAction.STAGE_PRIVATE,)
    created_at: datetime
    created_by: str = Field(min_length=1)
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha256_fields = field_validator(
        "blueprint_hash", "source_sha256", "expected_inventory_sha256", "canonical_hash"
    )(require_sha256)

    @field_validator("source_path", "approved_target_root", "destination_path", "materialization_directory")
    @classmethod
    def _safe_paths(cls, value: str | None, info: Any) -> str | None:
        if value is None:
            return value
        _safe_absolute_path(value, info.field_name)
        return value

    @field_validator("request_id")
    @classmethod
    def _safe_request_id(cls, value: str) -> str:
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", value) is None:
            raise ValueError("unsafe private artifact staging request ID")
        return value

    @model_validator(mode="after")
    def _validate_scope_and_paths(self) -> "PrivateArtifactStagingRequest":
        if self.action_scope != (ArtifactAction.STAGE_PRIVATE,):
            raise ValueError("private artifact staging scope must be exactly STAGE_PRIVATE")
        if not _under_root(self.destination_path, self.approved_target_root):
            raise ValueError("destination is outside the approved target root")
        if self.materialization_directory is not None and not _under_root(
            self.materialization_directory, self.approved_target_root
        ):
            raise ValueError("materialization directory is outside the approved target root")
        if self.staging_kind is PrivateArtifactKind.MODEL_ARCHIVE:
            if not self.materialization_directory:
                raise ValueError("model archive staging requires a materialization directory")
            if self.expected_inventory_sha256 is None or self.expected_file_count is None:
                raise ValueError("model archive staging requires an expected inventory")
            if len(self.expected_member_sha256) != self.expected_file_count:
                raise ValueError("model archive staging requires per-member SHA-256 evidence")
            for name, digest in self.expected_member_sha256.items():
                normalized = PurePosixPath(name)
                if not name or normalized.is_absolute() or ".." in normalized.parts or "/" in name:
                    raise ValueError("model archive member path is unsafe")
                if re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                    raise ValueError("model archive member SHA-256 is invalid")
        return self


class PrivateArtifactStagingAuthorization(BaseModel):
    """Explicit human decision for exactly one private-artifact request."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_type: str = "PRIVATE_ARTIFACT_STAGING"
    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    artifact_id: str = Field(min_length=1)
    source_path: str = Field(min_length=1)
    source_sha256: str = Field(min_length=64, max_length=64)
    destination_path: str = Field(min_length=1)
    action_scope: tuple[ArtifactAction, ...] = (ArtifactAction.STAGE_PRIVATE,)
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha256_fields = field_validator("request_hash", "source_sha256")(require_sha256)


class PrivateArtifactAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    request_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    status: PrivateStagingAuthorizationStatus
    authorized_actions: tuple[ArtifactAction, ...] = ()
    authorized_by: str | None = None
    reasons: tuple[str, ...] = ()

    _sha256_request_hash = field_validator("request_hash")(require_sha256)


class PrivateArtifactStagingPreflight(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    request_id: str
    run_id: str
    artifact_id: str
    source_path: str
    source_sha256_recorded: str
    source_sha256_observed: str | None = None
    source_permissions: str | None = None
    destination_path: str
    materialization_directory: str | None = None
    target_preflight: RemoteStagingPreflight | None = None
    authorization_status: str = "MISSING"
    status: PrivateStagingStatus
    blockers: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    slurm_submission_attempts: int = 0
    kubernetes_mutations: int = 0
    generated_at: datetime

    _utc_generated_at = field_validator("generated_at")(require_utc)
    _sha256_fields = field_validator("source_sha256_recorded", "source_sha256_observed")(require_sha256)


class PrivateArtifactStagingVerification(BaseModel):
    """Immutable read-only target verification bound to a request and attempt."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.private-artifact-staging-verification/v1"
    request_id: str
    request_hash: str
    attempt_id: str
    run_id: str
    blueprint_id: str
    blueprint_hash: str
    artifact_id: str
    staging_kind: PrivateArtifactKind
    source_sha256: str
    target_path: str
    materialization_directory: str | None = None
    target_sha256: str | None = None
    status: str = Field(pattern=r"^(PASS|FAIL)$")
    failures: tuple[str, ...] = ()
    verified_at: datetime

    _utc_verified_at = field_validator("verified_at")(require_utc)
    _sha256_fields = field_validator(
        "request_hash", "blueprint_hash", "source_sha256", "target_sha256"
    )(require_sha256)


class PrivateArtifactStagingContext:
    def __init__(
        self,
        *,
        run_path: Path,
        blueprint: ExecutionBlueprint,
        manifest: ArtifactManifest,
        resolution_plan: ArtifactResolutionPlan,
        target: TargetCapabilityPassport,
        artifact: ArtifactDescriptor,
        resolution_item: Any,
    ) -> None:
        self.run_path = run_path
        self.blueprint = blueprint
        self.manifest = manifest
        self.resolution_plan = resolution_plan
        self.target = target
        self.artifact = artifact
        self.resolution_item = resolution_item


def _safe_absolute_path(value: str, label: str = "path") -> str:
    if (
        not value.startswith("/")
        or any(char in value for char in (";", "|", "&", "`", "\n", "\r", " "))
        or ".." in value.split("/")
    ):
        raise ValueError(f"{label} must be a safe absolute path")
    return value


def _under_root(path: str, root: str) -> bool:
    root_value = root.rstrip("/") or "/"
    return path.startswith(root_value + "/")


def private_staging_request_hash(request: PrivateArtifactStagingRequest) -> str:
    return sha256_digest(request.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_private_staging_request_hash(request: PrivateArtifactStagingRequest) -> None:
    if request.canonical_hash != private_staging_request_hash(request):
        raise PrivateArtifactStagingError("private artifact staging request canonical hash mismatch")


def _load_model(model: type[BaseModel], path: Path, label: str) -> Any:
    try:
        return model.model_validate(json.loads(path.read_text(encoding="utf-8")))
    except Exception as exc:
        raise PrivateArtifactStagingError(f"invalid {label}: {path.name}") from exc


def load_private_artifact_staging_context(run_path: Path, artifact_id: str) -> PrivateArtifactStagingContext:
    blueprint = _load_model(ExecutionBlueprint, run_path / "11-execution-blueprint.json", "execution blueprint")
    manifest = _load_model(ArtifactManifest, run_path / "05-artifact-manifest.json", "artifact manifest")
    plan = _load_model(ArtifactResolutionPlan, run_path / "05-artifact-resolution-plan.json", "artifact resolution plan")
    target = _load_model(TargetCapabilityPassport, run_path / "06-target-capability-passport.json", "target capability passport")
    try:
        assert_blueprint_hash(blueprint)
    except Exception as exc:
        raise PrivateArtifactStagingError("execution blueprint canonical hash mismatch") from exc
    if blueprint.artifact_manifest_id != manifest.manifest_id or plan.manifest_id != manifest.manifest_id:
        raise PrivateArtifactStagingError("artifact manifest binding mismatch")
    if blueprint.artifact_resolution_plan_id != plan.plan_id:
        raise PrivateArtifactStagingError("artifact resolution plan binding mismatch")
    if blueprint.target_capability_passport_id != target.passport_id:
        raise PrivateArtifactStagingError("target capability passport binding mismatch")
    artifact = next((item for item in manifest.artifacts if item.artifact_id == artifact_id), None)
    if artifact is None:
        raise PrivateArtifactStagingError("unknown artifact ID")
    item = next((entry for entry in plan.items if entry.artifact.artifact_id == artifact_id), None)
    if item is None or item.artifact.model_dump(mode="python") != artifact.model_dump(mode="python"):
        raise PrivateArtifactStagingError("artifact resolution item is not bound to the manifest")
    if item.planned_action is not ArtifactAction.STAGE_PRIVATE or item.status.value != "RESOLVED":
        raise PrivateArtifactStagingError("artifact is not resolved for STAGE_PRIVATE")
    if artifact.artifact_class is not ArtifactClass.PRIVATE_SOURCE_ONLY:
        raise PrivateArtifactStagingError("private staging requires PRIVATE_SOURCE_ONLY classification")
    metadata = artifact.metadata
    if metadata.get("evidence_run_id") != run_path.name:
        raise PrivateArtifactStagingError("artifact evidence run binding mismatch")
    if metadata.get("source_snapshot_id") != manifest.workload_snapshot_id:
        raise PrivateArtifactStagingError("artifact evidence source snapshot binding mismatch")
    if not metadata.get("evidence_bundle_id") or not artifact.provenance:
        raise PrivateArtifactStagingError("artifact evidence provenance is incomplete")
    source_sha = metadata.get("verified_source_sha256")
    source_path = metadata.get("verified_materialized_reference") or artifact.uri_or_reference
    if not source_sha or not source_path:
        raise PrivateArtifactStagingError("verified source artifact binding is incomplete")
    if artifact.artifact_type == "storage_reference":
        raise PrivateArtifactStagingError("Kubernetes storage references are not transferable artifacts")
    return PrivateArtifactStagingContext(
        run_path=run_path,
        blueprint=blueprint,
        manifest=manifest,
        resolution_plan=plan,
        target=target,
        artifact=artifact,
        resolution_item=item,
    )


def _target_values(context: PrivateArtifactStagingContext) -> tuple[str, str]:
    metadata = context.target.provider_metadata
    target_id = metadata.get("target_id") or "mn5"
    identity = metadata.get("live_target_identity")
    if not identity:
        raise PrivateArtifactStagingError("target passport lacks live target identity")
    return target_id, identity


def _archive_inventory(path: Path) -> tuple[tuple[dict[str, Any], ...], str, int]:
    entries: list[dict[str, Any]] = []
    try:
        with tarfile.open(path, "r:*") as archive:
            for member in archive.getmembers():
                if member.isdir():
                    continue
                name = member.name.lstrip("./")
                normalized = PurePosixPath(name)
                if not name or normalized.is_absolute() or ".." in normalized.parts:
                    raise PrivateArtifactStagingError("MODEL_ARCHIVE_UNSAFE_MEMBER")
                if not member.isfile() or member.issym() or member.islnk():
                    raise PrivateArtifactStagingError("MODEL_ARCHIVE_NON_REGULAR_MEMBER")
                stream = archive.extractfile(member)
                if stream is None:
                    raise PrivateArtifactStagingError("MODEL_ARCHIVE_MEMBER_UNREADABLE")
                digest = __import__("hashlib").sha256()
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
                entries.append({"name": name, "size": member.size, "sha256": digest.hexdigest()})
    except PrivateArtifactStagingError:
        raise
    except (OSError, tarfile.TarError) as exc:
        raise PrivateArtifactStagingError("MODEL_ARCHIVE_READ_FAILED") from exc
    if len({item["name"] for item in entries}) != len(entries):
        raise PrivateArtifactStagingError("MODEL_ARCHIVE_DUPLICATE_MEMBER")
    entries.sort(key=lambda item: item["name"])
    total = sum(int(item["size"]) for item in entries)
    return tuple(entries), sha256_digest(entries), total


def _verify_source(context: PrivateArtifactStagingContext) -> tuple[str, str | None, int | None, tuple[dict[str, Any], ...] | None]:
    artifact = context.artifact
    metadata = artifact.metadata
    source = Path(metadata.get("verified_materialized_reference") or artifact.uri_or_reference).expanduser()
    if source.is_symlink() or not source.is_file():
        raise PrivateArtifactStagingError("SOURCE_ARTIFACT_MISSING_OR_SYMLINK")
    # Source artifacts may live in a controlled operator workspace or a
    # repository checkout with project-level write bits.  They are still
    # required to be regular, non-symlink files.  Restrictive mode enforcement
    # applies to the remote private destination and is recorded by the
    # provider; the source mode is retained in the request-producing audit
    # context rather than silently changing a user file.
    expected = metadata.get("verified_source_sha256") or artifact.digest
    if not expected:
        raise PrivateArtifactStagingError("SOURCE_ARTIFACT_SHA256_MISSING")
    observed = sha256_file(source)
    if observed != expected:
        raise PrivateArtifactStagingError("SOURCE_ARTIFACT_SHA256_MISMATCH")
    if artifact.artifact_type == "model":
        entries, inventory_hash, total = _archive_inventory(source)
        # ``inventory_sha256`` is a supplied evidence binding whose original
        # serialization is part of the artifact record.  The local archive
        # is independently re-indexed here using CORA's documented canonical
        # member format; the two values are retained separately rather than
        # pretending that an unknown historical serialization was reproduced.
        # Target verification must use the same declared inventory contract
        # before it can report a materialized model as verified.
        if metadata.get("file_count") and len(entries) != int(metadata["file_count"]):
            raise PrivateArtifactStagingError("MODEL_INVENTORY_FILE_COUNT_MISMATCH")
        if metadata.get("total_file_bytes") and total != int(metadata["total_file_bytes"]):
            raise PrivateArtifactStagingError("MODEL_INVENTORY_TOTAL_BYTES_MISMATCH")
        return str(source), expected, inventory_hash, entries
    return str(source), expected, None, None


def create_private_artifact_staging_request(
    context: PrivateArtifactStagingContext,
    *,
    request_id: str,
    approved_target_root: str,
    destination_path: str,
    materialization_directory: str | None,
    ssh_host: str,
    ssh_user: str,
    transfer_host: str,
    transfer_user: str,
    created_by: str,
    created_at: datetime,
) -> PrivateArtifactStagingRequest:
    source, source_sha, inventory_hash, entries = _verify_source(context)
    target_platform, target_identity = _target_values(context)
    if ssh_host != context.target.provider_metadata.get("live_target_identity") or ssh_user != context.target.provider_metadata.get("live_authenticated_user"):
        raise PrivateArtifactStagingError("target control identity does not match target passport")
    expected_target = context.artifact.metadata.get("verified_target_reference")
    if context.artifact.artifact_type == "dataset_input" and expected_target and destination_path != expected_target:
        raise PrivateArtifactStagingError("dataset destination does not match artifact evidence")
    if context.artifact.artifact_type == "model" and expected_target and materialization_directory != expected_target:
        raise PrivateArtifactStagingError("model materialization directory does not match artifact evidence")
    request = PrivateArtifactStagingRequest(
        request_id=request_id,
        run_id=context.run_path.name,
        candidate_id=context.blueprint.selected_candidate.candidate_id,
        blueprint_id=context.blueprint.blueprint_id,
        blueprint_hash=context.blueprint.canonical_hash or "0" * 64,
        artifact_manifest_id=context.manifest.manifest_id,
        artifact_resolution_plan_id=context.resolution_plan.plan_id,
        artifact_id=context.artifact.artifact_id,
        artifact_type=context.artifact.artifact_type,
        logical_name=context.artifact.logical_name,
        staging_kind=(PrivateArtifactKind.MODEL_ARCHIVE if context.artifact.artifact_type == "model" else PrivateArtifactKind.DATASET_FILE),
        source_path=source,
        source_sha256=source_sha or "0" * 64,
        source_digest_kind=context.artifact.metadata.get("verified_digest_kind", "sha256"),
        approved_target_root=approved_target_root,
        destination_path=destination_path,
        materialization_directory=materialization_directory,
        target_platform=target_platform,
        target_identity=target_identity,
        ssh_host=ssh_host,
        ssh_user=ssh_user,
        transfer_host=transfer_host,
        transfer_user=transfer_user,
        expected_inventory_sha256=(context.artifact.metadata.get("inventory_sha256") if entries else None),
        expected_file_count=(len(entries) if entries else None),
        expected_total_bytes=(sum(int(item["size"]) for item in entries) if entries else None),
        expected_member_sha256=({item["name"]: item["sha256"] for item in entries} if entries else {}),
        model_revision=context.artifact.metadata.get("model_revision") if entries else None,
        created_at=created_at,
        created_by=created_by,
    )
    return request.model_copy(update={"canonical_hash": private_staging_request_hash(request)})


def validate_private_artifact_staging_request(
    context: PrivateArtifactStagingContext, request: PrivateArtifactStagingRequest
) -> None:
    assert_private_staging_request_hash(request)
    target_platform, target_identity = _target_values(context)
    checks = {
        "REQUEST_RUN_MISMATCH": request.run_id == context.run_path.name,
        "REQUEST_CANDIDATE_MISMATCH": request.candidate_id == context.blueprint.selected_candidate.candidate_id,
        "REQUEST_BLUEPRINT_MISMATCH": request.blueprint_id == context.blueprint.blueprint_id,
        "REQUEST_BLUEPRINT_HASH_MISMATCH": request.blueprint_hash == context.blueprint.canonical_hash,
        "REQUEST_MANIFEST_MISMATCH": request.artifact_manifest_id == context.manifest.manifest_id,
        "REQUEST_PLAN_MISMATCH": request.artifact_resolution_plan_id == context.resolution_plan.plan_id,
        "REQUEST_ARTIFACT_MISMATCH": request.artifact_id == context.artifact.artifact_id,
        "REQUEST_TARGET_PLATFORM_MISMATCH": request.target_platform == target_platform,
        "REQUEST_TARGET_IDENTITY_MISMATCH": request.target_identity == target_identity,
        "REQUEST_ACTION_SCOPE_MISMATCH": request.action_scope == (ArtifactAction.STAGE_PRIVATE,),
        "REQUEST_DESTINATION_OUTSIDE_ROOT": _under_root(request.destination_path, request.approved_target_root),
    }
    if request.materialization_directory:
        checks["REQUEST_MATERIALIZATION_OUTSIDE_ROOT"] = _under_root(request.materialization_directory, request.approved_target_root)
    failures = tuple(sorted(key for key, passed in checks.items() if not passed))
    if failures:
        raise PrivateArtifactStagingError(",".join(failures))
    _verify_source(context)


def create_private_artifact_staging_authorization(
    request: PrivateArtifactStagingRequest,
    *,
    decision: ApprovalDecision,
    authorized_by: str,
    authorized_at: datetime,
    reason: str,
) -> PrivateArtifactStagingAuthorization:
    assert_private_staging_request_hash(request)
    return PrivateArtifactStagingAuthorization(
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        artifact_id=request.artifact_id,
        source_path=request.source_path,
        source_sha256=request.source_sha256,
        destination_path=request.destination_path,
        decision=decision,
        authorized_by=authorized_by,
        authorized_at=authorized_at,
        reason=reason,
    )


def authorize_private_artifact_staging(
    context: PrivateArtifactStagingContext,
    request: PrivateArtifactStagingRequest,
    authorization: PrivateArtifactStagingAuthorization | None,
) -> PrivateArtifactAuthorizationResult:
    try:
        validate_private_artifact_staging_request(context, request)
    except Exception as exc:
        return PrivateArtifactAuthorizationResult(
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=PrivateStagingAuthorizationStatus.BLOCKED,
            reasons=(str(exc),),
        )
    if authorization is None:
        return PrivateArtifactAuthorizationResult(
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=PrivateStagingAuthorizationStatus.BLOCKED,
            reasons=("PRIVATE_ARTIFACT_STAGING_AUTHORIZATION_REQUIRED",),
        )
    checks = {
        "AUTHORIZATION_TYPE_MISMATCH": authorization.authorization_type == "PRIVATE_ARTIFACT_STAGING",
        "AUTHORIZATION_REQUEST_MISMATCH": authorization.request_id == request.request_id,
        "AUTHORIZATION_HASH_MISMATCH": authorization.request_hash == request.canonical_hash,
        "AUTHORIZATION_RUN_MISMATCH": authorization.run_id == request.run_id,
        "AUTHORIZATION_ARTIFACT_MISMATCH": authorization.artifact_id == request.artifact_id,
        "AUTHORIZATION_SOURCE_MISMATCH": authorization.source_path == request.source_path,
        "AUTHORIZATION_SOURCE_SHA256_MISMATCH": authorization.source_sha256 == request.source_sha256,
        "AUTHORIZATION_DESTINATION_MISMATCH": authorization.destination_path == request.destination_path,
        "AUTHORIZATION_SCOPE_MISMATCH": authorization.action_scope == (ArtifactAction.STAGE_PRIVATE,),
    }
    failures = tuple(sorted(key for key, passed in checks.items() if not passed))
    if failures:
        return PrivateArtifactAuthorizationResult(
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=PrivateStagingAuthorizationStatus.BLOCKED,
            authorized_by=authorization.authorized_by,
            reasons=failures,
        )
    if authorization.decision is ApprovalDecision.REJECTED:
        return PrivateArtifactAuthorizationResult(
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=PrivateStagingAuthorizationStatus.DENIED,
            authorized_by=authorization.authorized_by,
            reasons=("PRIVATE_ARTIFACT_STAGING_REJECTED",),
        )
    return PrivateArtifactAuthorizationResult(
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        status=PrivateStagingAuthorizationStatus.AUTHORIZED,
        authorized_actions=(ArtifactAction.STAGE_PRIVATE,),
        authorized_by=authorization.authorized_by,
    )


def private_artifact_preflight(
    context: PrivateArtifactStagingContext,
    request: PrivateArtifactStagingRequest,
    *,
    authorization: PrivateArtifactStagingAuthorization | None = None,
    authorization_result: PrivateArtifactAuthorizationResult | None = None,
    target_preflight: RemoteStagingPreflight | None = None,
    generated_at: datetime | None = None,
) -> PrivateArtifactStagingPreflight:
    blockers: set[str] = set()
    try:
        validate_private_artifact_staging_request(context, request)
        source_sha = request.source_sha256
        source_path = Path(request.source_path)
        permissions = format(source_path.stat().st_mode & 0o777, "03o")
    except Exception as exc:
        source_sha = request.source_sha256
        permissions = None
        blockers.add(str(exc))
    observed = None
    try:
        observed = sha256_file(Path(request.source_path))
    except OSError:
        blockers.add("SOURCE_ARTIFACT_READ_FAILED")
    if observed != request.source_sha256:
        blockers.add("SOURCE_ARTIFACT_SHA256_MISMATCH")
    if target_preflight is None:
        blockers.add("REMOTE_PREFLIGHT_NOT_RUN")
    else:
        blockers.update(target_preflight.failures)
        if target_preflight.destination_exists:
            blockers.add("DESTINATION_ALREADY_EXISTS")
        if target_preflight.destination_is_symlink:
            blockers.add("DESTINATION_SYMLINK_REJECTED")
    authorization_status = "MISSING"
    if authorization is None:
        blockers.add("PRIVATE_ARTIFACT_STAGING_AUTHORIZATION_REQUIRED")
    elif authorization_result is None:
        blockers.add("PRIVATE_ARTIFACT_STAGING_AUTHORIZATION_RESULT_REQUIRED")
    else:
        revalidated = authorize_private_artifact_staging(context, request, authorization)
        if revalidated != authorization_result:
            blockers.add("PRIVATE_ARTIFACT_STAGING_AUTHORIZATION_RESULT_MISMATCH")
        if (
            revalidated != authorization_result
            or revalidated.status is not PrivateStagingAuthorizationStatus.AUTHORIZED
            or authorization_result.status is not PrivateStagingAuthorizationStatus.AUTHORIZED
        ):
            blockers.add("PRIVATE_ARTIFACT_STAGING_NOT_AUTHORIZED")
        else:
            authorization_status = PrivateStagingAuthorizationStatus.AUTHORIZED.value
    return PrivateArtifactStagingPreflight(
        request_id=request.request_id,
        run_id=request.run_id,
        artifact_id=request.artifact_id,
        source_path=request.source_path,
        source_sha256_recorded=source_sha,
        source_sha256_observed=observed,
        source_permissions=permissions,
        destination_path=request.destination_path,
        materialization_directory=request.materialization_directory,
        target_preflight=target_preflight,
        authorization_status=authorization_status,
        status=PrivateStagingStatus.READY if not blockers else PrivateStagingStatus.BLOCKED,
        blockers=tuple(sorted(blockers)),
        generated_at=generated_at or datetime.now(timezone.utc),
    )


def write_private_staging_request(run_path: Path, request: PrivateArtifactStagingRequest) -> Path:
    directory = run_path / "private-artifact-staging" / request.request_id
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    path = directory / "request.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(request.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def load_private_staging_request(run_path: Path, request_id: str) -> PrivateArtifactStagingRequest:
    path = run_path / "private-artifact-staging" / request_id / "request.json"
    return PrivateArtifactStagingRequest.model_validate(json.loads(path.read_text(encoding="utf-8")))


def load_private_staging_authorization(
    run_path: Path, request_id: str
) -> PrivateArtifactStagingAuthorization:
    path = run_path / "private-artifact-staging" / request_id / "authorization.json"
    return PrivateArtifactStagingAuthorization.model_validate(
        json.loads(path.read_text(encoding="utf-8"))
    )


def load_private_staging_authorization_result(
    run_path: Path, request_id: str
) -> PrivateArtifactAuthorizationResult:
    path = run_path / "private-artifact-staging" / request_id / "authorization-result.json"
    return PrivateArtifactAuthorizationResult.model_validate(
        json.loads(path.read_text(encoding="utf-8"))
    )


def write_private_staging_authorization(
    run_path: Path,
    request: PrivateArtifactStagingRequest,
    authorization: PrivateArtifactStagingAuthorization,
    result: PrivateArtifactAuthorizationResult,
) -> tuple[Path, Path]:
    directory = run_path / "private-artifact-staging" / request.request_id
    directory.mkdir(parents=True, exist_ok=True)
    directory.chmod(0o700)
    paths = (directory / "authorization.json", directory / "authorization-result.json")
    for path, value in zip(paths, (authorization, result)):
        with path.open("x", encoding="utf-8") as handle:
            json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
            handle.write("\n")
        path.chmod(0o600)
    return paths


def write_private_staging_verification(
    run_path: Path,
    request: PrivateArtifactStagingRequest,
    context: PrivateArtifactStagingContext,
    verification: TargetArtifactVerification,
    *,
    attempt_id: str,
) -> Path:
    """Persist one exclusive target verification record without overwriting."""

    assert_private_staging_request_hash(request)
    validate_private_artifact_staging_request(context, request)
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", attempt_id) is None:
        raise PrivateArtifactStagingError("unsafe private artifact staging attempt ID")
    evidence = PrivateArtifactStagingVerification(
        request_id=request.request_id,
        request_hash=request.canonical_hash or "0" * 64,
        attempt_id=attempt_id,
        run_id=request.run_id,
        blueprint_id=request.blueprint_id,
        blueprint_hash=request.blueprint_hash,
        artifact_id=request.artifact_id,
        staging_kind=request.staging_kind,
        source_sha256=request.source_sha256,
        target_path=verification.target_path,
        materialization_directory=request.materialization_directory,
        target_sha256=verification.remote_sha256,
        status=verification.status,
        failures=verification.failures,
        verified_at=verification.verified_at,
    )
    directory = run_path / "private-artifact-staging" / request.request_id / attempt_id
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    directory.chmod(0o700)
    path = directory / "verification.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(evidence.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def execute_private_artifact_staging(
    context: PrivateArtifactStagingContext,
    request: PrivateArtifactStagingRequest,
    authorization: PrivateArtifactStagingAuthorization,
    provider: MN5StagingActions,
    *,
    attempt_id: str,
) -> StagingTransferObservation:
    result = authorize_private_artifact_staging(context, request, authorization)
    if result.status is not PrivateStagingAuthorizationStatus.AUTHORIZED:
        raise PrivateArtifactStagingBlocked(";".join(result.reasons) or result.status.value)
    if (context.run_path / "private-artifact-staging" / request.request_id / attempt_id).exists():
        raise PrivateArtifactStagingError("DUPLICATE_PRIVATE_ARTIFACT_STAGING_ATTEMPT")
    source = Path(request.source_path)
    observed = sha256_file(source)
    if observed != request.source_sha256:
        raise PrivateArtifactStagingError("SOURCE_ARTIFACT_SHA256_MISMATCH_BEFORE_TRANSFER")
    # The provider's exact-file publisher is shared with SIF staging.  It
    # performs a unique temporary upload, remote hash check, private chmod,
    # exclusive same-filesystem publication, and final hash verification.
    observation = provider.transfer_file(
        local_path=source,
        destination_path=request.destination_path,
        attempt_id=attempt_id,
        expected_sha256=request.source_sha256,
        parent_root=request.approved_target_root,
    )
    materialization: Any = None
    if observation.status == "SUCCEEDED" and request.staging_kind is PrivateArtifactKind.MODEL_ARCHIVE:
        if not request.materialization_directory or not request.expected_inventory_sha256:
            raise PrivateArtifactStagingError("MODEL_MATERIALIZATION_BINDING_INCOMPLETE")
        materialization = provider.materialize_model_archive(
            archive_path=request.destination_path,
            materialization_directory=request.materialization_directory,
            attempt_id=attempt_id,
            expected_member_sha256=request.expected_member_sha256,
            expected_inventory_sha256=request.expected_inventory_sha256,
            expected_total_bytes=request.expected_total_bytes,
        )
        if materialization.status != "SUCCEEDED":
            observation = observation.model_copy(update={
                "status": "FAILED",
                "failures": tuple(sorted(set(observation.failures + materialization.failures))),
            })
    directory = context.run_path / "private-artifact-staging" / request.request_id / attempt_id
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    transfer_path = directory / "transfer.json"
    with transfer_path.open("x", encoding="utf-8") as handle:
        json.dump({
            "request_id": request.request_id,
            "attempt_id": attempt_id,
            "run_id": request.run_id,
            "artifact_id": request.artifact_id,
            "source_sha256": request.source_sha256,
            "destination_path": request.destination_path,
            "staging_kind": request.staging_kind.value,
            "transfer": observation.model_dump(mode="json"),
            "model_materialization": materialization.model_dump(mode="json") if materialization is not None else None,
        }, handle, indent=2, sort_keys=True)
        handle.write("\n")
    transfer_path.chmod(0o600)
    return observation


__all__ = [
    "PrivateArtifactKind",
    "PrivateArtifactStagingAuthorization",
    "PrivateArtifactAuthorizationResult",
    "PrivateArtifactStagingContext",
    "PrivateArtifactStagingError",
    "PrivateArtifactStagingPreflight",
    "PrivateArtifactStagingRequest",
    "PrivateArtifactStagingVerification",
    "PrivateArtifactStagingBlocked",
    "PrivateStagingAuthorizationStatus",
    "PrivateStagingStatus",
    "assert_private_staging_request_hash",
    "authorize_private_artifact_staging",
    "create_private_artifact_staging_authorization",
    "create_private_artifact_staging_request",
    "execute_private_artifact_staging",
    "load_private_artifact_staging_context",
    "load_private_staging_authorization",
    "load_private_staging_authorization_result",
    "load_private_staging_request",
    "private_artifact_preflight",
    "private_staging_request_hash",
    "validate_private_artifact_staging_request",
    "write_private_staging_authorization",
    "write_private_staging_verification",
    "write_private_staging_request",
]
