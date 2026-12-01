"""Governed adaptation of a verified model materialization to HF cache layout.

This module does not download from Hugging Face and does not alter the
already verified flat model materialization.  It creates a separate,
run-bound authorization and evidence chain for publishing hard links into a
revision-specific ``models--ORG--NAME/snapshots/REVISION`` directory.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import json
from pathlib import Path
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cora.core.canonical import sha256_digest
from cora.core.enums import ApprovalDecision, ArtifactAction
from cora.core.models import require_sha256, require_utc
from cora.providers.mn5_slurm.staging import (
    HuggingFaceCachePreflight,
    HuggingFaceCachePublicationObservation,
    HuggingFaceCacheVerificationObservation,
    MN5StagingActions,
)

from .private_staging import (
    PrivateArtifactAuthorizationResult,
    PrivateArtifactKind,
    PrivateArtifactStagingAuthorization,
    PrivateArtifactStagingContext,
    PrivateArtifactStagingRequest,
    PrivateArtifactStagingVerification,
    PrivateStagingAuthorizationStatus,
    authorize_private_artifact_staging,
    load_private_artifact_staging_context,
    load_private_staging_authorization,
    load_private_staging_authorization_result,
    load_private_staging_request,
)


class HuggingFaceCacheError(ValueError):
    """A cache adaptation request or evidence binding is invalid."""


class HuggingFaceCacheStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


class HuggingFaceCacheAuthorizationStatus(str, Enum):
    AUTHORIZED = "AUTHORIZED"
    DENIED = "DENIED"
    BLOCKED = "BLOCKED"


def _safe_path(value: str, label: str) -> str:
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


def _safe_identifier(value: str, label: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", value) is None:
        raise ValueError(f"unsafe {label}")
    return value


def _cache_directory_name(model_id: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+", model_id) is None:
        raise ValueError("model identifier is not a safe Hugging Face repository ID")
    return "models--" + model_id.replace("/", "--")


def _snapshot_path(cache_root: str, model_id: str, revision: str) -> str:
    if re.fullmatch(r"[0-9a-f]{40}", revision) is None:
        raise ValueError("model revision must be a 40-character immutable commit")
    return cache_root.rstrip("/") + "/" + _cache_directory_name(model_id) + "/snapshots/" + revision


class HuggingFaceCacheAdaptationRequest(BaseModel):
    """Exact request for one derived HF cache snapshot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.huggingface-cache-adaptation-request/v1"
    adaptation_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    blueprint_id: str = Field(min_length=1)
    blueprint_hash: str = Field(min_length=64, max_length=64)
    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    model_artifact_id: str = Field(min_length=1)
    model_staging_request_id: str = Field(min_length=1)
    model_staging_request_hash: str = Field(min_length=64, max_length=64)
    model_staging_attempt_id: str = Field(min_length=1)
    model_id: str = Field(min_length=1)
    model_revision: str = Field(min_length=40, max_length=40)
    source_materialization_directory: str = Field(min_length=1)
    approved_target_root: str = Field(min_length=1)
    cache_root: str = Field(min_length=1)
    snapshot_directory: str = Field(min_length=1)
    source_inventory_sha256: str = Field(min_length=64, max_length=64)
    expected_file_count: int = Field(ge=1)
    expected_total_bytes: int = Field(ge=1)
    expected_member_sha256: dict[str, str]
    target_platform: str = Field(min_length=1)
    target_identity: str = Field(min_length=1)
    ssh_host: str = Field(min_length=1)
    ssh_user: str = Field(min_length=1)
    transfer_host: str = Field(min_length=1)
    transfer_user: str = Field(min_length=1)
    action_scope: tuple[ArtifactAction, ...] = (ArtifactAction.ADAPT_HF_CACHE,)
    created_at: datetime
    created_by: str = Field(min_length=1)
    canonical_hash: str | None = Field(default=None, min_length=64, max_length=64)

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha256_fields = field_validator(
        "blueprint_hash", "model_staging_request_hash", "source_inventory_sha256", "canonical_hash"
    )(require_sha256)

    @field_validator(
        "source_materialization_directory", "approved_target_root", "cache_root", "snapshot_directory"
    )
    @classmethod
    def _paths(cls, value: str, info: Any) -> str:
        return _safe_path(value, info.field_name)

    @field_validator("adaptation_id", "model_staging_attempt_id")
    @classmethod
    def _ids(cls, value: str, info: Any) -> str:
        return _safe_identifier(value, info.field_name)

    @field_validator("model_id")
    @classmethod
    def _model_id(cls, value: str) -> str:
        _cache_directory_name(value)
        return value

    @field_validator("model_revision")
    @classmethod
    def _revision(cls, value: str) -> str:
        if re.fullmatch(r"[0-9a-f]{40}", value) is None:
            raise ValueError("model revision must be a 40-character immutable commit")
        return value

    @model_validator(mode="after")
    def _scope_and_bindings(self) -> "HuggingFaceCacheAdaptationRequest":
        if self.action_scope != (ArtifactAction.ADAPT_HF_CACHE,):
            raise ValueError("Hugging Face cache adaptation scope must be exactly ADAPT_HF_CACHE")
        if not _under_root(self.cache_root, self.approved_target_root):
            raise ValueError("cache root is outside approved target root")
        if not _under_root(self.snapshot_directory, self.cache_root):
            raise ValueError("snapshot directory is outside cache root")
        if not _under_root(self.source_materialization_directory, self.approved_target_root):
            raise ValueError("source materialization directory is outside approved target root")
        if len(self.expected_member_sha256) != self.expected_file_count:
            raise ValueError("model member count does not match the bound inventory")
        for name, digest in self.expected_member_sha256.items():
            if not name or "/" in name or name.startswith(".") or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                raise ValueError("model member binding is unsafe or invalid")
        return self


class HuggingFaceCacheAuthorization(BaseModel):
    """Separate human approval for cache-layout publication."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_type: str = "HUGGINGFACE_CACHE_ADAPTATION"
    adaptation_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    run_id: str = Field(min_length=1)
    model_artifact_id: str = Field(min_length=1)
    model_staging_request_id: str = Field(min_length=1)
    model_staging_request_hash: str = Field(min_length=64, max_length=64)
    model_id: str = Field(min_length=1)
    model_revision: str = Field(min_length=40, max_length=40)
    snapshot_directory: str = Field(min_length=1)
    action_scope: tuple[ArtifactAction, ...] = (ArtifactAction.ADAPT_HF_CACHE,)
    decision: ApprovalDecision
    authorized_by: str = Field(min_length=1)
    authorized_at: datetime
    reason: str = Field(min_length=1)

    _utc_authorized_at = field_validator("authorized_at")(require_utc)
    _sha256_fields = field_validator("request_hash", "model_staging_request_hash")(require_sha256)


class HuggingFaceCacheAuthorizationResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    adaptation_id: str = Field(min_length=1)
    request_hash: str = Field(min_length=64, max_length=64)
    status: HuggingFaceCacheAuthorizationStatus
    authorized_actions: tuple[ArtifactAction, ...] = ()
    authorized_by: str | None = None
    reasons: tuple[str, ...] = ()

    _sha256_request_hash = field_validator("request_hash")(require_sha256)


class HuggingFaceCachePreflightResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    adaptation_id: str
    run_id: str
    model_id: str
    model_revision: str
    snapshot_directory: str
    authorization_status: str = "MISSING"
    status: HuggingFaceCacheStatus
    provider_preflight: HuggingFaceCachePreflight | None = None
    blockers: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    generated_at: datetime

    _utc_generated_at = field_validator("generated_at")(require_utc)


class HuggingFaceCacheVerificationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.huggingface-cache-verification/v1"
    adaptation_id: str
    request_hash: str
    run_id: str
    model_artifact_id: str
    model_staging_request_id: str
    model_staging_attempt_id: str
    model_id: str
    model_revision: str
    source_inventory_sha256: str
    snapshot_directory: str
    target_inventory_sha256: str | None = None
    status: str = Field(pattern=r"^(PASS|FAIL)$")
    observed_hashes: dict[str, str] = Field(default_factory=dict)
    failures: tuple[str, ...] = ()
    verified_at: datetime

    _utc_verified_at = field_validator("verified_at")(require_utc)
    _sha256_fields = field_validator(
        "request_hash", "source_inventory_sha256", "target_inventory_sha256"
    )(require_sha256)


@dataclass(frozen=True)
class HuggingFaceCacheContext:
    run_path: Path
    model_context: PrivateArtifactStagingContext
    model_request: PrivateArtifactStagingRequest
    model_authorization: PrivateArtifactStagingAuthorization
    model_authorization_result: PrivateArtifactAuthorizationResult
    model_staging_attempt_id: str
    model_verification: PrivateArtifactStagingVerification
    materialization_inventory_sha256: str


def huggingface_cache_request_hash(request: HuggingFaceCacheAdaptationRequest) -> str:
    return sha256_digest(request.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_huggingface_cache_request_hash(request: HuggingFaceCacheAdaptationRequest) -> None:
    if request.canonical_hash != huggingface_cache_request_hash(request):
        raise HuggingFaceCacheError("Hugging Face cache request canonical hash mismatch")


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise HuggingFaceCacheError(f"invalid cache evidence: {path}") from exc


def _load_transfer(run_path: Path, request_id: str, attempt_id: str) -> dict[str, Any]:
    _safe_identifier(attempt_id, "model staging attempt ID")
    path = run_path / "private-artifact-staging" / request_id / attempt_id / "transfer.json"
    if not path.is_file():
        raise HuggingFaceCacheError("verified model transfer evidence is missing")
    value = _read_json(path)
    if not isinstance(value, dict):
        raise HuggingFaceCacheError("model transfer evidence is not an object")
    return value


def load_huggingface_cache_context(
    run_path: Path,
    *,
    model_staging_request_id: str,
    model_staging_attempt_id: str,
) -> HuggingFaceCacheContext:
    """Load and revalidate the completed model staging evidence chain."""

    model_request = load_private_staging_request(run_path, model_staging_request_id)
    if model_request.staging_kind is not PrivateArtifactKind.MODEL_ARCHIVE:
        raise HuggingFaceCacheError("cache adaptation requires a MODEL_ARCHIVE staging request")
    model_context = load_private_artifact_staging_context(run_path, model_request.artifact_id)
    model_authorization = load_private_staging_authorization(run_path, model_staging_request_id)
    model_result = load_private_staging_authorization_result(run_path, model_staging_request_id)
    expected_result = authorize_private_artifact_staging(model_context, model_request, model_authorization)
    if expected_result != model_result or model_result.status is not PrivateStagingAuthorizationStatus.AUTHORIZED:
        raise HuggingFaceCacheError("model staging authorization is not valid for cache adaptation")
    transfer = _load_transfer(run_path, model_staging_request_id, model_staging_attempt_id)
    transfer_payload = transfer.get("transfer")
    materialization = transfer.get("model_materialization")
    if not isinstance(transfer_payload, dict) or not isinstance(materialization, dict):
        raise HuggingFaceCacheError("model materialization evidence is missing")
    required_transfer = {
        "run_id": model_request.run_id,
        "artifact_id": model_request.artifact_id,
        "source_sha256": model_request.source_sha256,
        "staging_kind": PrivateArtifactKind.MODEL_ARCHIVE.value,
    }
    if any(transfer.get(key) != value for key, value in required_transfer.items()):
        raise HuggingFaceCacheError("model transfer evidence binding mismatch")
    if transfer_payload.get("status") != "SUCCEEDED" or transfer_payload.get("local_sha256") != model_request.source_sha256 or transfer_payload.get("remote_final_sha256") != model_request.source_sha256:
        raise HuggingFaceCacheError("verified model archive transfer is not complete")
    expected_names = set(model_request.expected_member_sha256)
    if materialization.get("status") != "SUCCEEDED" or set(materialization.get("files", ())) != expected_names:
        raise HuggingFaceCacheError("verified model materialization is incomplete")
    if materialization.get("expected_inventory_sha256") != model_request.expected_inventory_sha256:
        raise HuggingFaceCacheError("model source inventory binding mismatch")
    if materialization.get("materialization_directory") != model_request.materialization_directory:
        raise HuggingFaceCacheError("model materialization path binding mismatch")
    verification_path = (
        run_path / "private-artifact-staging" / model_staging_request_id
        / model_staging_attempt_id / "verification.json"
    )
    if not verification_path.is_file():
        raise HuggingFaceCacheError("independent model materialization verification is missing")
    verification = PrivateArtifactStagingVerification.model_validate(_read_json(verification_path))
    if verification.status != "PASS":
        raise HuggingFaceCacheError("independent model materialization verification failed")
    verification_checks = {
        "run": verification.run_id == model_request.run_id,
        "request": verification.request_id == model_request.request_id,
        "request_hash": verification.request_hash == model_request.canonical_hash,
        "attempt": verification.attempt_id == model_staging_attempt_id,
        "artifact": verification.artifact_id == model_request.artifact_id,
        "source": verification.source_sha256 == model_request.source_sha256,
        "materialization": verification.materialization_directory == model_request.materialization_directory,
        "target": verification.target_path == model_request.materialization_directory,
        "target_inventory": verification.target_sha256 == materialization.get("observed_inventory_sha256"),
    }
    if not all(verification_checks.values()):
        raise HuggingFaceCacheError(
            "model verification binding mismatch: "
            + ",".join(key for key, value in verification_checks.items() if not value)
        )
    if not model_request.materialization_directory or not model_request.model_revision:
        raise HuggingFaceCacheError("model materialization and revision evidence are incomplete")
    return HuggingFaceCacheContext(
        run_path=run_path,
        model_context=model_context,
        model_request=model_request,
        model_authorization=model_authorization,
        model_authorization_result=model_result,
        model_staging_attempt_id=model_staging_attempt_id,
        model_verification=verification,
        materialization_inventory_sha256=str(materialization["observed_inventory_sha256"]),
    )


def create_huggingface_cache_request(
    context: HuggingFaceCacheContext,
    *,
    adaptation_id: str,
    created_by: str,
    created_at: datetime,
    cache_root: str | None = None,
) -> HuggingFaceCacheAdaptationRequest:
    model = context.model_request
    root = cache_root or model.materialization_directory
    if root is None:
        raise HuggingFaceCacheError("model materialization directory is missing")
    snapshot = _snapshot_path(root, model.logical_name, model.model_revision or "")
    request = HuggingFaceCacheAdaptationRequest(
        adaptation_id=adaptation_id,
        run_id=model.run_id,
        candidate_id=model.candidate_id,
        blueprint_id=model.blueprint_id,
        blueprint_hash=model.blueprint_hash,
        artifact_manifest_id=model.artifact_manifest_id,
        artifact_resolution_plan_id=model.artifact_resolution_plan_id,
        model_artifact_id=model.artifact_id,
        model_staging_request_id=model.request_id,
        model_staging_request_hash=model.canonical_hash or "0" * 64,
        model_staging_attempt_id=context.model_staging_attempt_id,
        model_id=model.logical_name,
        model_revision=model.model_revision or "",
        source_materialization_directory=model.materialization_directory or "",
        approved_target_root=model.approved_target_root,
        cache_root=root,
        snapshot_directory=snapshot,
        source_inventory_sha256=model.expected_inventory_sha256 or "0" * 64,
        expected_file_count=model.expected_file_count or 0,
        expected_total_bytes=model.expected_total_bytes or 0,
        expected_member_sha256=model.expected_member_sha256,
        target_platform=model.target_platform,
        target_identity=model.target_identity,
        ssh_host=model.ssh_host,
        ssh_user=model.ssh_user,
        transfer_host=model.transfer_host,
        transfer_user=model.transfer_user,
        created_at=created_at,
        created_by=created_by,
    )
    return request.model_copy(update={"canonical_hash": huggingface_cache_request_hash(request)})


def validate_huggingface_cache_request(
    context: HuggingFaceCacheContext, request: HuggingFaceCacheAdaptationRequest
) -> None:
    assert_huggingface_cache_request_hash(request)
    model = context.model_request
    checks = {
        "HF_CACHE_RUN_MISMATCH": request.run_id == model.run_id == context.run_path.name,
        "HF_CACHE_CANDIDATE_MISMATCH": request.candidate_id == model.candidate_id,
        "HF_CACHE_BLUEPRINT_MISMATCH": request.blueprint_id == model.blueprint_id,
        "HF_CACHE_BLUEPRINT_HASH_MISMATCH": request.blueprint_hash == model.blueprint_hash,
        "HF_CACHE_MANIFEST_MISMATCH": request.artifact_manifest_id == model.artifact_manifest_id,
        "HF_CACHE_PLAN_MISMATCH": request.artifact_resolution_plan_id == model.artifact_resolution_plan_id,
        "HF_CACHE_ARTIFACT_MISMATCH": request.model_artifact_id == model.artifact_id,
        "HF_CACHE_STAGE_REQUEST_MISMATCH": request.model_staging_request_id == model.request_id,
        "HF_CACHE_STAGE_REQUEST_HASH_MISMATCH": request.model_staging_request_hash == model.canonical_hash,
        "HF_CACHE_STAGE_ATTEMPT_MISMATCH": request.model_staging_attempt_id == context.model_staging_attempt_id,
        "HF_CACHE_MODEL_ID_MISMATCH": request.model_id == model.logical_name,
        "HF_CACHE_MODEL_REVISION_MISMATCH": request.model_revision == model.model_revision,
        "HF_CACHE_SOURCE_DIRECTORY_MISMATCH": request.source_materialization_directory == model.materialization_directory,
        "HF_CACHE_SOURCE_INVENTORY_MISMATCH": request.source_inventory_sha256 == model.expected_inventory_sha256,
        "HF_CACHE_MEMBER_BINDING_MISMATCH": request.expected_member_sha256 == model.expected_member_sha256,
        "HF_CACHE_TARGET_ROOT_MISMATCH": request.approved_target_root == model.approved_target_root,
        "HF_CACHE_TARGET_IDENTITY_MISMATCH": request.target_identity == model.target_identity,
        "HF_CACHE_ACTION_SCOPE_MISMATCH": request.action_scope == (ArtifactAction.ADAPT_HF_CACHE,),
    }
    failures = tuple(sorted(name for name, passed in checks.items() if not passed))
    if failures:
        raise HuggingFaceCacheError(",".join(failures))


def create_huggingface_cache_authorization(
    request: HuggingFaceCacheAdaptationRequest,
    *,
    decision: ApprovalDecision,
    authorized_by: str,
    authorized_at: datetime,
    reason: str,
) -> HuggingFaceCacheAuthorization:
    assert_huggingface_cache_request_hash(request)
    return HuggingFaceCacheAuthorization(
        adaptation_id=request.adaptation_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        model_artifact_id=request.model_artifact_id,
        model_staging_request_id=request.model_staging_request_id,
        model_staging_request_hash=request.model_staging_request_hash,
        model_id=request.model_id,
        model_revision=request.model_revision,
        snapshot_directory=request.snapshot_directory,
        decision=decision,
        authorized_by=authorized_by,
        authorized_at=authorized_at,
        reason=reason,
    )


def authorize_huggingface_cache(
    context: HuggingFaceCacheContext,
    request: HuggingFaceCacheAdaptationRequest,
    authorization: HuggingFaceCacheAuthorization | None,
) -> HuggingFaceCacheAuthorizationResult:
    try:
        validate_huggingface_cache_request(context, request)
    except Exception as exc:
        return HuggingFaceCacheAuthorizationResult(
            adaptation_id=request.adaptation_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=HuggingFaceCacheAuthorizationStatus.BLOCKED,
            reasons=(str(exc),),
        )
    if authorization is None:
        return HuggingFaceCacheAuthorizationResult(
            adaptation_id=request.adaptation_id,
            request_hash=request.canonical_hash or "0" * 64,
            status=HuggingFaceCacheAuthorizationStatus.BLOCKED,
            reasons=("HF_CACHE_AUTHORIZATION_REQUIRED",),
        )
    checks = {
        "HF_CACHE_AUTH_TYPE_MISMATCH": authorization.authorization_type == "HUGGINGFACE_CACHE_ADAPTATION",
        "HF_CACHE_AUTH_ID_MISMATCH": authorization.adaptation_id == request.adaptation_id,
        "HF_CACHE_AUTH_HASH_MISMATCH": authorization.request_hash == request.canonical_hash,
        "HF_CACHE_AUTH_RUN_MISMATCH": authorization.run_id == request.run_id,
        "HF_CACHE_AUTH_ARTIFACT_MISMATCH": authorization.model_artifact_id == request.model_artifact_id,
        "HF_CACHE_AUTH_STAGE_REQUEST_MISMATCH": authorization.model_staging_request_id == request.model_staging_request_id,
        "HF_CACHE_AUTH_STAGE_HASH_MISMATCH": authorization.model_staging_request_hash == request.model_staging_request_hash,
        "HF_CACHE_AUTH_MODEL_MISMATCH": authorization.model_id == request.model_id,
        "HF_CACHE_AUTH_REVISION_MISMATCH": authorization.model_revision == request.model_revision,
        "HF_CACHE_AUTH_SNAPSHOT_MISMATCH": authorization.snapshot_directory == request.snapshot_directory,
        "HF_CACHE_AUTH_SCOPE_MISMATCH": authorization.action_scope == (ArtifactAction.ADAPT_HF_CACHE,),
    }
    failures = tuple(sorted(name for name, passed in checks.items() if not passed))
    if failures:
        return HuggingFaceCacheAuthorizationResult(
            adaptation_id=request.adaptation_id, request_hash=request.canonical_hash or "0" * 64,
            status=HuggingFaceCacheAuthorizationStatus.BLOCKED,
            authorized_by=authorization.authorized_by, reasons=failures,
        )
    if authorization.decision is ApprovalDecision.REJECTED:
        return HuggingFaceCacheAuthorizationResult(
            adaptation_id=request.adaptation_id, request_hash=request.canonical_hash or "0" * 64,
            status=HuggingFaceCacheAuthorizationStatus.DENIED,
            authorized_by=authorization.authorized_by, reasons=("HF_CACHE_AUTHORIZATION_REJECTED",),
        )
    return HuggingFaceCacheAuthorizationResult(
        adaptation_id=request.adaptation_id, request_hash=request.canonical_hash or "0" * 64,
        status=HuggingFaceCacheAuthorizationStatus.AUTHORIZED,
        authorized_actions=(ArtifactAction.ADAPT_HF_CACHE,), authorized_by=authorization.authorized_by,
    )


def preflight_huggingface_cache(
    context: HuggingFaceCacheContext,
    request: HuggingFaceCacheAdaptationRequest,
    *,
    authorization: HuggingFaceCacheAuthorization | None = None,
    authorization_result: HuggingFaceCacheAuthorizationResult | None = None,
    target_preflight: HuggingFaceCachePreflight | None = None,
    generated_at: datetime | None = None,
) -> HuggingFaceCachePreflightResult:
    blockers: set[str] = set()
    try:
        validate_huggingface_cache_request(context, request)
    except Exception as exc:
        blockers.add(str(exc))
    authorization_status = HuggingFaceCacheAuthorizationStatus.BLOCKED.value
    if authorization is None:
        blockers.add("HF_CACHE_AUTHORIZATION_REQUIRED")
    elif authorization_result is None:
        blockers.add("HF_CACHE_AUTHORIZATION_RESULT_REQUIRED")
    else:
        expected = authorize_huggingface_cache(context, request, authorization)
        if expected != authorization_result:
            blockers.add("HF_CACHE_AUTHORIZATION_RESULT_MISMATCH")
        if expected.status is not HuggingFaceCacheAuthorizationStatus.AUTHORIZED or expected != authorization_result:
            blockers.add("HF_CACHE_NOT_AUTHORIZED")
        else:
            authorization_status = HuggingFaceCacheAuthorizationStatus.AUTHORIZED.value
    if target_preflight is None:
        blockers.add("HF_CACHE_REMOTE_PREFLIGHT_NOT_RUN")
    else:
        blockers.update(target_preflight.failures)
    return HuggingFaceCachePreflightResult(
        adaptation_id=request.adaptation_id, run_id=request.run_id, model_id=request.model_id,
        model_revision=request.model_revision, snapshot_directory=request.snapshot_directory,
        authorization_status=authorization_status,
        status=HuggingFaceCacheStatus.READY if not blockers else HuggingFaceCacheStatus.BLOCKED,
        provider_preflight=target_preflight, blockers=tuple(sorted(blockers)),
        generated_at=generated_at or datetime.now(timezone.utc),
    )


def _adaptation_dir(run_path: Path, adaptation_id: str) -> Path:
    _safe_identifier(adaptation_id, "HF cache adaptation ID")
    return run_path / "huggingface-cache-adaptation" / adaptation_id


def write_huggingface_cache_request(run_path: Path, request: HuggingFaceCacheAdaptationRequest) -> Path:
    directory = _adaptation_dir(run_path, request.adaptation_id)
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    path = directory / "request.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(request.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


def load_huggingface_cache_request(run_path: Path, adaptation_id: str) -> HuggingFaceCacheAdaptationRequest:
    path = _adaptation_dir(run_path, adaptation_id) / "request.json"
    return HuggingFaceCacheAdaptationRequest.model_validate(_read_json(path))


def load_huggingface_cache_authorization(run_path: Path, adaptation_id: str) -> HuggingFaceCacheAuthorization:
    return HuggingFaceCacheAuthorization.model_validate(_read_json(_adaptation_dir(run_path, adaptation_id) / "authorization.json"))


def load_huggingface_cache_authorization_result(run_path: Path, adaptation_id: str) -> HuggingFaceCacheAuthorizationResult:
    return HuggingFaceCacheAuthorizationResult.model_validate(_read_json(_adaptation_dir(run_path, adaptation_id) / "authorization-result.json"))


def write_huggingface_cache_authorization(
    run_path: Path,
    request: HuggingFaceCacheAdaptationRequest,
    authorization: HuggingFaceCacheAuthorization,
    result: HuggingFaceCacheAuthorizationResult,
) -> tuple[Path, Path]:
    directory = _adaptation_dir(run_path, request.adaptation_id)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    directory.chmod(0o700)
    paths = (directory / "authorization.json", directory / "authorization-result.json")
    for path, value in zip(paths, (authorization, result)):
        with path.open("x", encoding="utf-8") as handle:
            json.dump(value.model_dump(mode="json"), handle, indent=2, sort_keys=True)
            handle.write("\n")
        path.chmod(0o600)
    return paths


def publish_huggingface_cache(
    context: HuggingFaceCacheContext,
    request: HuggingFaceCacheAdaptationRequest,
    authorization: HuggingFaceCacheAuthorization,
    authorization_result: HuggingFaceCacheAuthorizationResult,
    provider: MN5StagingActions,
    *,
    attempt_id: str,
) -> HuggingFaceCachePublicationObservation:
    result = authorize_huggingface_cache(context, request, authorization)
    if result != authorization_result or result.status is not HuggingFaceCacheAuthorizationStatus.AUTHORIZED:
        raise HuggingFaceCacheError(";".join(result.reasons) or "HF_CACHE_NOT_AUTHORIZED")
    if (_adaptation_dir(context.run_path, request.adaptation_id) / attempt_id).exists():
        raise HuggingFaceCacheError("DUPLICATE_HF_CACHE_PUBLICATION_ATTEMPT")
    observation = provider.publish_huggingface_cache(
        source_directory=request.source_materialization_directory,
        cache_root=request.cache_root,
        snapshot_directory=request.snapshot_directory,
        approved_target_root=request.approved_target_root,
        attempt_id=attempt_id,
        expected_member_sha256=request.expected_member_sha256,
        expected_inventory_sha256=request.source_inventory_sha256,
    )
    directory = _adaptation_dir(context.run_path, request.adaptation_id) / attempt_id
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    path = directory / "publication.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump({
            "adaptation_id": request.adaptation_id,
            "attempt_id": attempt_id,
            "request_hash": request.canonical_hash,
            "run_id": request.run_id,
            "model_id": request.model_id,
            "model_revision": request.model_revision,
            "snapshot_directory": request.snapshot_directory,
            "observation": observation.model_dump(mode="json"),
        }, handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return observation


def load_huggingface_cache_publication(
    run_path: Path, adaptation_id: str, attempt_id: str
) -> HuggingFaceCachePublicationObservation:
    _safe_identifier(attempt_id, "HF cache publication attempt ID")
    path = _adaptation_dir(run_path, adaptation_id) / attempt_id / "publication.json"
    payload = _read_json(path)
    if not isinstance(payload, dict):
        raise HuggingFaceCacheError("invalid Hugging Face cache publication evidence")
    try:
        return HuggingFaceCachePublicationObservation.model_validate(payload["observation"])
    except Exception as exc:
        raise HuggingFaceCacheError("invalid Hugging Face cache publication observation") from exc


def validate_huggingface_cache_publication(
    run_path: Path,
    request: HuggingFaceCacheAdaptationRequest,
    attempt_id: str,
) -> HuggingFaceCachePublicationObservation:
    """Validate the publication envelope before independent verification."""

    _safe_identifier(attempt_id, "HF cache publication attempt ID")
    payload = _read_json(_adaptation_dir(run_path, request.adaptation_id) / attempt_id / "publication.json")
    if not isinstance(payload, dict):
        raise HuggingFaceCacheError("invalid Hugging Face cache publication evidence")
    bindings = {
        "adaptation": payload.get("adaptation_id") == request.adaptation_id,
        "request_hash": payload.get("request_hash") == request.canonical_hash,
        "run": payload.get("run_id") == request.run_id,
        "model_id": payload.get("model_id") == request.model_id,
        "revision": payload.get("model_revision") == request.model_revision,
        "snapshot": payload.get("snapshot_directory") == request.snapshot_directory,
    }
    if not all(bindings.values()):
        raise HuggingFaceCacheError(
            "HF cache publication binding mismatch: "
            + ",".join(name for name, passed in bindings.items() if not passed)
        )
    try:
        observation = HuggingFaceCachePublicationObservation.model_validate(payload["observation"])
    except Exception as exc:
        raise HuggingFaceCacheError("invalid Hugging Face cache publication observation") from exc
    if observation.snapshot_directory != request.snapshot_directory:
        raise HuggingFaceCacheError("HF cache publication snapshot mismatch")
    return observation


def write_huggingface_cache_verification(
    run_path: Path,
    request: HuggingFaceCacheAdaptationRequest,
    observation: HuggingFaceCacheVerificationObservation,
    *,
    attempt_id: str,
) -> Path:
    directory = _adaptation_dir(run_path, request.adaptation_id) / attempt_id
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    evidence = HuggingFaceCacheVerificationEvidence(
        adaptation_id=request.adaptation_id,
        request_hash=request.canonical_hash or "0" * 64,
        run_id=request.run_id,
        model_artifact_id=request.model_artifact_id,
        model_staging_request_id=request.model_staging_request_id,
        model_staging_attempt_id=request.model_staging_attempt_id,
        model_id=request.model_id,
        model_revision=request.model_revision,
        source_inventory_sha256=request.source_inventory_sha256,
        snapshot_directory=request.snapshot_directory,
        target_inventory_sha256=observation.observed_inventory_sha256,
        status=observation.status,
        observed_hashes=observation.observed_hashes,
        failures=observation.failures,
        verified_at=observation.verified_at,
    )
    path = directory / "verification.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump(evidence.model_dump(mode="json"), handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)
    return path


__all__ = [
    "HuggingFaceCacheAdaptationRequest",
    "HuggingFaceCacheAuthorization",
    "HuggingFaceCacheAuthorizationResult",
    "HuggingFaceCacheAuthorizationStatus",
    "HuggingFaceCacheContext",
    "HuggingFaceCacheError",
    "HuggingFaceCachePreflightResult",
    "HuggingFaceCacheStatus",
    "HuggingFaceCacheVerificationEvidence",
    "assert_huggingface_cache_request_hash",
    "authorize_huggingface_cache",
    "create_huggingface_cache_authorization",
    "create_huggingface_cache_request",
    "huggingface_cache_request_hash",
    "load_huggingface_cache_authorization",
    "load_huggingface_cache_authorization_result",
    "load_huggingface_cache_context",
    "load_huggingface_cache_publication",
    "load_huggingface_cache_request",
    "preflight_huggingface_cache",
    "publish_huggingface_cache",
    "validate_huggingface_cache_request",
    "validate_huggingface_cache_publication",
    "write_huggingface_cache_authorization",
    "write_huggingface_cache_request",
    "write_huggingface_cache_verification",
]
