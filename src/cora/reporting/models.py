"""Canonical models for CORA technical reports and certification manifests."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Literal

from pydantic import Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.models import FrozenModel, require_sha256, require_utc


class ReportVisibility(str, Enum):
    PRIVATE_INTERNAL = "PRIVATE_INTERNAL"
    PUBLIC_REDACTED = "PUBLIC_REDACTED"


class CertificationStatus(str, Enum):
    CERTIFIED = "CERTIFIED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"
    UNVERIFIED = "UNVERIFIED"


class EvidenceRecord(FrozenModel):
    source_path: str = Field(min_length=1)
    source_sha256: str | None = None
    evidence_role: str = Field(min_length=1)
    exists: bool
    canonical_hash: str | None = None
    canonical_hash_status: Literal["VALID", "INVALID", "NOT_APPLICABLE", "UNAVAILABLE"] = "NOT_APPLICABLE"
    validation_findings: tuple[str, ...] = ()
    classification: Literal["PUBLIC", "PRIVATE", "INTERNAL", "SENSITIVE_REDACTED"] = "INTERNAL"

    _source_sha = field_validator("source_sha256")(require_sha256)
    _canonical_sha = field_validator("canonical_hash")(require_sha256)


class EvidenceIndex(FrozenModel):
    schema_version: str = "cora.reporting-evidence-index/v1"
    run_id: str = Field(min_length=1)
    generated_at: datetime
    records: tuple[EvidenceRecord, ...] = ()
    canonical_hash: str | None = None

    _utc_generated = field_validator("generated_at")(require_utc)
    _canonical_sha = field_validator("canonical_hash")(require_sha256)


class CertificationCriterion(FrozenModel):
    name: str = Field(min_length=1)
    status: Literal["PASS", "FAIL", "UNVERIFIED", "NOT_APPLICABLE"]
    evidence: tuple[str, ...] = ()
    message: str = Field(min_length=1)


class CertificationManifest(FrozenModel):
    schema_version: str = "cora.certification-manifest/v1"
    certification_id: str = Field(min_length=1)
    report_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    status: CertificationStatus
    criteria: tuple[CertificationCriterion, ...] = ()
    unresolved_findings: tuple[str, ...] = ()
    report_hash: str = Field(min_length=64, max_length=64)
    evidence_index_hash: str = Field(min_length=64, max_length=64)
    certified_at: datetime
    canonical_hash: str | None = None

    _report_sha = field_validator("report_hash")(require_sha256)
    _evidence_sha = field_validator("evidence_index_hash")(require_sha256)
    _canonical_sha = field_validator("canonical_hash")(require_sha256)
    _utc_certified = field_validator("certified_at")(require_utc)


class CORAReport(FrozenModel):
    """Authoritative report data model; all renderers derive from this model."""

    schema_version: str = "cora.technical-report/v1"
    report_id: str = Field(min_length=1)
    report_revision: int = Field(ge=1)
    run_id: str = Field(min_length=1)
    generated_at: datetime
    visibility: ReportVisibility
    certification_status: CertificationStatus
    executive_summary: dict[str, Any]
    workload_specification: dict[str, Any]
    kubernetes_source: dict[str, Any]
    semantic_analysis: dict[str, Any]
    orchestration_mapping: dict[str, Any]
    mn5_execution: dict[str, Any]
    governance_and_provenance: dict[str, Any]
    execution_evidence: dict[str, Any]
    scientific_verification: dict[str, Any]
    limitations: tuple[str, ...] = ()
    reproducibility: tuple[str, ...] = ()
    evidence_index_hash: str = Field(min_length=64, max_length=64)
    canonical_hash: str | None = None

    _utc_generated = field_validator("generated_at")(require_utc)
    _evidence_sha = field_validator("evidence_index_hash")(require_sha256)
    _canonical_sha = field_validator("canonical_hash")(require_sha256)


def report_hash(value: CORAReport) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def evidence_index_hash(value: EvidenceIndex) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def certification_hash(value: CertificationManifest) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_report_hash(value: CORAReport) -> None:
    expected = report_hash(value)
    if value.canonical_hash != expected:
        raise ValueError(f"report canonical hash mismatch: expected {expected}, got {value.canonical_hash}")


def assert_evidence_index_hash(value: EvidenceIndex) -> None:
    expected = evidence_index_hash(value)
    if value.canonical_hash != expected:
        raise ValueError(f"evidence-index canonical hash mismatch: expected {expected}, got {value.canonical_hash}")


def assert_certification_hash(value: CertificationManifest) -> None:
    expected = certification_hash(value)
    if value.canonical_hash != expected:
        raise ValueError(f"certification canonical hash mismatch: expected {expected}, got {value.canonical_hash}")
