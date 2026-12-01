"""Discrete evidence strength and status for semantic conclusions."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class EvidenceStrength(str, Enum):
    DIRECT = "DIRECT"
    STRONG = "STRONG"
    SUPPORTING = "SUPPORTING"
    WEAK = "WEAK"


class EvidenceStatus(str, Enum):
    OBSERVED = "OBSERVED"
    INFERRED = "INFERRED"
    UNRESOLVED = "UNRESOLVED"
    CONFLICTING = "CONFLICTING"


class EvidenceSource(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_type: str = Field(min_length=1)
    path: str = Field(min_length=1)
    detail: str = Field(min_length=1)
    object_digest: str | None = None


class SemanticEvidenceRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    property: str = Field(min_length=1)
    inferred_value: Any = None
    evidence_sources: tuple[EvidenceSource, ...] = ()
    reason: str = Field(min_length=1)
    strength: EvidenceStrength
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    status: EvidenceStatus


RESOLVABLE_STRENGTHS = frozenset({EvidenceStrength.DIRECT, EvidenceStrength.STRONG})


def is_resolvable(record: SemanticEvidenceRecord) -> bool:
    return (
        record.status in {EvidenceStatus.OBSERVED, EvidenceStatus.INFERRED}
        and record.strength in RESOLVABLE_STRENGTHS
    )
