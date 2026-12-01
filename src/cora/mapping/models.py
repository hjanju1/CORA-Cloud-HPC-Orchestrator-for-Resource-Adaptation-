"""Typed synthesis results and deterministic mapping policy."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.core.canonical import sha256_digest
from cora.core.models import HPCArchitectureCandidate, require_utc


class SynthesisStatus(str, Enum):
    GENERATED = "GENERATED"
    BLOCKED = "BLOCKED"


class MappingPolicy(BaseModel):
    """Explicit, target-neutral bounds for optional logical grouping."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_logical_units_per_scheduler_unit: int = Field(default=4, ge=1)
    generate_independent_scheduler_units: bool = True
    generate_grouped_independent_units: bool = True
    generate_single_allocation_internal_workers: bool = True


class ArchitectureSynthesisResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    workload_id: str = Field(min_length=1)
    status: SynthesisStatus
    candidates: tuple[HPCArchitectureCandidate, ...] = ()
    blocking_reasons: tuple[str, ...] = ()
    unresolved_inputs: tuple[str, ...] = ()
    generator_version: str = "cora.hpc-mapping/v1"
    created_at: datetime

    _utc_created_at = field_validator("created_at")(require_utc)


def deterministic_candidate_id(candidate: HPCArchitectureCandidate) -> str:
    """Derive identity from the candidate payload, excluding its own identity."""

    payload = candidate.model_dump(mode="python", exclude={"candidate_id"})
    return "candidate-" + sha256_digest(payload)[:24]


def assign_deterministic_candidate_id(candidate: HPCArchitectureCandidate) -> HPCArchitectureCandidate:
    return candidate.model_copy(update={"candidate_id": deterministic_candidate_id(candidate)})


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
