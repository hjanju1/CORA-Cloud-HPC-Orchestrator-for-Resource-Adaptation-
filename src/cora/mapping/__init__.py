"""Provider-neutral HPC architecture synthesis contracts."""

from .generator import generate_candidates
from .models import (
    ArchitectureSynthesisResult,
    MappingPolicy,
    SynthesisStatus,
    deterministic_candidate_id,
)
from .validation import validate_candidate

__all__ = [
    "ArchitectureSynthesisResult",
    "MappingPolicy",
    "SynthesisStatus",
    "deterministic_candidate_id",
    "generate_candidates",
    "validate_candidate",
]
