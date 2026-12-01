"""Explicit human candidate selection; never defaults to the first option."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime

from cora.core.errors import CORAValidationError
from cora.core.models import CandidateSelection, HPCArchitectureCandidate

from .models import CandidateReviewPacket


def validate_selection(
    selected_candidate_id: str,
    candidates: Iterable[HPCArchitectureCandidate],
) -> HPCArchitectureCandidate:
    options = {candidate.candidate_id: candidate for candidate in candidates}
    if selected_candidate_id not in options:
        raise CORAValidationError(
            f"selected candidate {selected_candidate_id!r} is not in the offered candidate set"
        )
    return options[selected_candidate_id]


def create_candidate_selection(
    packet: CandidateReviewPacket,
    *,
    selected_candidate_id: str,
    selected_by: str,
    selected_at: datetime,
    reason: str,
) -> CandidateSelection:
    if not packet.selection_available:
        raise CORAValidationError("candidate selection is unavailable for this review packet")
    validate_selection(
        selected_candidate_id,
        (evaluation.candidate for evaluation in packet.candidate_options),
    )
    return CandidateSelection(
        selected_candidate_id=selected_candidate_id,
        selected_by=selected_by,
        selected_at=selected_at,
        reason=reason,
    )
