"""Fail-closed validation of synthesized candidate structure."""

from cora.core.enums import CandidateFamily, SchedulerParallelismKind
from cora.core.errors import CORAValidationError
from cora.core.models import HPCArchitectureCandidate


def validate_candidate(candidate: HPCArchitectureCandidate) -> None:
    family = candidate.candidate_family
    if family is None:
        raise CORAValidationError("candidate family is required for CORA-03 candidates")
    if family is CandidateFamily.COORDINATED_MULTI_RANK:
        if candidate.scheduler_parallelism is not SchedulerParallelismKind.COORDINATED_ALLOCATION:
            raise CORAValidationError("coordinated candidate requires coordinated scheduler allocation")
        if candidate.rank_count is None:
            raise CORAValidationError("coordinated candidate requires rank_count")
        if candidate.application_parallelism_kind is None:
            raise CORAValidationError("coordinated candidate requires application parallelism")
    if family in {
        CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
        CandidateFamily.GROUPED_INDEPENDENT_UNITS,
    } and candidate.rank_count is not None:
        raise CORAValidationError("independent candidate cannot declare coordinated rank_count")
