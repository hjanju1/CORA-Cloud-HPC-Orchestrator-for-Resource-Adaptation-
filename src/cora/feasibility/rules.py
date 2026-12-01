"""Stable machine-readable feasibility issue codes and constructors."""

from __future__ import annotations

from cora.core.enums import FeasibilityIssueKind, IssueSeverity
from cora.core.models import FeasibilityIssue


def hard_issue(code: str, message: str, dimension: str) -> FeasibilityIssue:
    return FeasibilityIssue(
        code=code,
        severity=IssueSeverity.ERROR,
        kind=FeasibilityIssueKind.HARD_SEMANTIC_VIOLATION,
        message=message,
        semantic_dimension=dimension,
    )


def capability_issue(code: str, message: str, dimension: str) -> FeasibilityIssue:
    return FeasibilityIssue(
        code=code,
        severity=IssueSeverity.ERROR,
        kind=FeasibilityIssueKind.CAPABILITY_CONFLICT,
        message=message,
        semantic_dimension=dimension,
    )


def unresolved_issue(code: str, message: str, dimension: str) -> FeasibilityIssue:
    return FeasibilityIssue(
        code=code,
        severity=IssueSeverity.WARNING,
        kind=FeasibilityIssueKind.UNRESOLVED_PREREQUISITE,
        message=message,
        semantic_dimension=dimension,
    )
