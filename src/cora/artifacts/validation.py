"""Fail-closed checks for artifact planning outputs."""

from cora.core.errors import CORAValidationError

from .resolution import ArtifactResolutionPlan, ArtifactResolutionStatus


def validate_artifact_resolution_plan(plan: ArtifactResolutionPlan) -> None:
    ids = [item.artifact.artifact_id for item in plan.items]
    if len(ids) != len(set(ids)):
        raise CORAValidationError("artifact resolution plan contains duplicate artifact IDs")
    if plan.status is ArtifactResolutionStatus.RESOLVED and plan.blocking_reasons:
        raise CORAValidationError("resolved artifact plan cannot contain blocking reasons")
    for item in plan.items:
        if item.status is ArtifactResolutionStatus.RESOLVED and item.planned_action is None:
            raise CORAValidationError("resolved artifact item must have a planned action")
