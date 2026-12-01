"""Fail-closed validation for semantic partition plans."""

from cora.core.errors import CORAValidationError

from .partition import PartitionPlanMode, WorkPartitionPlan


def validate_work_partition_plan(plan: WorkPartitionPlan) -> None:
    if plan.mode is PartitionPlanMode.INDEPENDENT_UNITS:
        if plan.dependency is not None and plan.dependency.value != "INDEPENDENT":
            raise CORAValidationError("independent work plan has dependent semantics")
        if plan.independent_partitionability is not True and not any(
            item.value.lower() == "true"
            for item in plan.source_semantic_evidence
            if item.dimension == "requirements.independent_partitionability"
        ):
            raise CORAValidationError("independent work plan lacks resolved independence evidence")
        if plan.coordinated_groups:
            raise CORAValidationError("independent work plan cannot contain coordinated groups")
    elif plan.mode is PartitionPlanMode.COORDINATED_GROUP:
        if not plan.coordinated_groups:
            raise CORAValidationError("coordinated group plan must contain a group")
        if plan.logical_units:
            raise CORAValidationError("coordinated group plan cannot contain independent units")
        if plan.independent_partitionability is True:
            raise CORAValidationError("coordinated group cannot be marked independently partitionable")
    elif plan.mode is PartitionPlanMode.DYNAMIC_UNRESOLVED:
        if not plan.blocking_reasons:
            raise CORAValidationError("dynamic unresolved plan must explain its blockers")
    elif plan.mode is PartitionPlanMode.UNRESOLVED and not plan.blocking_reasons:
        raise CORAValidationError("unresolved plan must explain its blockers")
