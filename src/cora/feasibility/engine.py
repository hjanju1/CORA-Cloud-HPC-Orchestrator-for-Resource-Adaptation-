"""Deterministic candidate semantic/capability assessment."""

from __future__ import annotations

from datetime import datetime, timezone

from cora.artifacts.resolution import ArtifactResolutionPlan, ArtifactResolutionStatus
from cora.capabilities.models import CapabilityRequirementSet
from cora.core.enums import (
    CandidateFamily,
    FeasibilityStatus,
    FeasibilityIssueKind,
)
from cora.core.models import FeasibilityIssue, FeasibilityResult, HPCArchitectureCandidate, TargetCapabilityPassport
from cora.planning.partition import PartitionPlanMode, WorkPartitionPlan

from .models import CandidateEvaluation, EvaluationStatus, ExecutionReadinessStatus
from .rules import capability_issue, hard_issue, unresolved_issue


def evaluate_candidate(
    candidate: HPCArchitectureCandidate,
    work_plan: WorkPartitionPlan,
    target: TargetCapabilityPassport,
    requirements: CapabilityRequirementSet | None = None,
    artifact_plan: ArtifactResolutionPlan | None = None,
    *,
    validated_at: datetime | None = None,
) -> CandidateEvaluation:
    issues: list[FeasibilityIssue] = []
    issues.extend(_semantic_issues(candidate, work_plan))
    issues.extend(_capability_issues(candidate, target))
    if requirements is not None:
        for requirement in requirements.requirements:
            if requirement.status.value == "UNRESOLVED" and requirement.name not in {"artifact_resolution"}:
                issues.append(
                    unresolved_issue(
                        "CAPABILITY_REQUIREMENT_UNRESOLVED",
                        f"capability requirement {requirement.name} is unresolved",
                        requirement.name,
                    )
                )

    semantic_result = FeasibilityResult(
        status=(
            FeasibilityStatus.INFEASIBLE
            if any(issue.kind in {FeasibilityIssueKind.HARD_SEMANTIC_VIOLATION, FeasibilityIssueKind.CAPABILITY_CONFLICT} for issue in issues)
            else FeasibilityStatus.FEASIBLE
        ),
        candidate_id=candidate.candidate_id,
        issues=tuple(sorted(issues, key=lambda issue: issue.code)),
        validated_at=validated_at or datetime.now(timezone.utc),
        validator_version="cora.feasibility/v1",
    )

    unresolved_capabilities = tuple(sorted({
        issue.code for issue in issues if issue.kind is FeasibilityIssueKind.UNRESOLVED_PREREQUISITE
    }))
    artifact_blockers = _artifact_blockers(artifact_plan)
    readiness_blockers = set(artifact_blockers)
    readiness_blockers.update(unresolved_capabilities)
    if artifact_plan is None:
        readiness_blockers.add("ARTIFACT_RESOLUTION_PLAN_MISSING")
    if target.verification_status not in {
        "VERIFIED",
        "LIVE_READ_ONLY_VERIFIED",
    }:
        readiness_blockers.add("TARGET_CAPABILITIES_NOT_LIVE_VERIFIED")
    if semantic_result.status is FeasibilityStatus.INFEASIBLE:
        readiness_blockers.add("SEMANTIC_OR_CAPABILITY_INFEASIBILITY")

    evaluation_status = (
        EvaluationStatus.BLOCKED
        if unresolved_capabilities
        else EvaluationStatus.RESOLVED
    )
    execution_readiness = (
        ExecutionReadinessStatus.READY
        if semantic_result.status is FeasibilityStatus.FEASIBLE and not readiness_blockers
        else ExecutionReadinessStatus.BLOCKED
    )
    return CandidateEvaluation(
        candidate=candidate,
        semantic_feasibility=semantic_result,
        evaluation_status=evaluation_status,
        execution_readiness=execution_readiness,
        readiness_blockers=tuple(sorted(readiness_blockers)),
        unresolved_capabilities=unresolved_capabilities,
        artifact_blockers=artifact_blockers,
    )


def _semantic_issues(
    candidate: HPCArchitectureCandidate,
    work_plan: WorkPartitionPlan,
) -> list[FeasibilityIssue]:
    if work_plan.mode in {PartitionPlanMode.DYNAMIC_UNRESOLVED, PartitionPlanMode.UNRESOLVED}:
        return [
            unresolved_issue(
                "WORK_PARTITION_PLAN_UNRESOLVED",
                "candidate feasibility cannot proceed from an unresolved work partition plan",
                "work_partition_plan",
            )
        ]
    issues: list[FeasibilityIssue] = []
    if work_plan.mode is PartitionPlanMode.COORDINATED_GROUP:
        if candidate.candidate_family is not CandidateFamily.COORDINATED_MULTI_RANK:
            issues.append(
                hard_issue(
                    "COLLECTIVE_WORKLOAD_CANNOT_USE_INDEPENDENT_UNITS",
                    "a coordinated dependent group cannot be represented as independent scheduler units",
                    "dependency/coordination",
                )
            )
            return issues
        group = work_plan.coordinated_groups[0]
        if candidate.rank_topology_required is not True:
            issues.append(hard_issue("RANK_TOPOLOGY_REQUIRED", "rank topology is required", "rank_topology"))
        if candidate.coordinated_startup_required is not True:
            issues.append(hard_issue("COORDINATED_STARTUP_MISSING", "coordinated startup is required", "coordinated_startup"))
        if candidate.collective_communication_required is not True:
            issues.append(hard_issue("COLLECTIVE_COMMUNICATION_REQUIRED", "collective communication is required", "collective_communication"))
        if candidate.rank_count != group.member_count:
            issues.append(hard_issue("RANK_COUNT_MISMATCH", "candidate rank count does not match the semantic group", "rank_topology"))
    return issues


def _capability_issues(
    candidate: HPCArchitectureCandidate,
    target: TargetCapabilityPassport,
) -> list[FeasibilityIssue]:
    if candidate.candidate_family is CandidateFamily.COORDINATED_MULTI_RANK:
        checks = (
            ("coordinated_multi_rank", _capability_value(target, "coordinated_multi_rank"), "coordinated_multi_rank"),
            ("inter_task_networking", _capability_value(target, "inter_task_networking"), "inter_task_networking"),
            ("collective_communication", _capability_value(target, "collective_communication"), "collective_communication"),
        )
    elif candidate.candidate_family in {
        CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
        CandidateFamily.GROUPED_INDEPENDENT_UNITS,
    }:
        checks = (("independent_units", _capability_value(target, "independent_units"), "independent_units"),)
    else:
        checks = (("single_allocation_internal_workers", _capability_value(target, "single_allocation_internal_workers"), "application_parallelism"),)
    issues: list[FeasibilityIssue] = []
    for name, value, dimension in checks:
        if value is False:
            issues.append(capability_issue(
                _unsupported_code(name),
                f"target does not support required capability: {name}",
                dimension,
            ))
        elif value is None:
            issues.append(unresolved_issue(
                "TARGET_CAPABILITY_UNKNOWN",
                f"target capability is unknown: {name}",
                dimension,
            ))
    return issues


def _capability_value(target: TargetCapabilityPassport, name: str) -> bool | None:
    metadata_keys = {
        "coordinated_multi_rank": "scheduler_coordinated_multi_rank",
        "independent_units": "scheduler_independent_units",
        "inter_task_networking": "inter_task_networking",
        "collective_communication": "collectives_supported",
        "single_allocation_internal_workers": "single_allocation_internal_workers",
    }
    metadata_value = target.provider_metadata.get(metadata_keys[name])
    if metadata_value == "true":
        return True
    if metadata_value == "false":
        return False
    if metadata_value == "unknown":
        return None
    if name == "coordinated_multi_rank":
        return "COORDINATED_MULTI_RANK" in target.supported_parallelism
    if name == "independent_units":
        return "INDEPENDENT_UNITS" in target.supported_parallelism
    if name == "collective_communication":
        return True if target.supported_collectives else None
    if name == "inter_task_networking":
        return target.networking.available
    return "SINGLE_ALLOCATION_INTERNAL_WORKERS" in target.supported_parallelism


def _unsupported_code(name: str) -> str:
    return {
        "coordinated_multi_rank": "COORDINATED_MULTI_RANK_UNSUPPORTED",
        "inter_task_networking": "INTER_TASK_NETWORKING_UNSUPPORTED",
        "collective_communication": "COLLECTIVE_COMMUNICATION_UNSUPPORTED",
        "independent_units": "INDEPENDENT_SCHEDULER_UNITS_UNSUPPORTED",
        "single_allocation_internal_workers": "INTERNAL_WORKERS_UNSUPPORTED",
    }[name]


def _artifact_blockers(artifact_plan: ArtifactResolutionPlan | None) -> tuple[str, ...]:
    if artifact_plan is None:
        return ()
    blockers = set()
    if artifact_plan.status is not ArtifactResolutionStatus.RESOLVED:
        blockers.add("ARTIFACT_RESOLUTION_INCOMPLETE")
        blockers.update(artifact_plan.blocking_reasons)
    if any(item.planned_action.value == "CONVERT_CONTAINER" for item in artifact_plan.items if item.planned_action is not None):
        blockers.add("CONTAINER_CONVERSION_PENDING")
    return tuple(sorted(blockers))
