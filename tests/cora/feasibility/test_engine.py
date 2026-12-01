from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from cora.artifacts.resolution import (
    ArtifactResolutionItem,
    ArtifactResolutionPlan,
    ArtifactResolutionStatus,
)
from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.core import (
    ArtifactAction,
    ArtifactDescriptor,
    ArtifactClass,
    CandidateFamily,
    FeasibilityStatus,
    HPCArchitectureCandidate,
)
from cora.feasibility import (
    EvaluationStatus,
    ExecutionReadinessStatus,
    evaluate_candidate,
    validate_candidate_evaluation,
)
from cora.mapping import generate_candidates
from cora.planning import PartitionPlanMode

from tests.cora.mapping.test_mapping import NOW, _collective, _target


ROOT = Path(__file__).parents[3]


def _invalid_independent_candidate() -> HPCArchitectureCandidate:
    return HPCArchitectureCandidate(
        candidate_id="invalid-independent-array",
        candidate_family=CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
        scheduler_parallelism="MULTIPLE_INDEPENDENT_UNITS",
        application_parallelism_kind="NONE",
        scheduler_shape="independent scheduler units",
        scheduler_units=2,
        application_parallelism="none",
        rank_topology_required=False,
        coordinated_startup_required=False,
        collective_communication_required=False,
        rationale="injected negative control",
    )


def _p0c_candidate():
    return generate_candidates(_collective(2), _target(), created_at=NOW).candidates[0]


def _blocked_artifact_plan() -> ArtifactResolutionPlan:
    return ArtifactResolutionPlan(
        plan_id="resolution-blocked",
        workload_snapshot_id="snapshot",
        manifest_id="manifest",
        status=ArtifactResolutionStatus.BLOCKED,
        blocking_reasons=("unresolved:artifact",),
        created_at=NOW,
    )


def test_p0c_independent_array_is_infeasible():
    evaluation = evaluate_candidate(_invalid_independent_candidate(), _collective(2), _target(), validated_at=NOW)
    assert evaluation.semantic_feasibility.status is FeasibilityStatus.INFEASIBLE
    assert "COLLECTIVE_WORKLOAD_CANNOT_USE_INDEPENDENT_UNITS" in {
        item.code for item in evaluation.semantic_feasibility.issues
    }


def test_valid_p0c_candidate_is_semantically_feasible_but_artifacts_block_readiness():
    evaluation = evaluate_candidate(_p0c_candidate(), _collective(2), _target(), artifact_plan=_blocked_artifact_plan(), validated_at=NOW)
    assert evaluation.semantic_feasibility.status is FeasibilityStatus.FEASIBLE
    assert evaluation.execution_readiness is ExecutionReadinessStatus.BLOCKED
    assert "ARTIFACT_RESOLUTION_INCOMPLETE" in evaluation.readiness_blockers
    assert "TARGET_CAPABILITIES_NOT_LIVE_VERIFIED" not in evaluation.readiness_blockers
    validate_candidate_evaluation(evaluation)


def test_rank_topology_and_coordinated_startup_are_hard_semantic_requirements():
    candidate = _p0c_candidate().model_copy(
        update={
            "rank_topology_required": False,
            "coordinated_startup_required": False,
            "collective_communication_required": False,
        }
    )
    evaluation = evaluate_candidate(candidate, _collective(2), _target(), validated_at=NOW)
    codes = {item.code for item in evaluation.semantic_feasibility.issues}
    assert {"RANK_TOPOLOGY_REQUIRED", "COORDINATED_STARTUP_MISSING", "COLLECTIVE_COMMUNICATION_REQUIRED"} <= codes
    assert evaluation.semantic_feasibility.status is FeasibilityStatus.INFEASIBLE


def test_unsupported_collective_target_rejects_candidate():
    target = _target().model_copy(update={
        "provider_metadata": {
            "scheduler_coordinated_multi_rank": "false",
            "inter_task_networking": "false",
            "collectives_supported": "false",
        },
        "supported_parallelism": (),
        "supported_collectives": (),
        "networking": {"available": False},
    })
    evaluation = evaluate_candidate(_p0c_candidate(), _collective(2), target, validated_at=NOW)
    assert evaluation.semantic_feasibility.status is FeasibilityStatus.INFEASIBLE
    assert "COORDINATED_MULTI_RANK_UNSUPPORTED" in {item.code for item in evaluation.semantic_feasibility.issues}
    assert "COLLECTIVE_COMMUNICATION_UNSUPPORTED" in {item.code for item in evaluation.semantic_feasibility.issues}


def test_unknown_collective_target_blocks_without_false_rejection():
    target = _target("unknown").model_copy(update={
        "provider_metadata": {
            "scheduler_coordinated_multi_rank": "unknown",
            "inter_task_networking": "unknown",
            "collectives_supported": "unknown",
        },
        "supported_parallelism": (),
        "supported_collectives": (),
        "networking": {"available": None},
        "verification_status": "UNKNOWN",
    })
    evaluation = evaluate_candidate(_p0c_candidate(), _collective(2), target, validated_at=NOW)
    assert evaluation.semantic_feasibility.status is FeasibilityStatus.FEASIBLE
    assert evaluation.evaluation_status is EvaluationStatus.BLOCKED
    assert evaluation.execution_readiness is ExecutionReadinessStatus.BLOCKED
    assert "TARGET_CAPABILITY_UNKNOWN" in evaluation.unresolved_capabilities


def test_container_conversion_blocks_readiness_but_not_semantic_feasibility():
    artifact = ArtifactDescriptor(
        artifact_id="container",
        logical_name="container",
        artifact_type="container_image",
        artifact_class=ArtifactClass.PRIVATE_SOURCE_ONLY,
        uri_or_reference="oci://example/image",
    )
    plan = ArtifactResolutionPlan(
        plan_id="resolution-conversion",
        workload_snapshot_id="snapshot",
        manifest_id="manifest",
        items=(ArtifactResolutionItem(
            artifact=artifact,
            classification_status="RESOLVED",
            planned_action=ArtifactAction.CONVERT_CONTAINER,
            status=ArtifactResolutionStatus.RESOLVED,
            reason="conversion planned",
        ),),
        status=ArtifactResolutionStatus.RESOLVED,
        created_at=NOW,
    )
    evaluation = evaluate_candidate(_p0c_candidate(), _collective(2), _target(), artifact_plan=plan, validated_at=NOW)
    assert evaluation.semantic_feasibility.status is FeasibilityStatus.FEASIBLE
    assert evaluation.execution_readiness is ExecutionReadinessStatus.BLOCKED
    assert "CONTAINER_CONVERSION_PENDING" in evaluation.readiness_blockers
