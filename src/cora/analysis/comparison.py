"""Evaluation-only comparison between inferred semantics and P0-D ground truth."""

from __future__ import annotations

from enum import Enum
from typing import Any, Mapping

from pydantic import BaseModel, ConfigDict, Field

from .semantic import SemanticAnalysisResult


class ComparisonStatus(str, Enum):
    MATCH = "MATCH"
    MISMATCH = "MISMATCH"
    UNRESOLVED = "UNRESOLVED"
    NOT_OBSERVABLE = "NOT_OBSERVABLE"


class SemanticDimensionComparison(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dimension: str = Field(min_length=1)
    inferred_value: Any = None
    expected_value: Any = None
    status: ComparisonStatus


class SemanticComparisonReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    snapshot_id: str
    dimensions: tuple[SemanticDimensionComparison, ...]
    resolved_dimension_count: int
    matched_resolved_dimensions: int
    false_positive_count: int
    unresolved_count: int


def compare_to_ground_truth(
    result: SemanticAnalysisResult,
    contract: Mapping[str, Any],
) -> SemanticComparisonReport:
    """Compare an already-produced result to a separately supplied contract.

    This function is intentionally not imported by the inference path. It
    accepts a mapping so callers decide how evaluation fixtures are loaded.
    """

    expected = _contract_dimensions(contract)
    inferred = {
        record.property: record.inferred_value
        for record in result.evidence
        if record.status.value in {"OBSERVED", "INFERRED"}
        and record.strength.value in {"DIRECT", "STRONG"}
    }
    if result.semantic_class != "UNRESOLVED":
        inferred["workload.semantic_class"] = result.semantic_class
    dimensions: list[SemanticDimensionComparison] = []
    for dimension, expected_value in expected.items():
        if dimension not in inferred:
            status = ComparisonStatus.UNRESOLVED
            inferred_value = None
        else:
            inferred_value = inferred[dimension]
            status = ComparisonStatus.MATCH if inferred_value == expected_value else ComparisonStatus.MISMATCH
        dimensions.append(
            SemanticDimensionComparison(
                dimension=dimension,
                inferred_value=inferred_value,
                expected_value=expected_value,
                status=status,
            )
        )
    resolved = [item for item in dimensions if item.status in {ComparisonStatus.MATCH, ComparisonStatus.MISMATCH}]
    return SemanticComparisonReport(
        snapshot_id=result.snapshot_id,
        dimensions=tuple(dimensions),
        resolved_dimension_count=len(resolved),
        matched_resolved_dimensions=sum(item.status is ComparisonStatus.MATCH for item in resolved),
        false_positive_count=sum(item.status is ComparisonStatus.MISMATCH for item in resolved),
        unresolved_count=sum(item.status is ComparisonStatus.UNRESOLVED for item in dimensions),
    )


def _contract_dimensions(contract: Mapping[str, Any]) -> dict[str, Any]:
    decomposition = contract.get("decomposition", {})
    dependency = contract.get("dependency", {})
    coordination = contract.get("coordination", {})
    synchronization = contract.get("synchronization", {})
    requirements = contract.get("requirements", {})
    return {
        "decomposition.kind": decomposition.get("kind"),
        "decomposition.cardinality_known": decomposition.get("cardinality_known_before_execution"),
        "dependency.type": dependency.get("type"),
        "coordination.type": coordination.get("type"),
        "synchronization.type": synchronization.get("type"),
        "requirements.independent_partitionability": requirements.get("independent_partitionability"),
        "requirements.rank_topology": requirements.get("rank_topology"),
        "requirements.coordinated_startup": requirements.get("coordinated_startup"),
        "requirements.collective_communication": requirements.get("collective_communication"),
        "workload.semantic_class": contract.get("workload", {}).get("semantic_class"),
    }
