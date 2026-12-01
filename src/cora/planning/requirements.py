"""Small helpers for reading resolved semantic values during planning."""

from __future__ import annotations

from typing import Any

from cora.analysis.semantic import SemanticAnalysisResult


def resolved_semantic_values(result: SemanticAnalysisResult) -> dict[str, Any]:
    values = {
        record.property: record.inferred_value
        for record in result.evidence
        if record.status.value in {"OBSERVED", "INFERRED"}
        and record.strength.value in {"DIRECT", "STRONG"}
    }
    if result.workload_ir is not None:
        ir = result.workload_ir
        values.update(
            {
                "decomposition.kind": ir.decomposition.value,
                "decomposition.cardinality_known": ir.parallelism_descriptor.cardinality_known,
                "decomposition.observed_cardinality": ir.parallelism_descriptor.fixture_or_observed_cardinality,
                "dependency.type": ir.dependency.value,
                "coordination.type": ir.coordination.value,
                "synchronization.type": ir.synchronization.value,
                "requirements.independent_partitionability": ir.independent_partitionability,
                "requirements.rank_topology": ir.requires_rank_topology,
                "requirements.coordinated_startup": ir.requires_coordinated_startup,
                "requirements.collective_communication": ir.requires_collective_communication,
            }
        )
    return values
