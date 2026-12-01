from __future__ import annotations

from datetime import datetime, timezone

import pytest

from cora.semantics import (
    ApplicationSemanticEvidence,
    ApplicationSemanticEvidenceBundle,
    SemanticEvidenceSource,
    SemanticResolutionStatus,
    SemanticSourceBinding,
    descriptor_to_analysis_result,
    resolve_application_semantics,
    source_binding_is_fresh,
)


NOW = datetime(2026, 10, 27, tzinfo=timezone.utc)
SOURCE_HASH = "a" * 64
CONTRACT_HASH = "b" * 64


def _binding() -> SemanticSourceBinding:
    return SemanticSourceBinding(
        source_paths=("app/inference.py",),
        source_revision="revision-1",
        source_hash=SOURCE_HASH,
        contract_path="semantic.json",
        contract_hash=CONTRACT_HASH,
    )


def _evidence(source: SemanticEvidenceSource, **claims: object) -> ApplicationSemanticEvidence:
    return ApplicationSemanticEvidence(
        evidence_id=f"evidence-{source.value.lower()}",
        evidence_type=source,
        source="semantic.json",
        source_revision="revision-1",
        source_hash=SOURCE_HASH,
        produced_at=NOW,
        **claims,
    )


def _bundle(*evidence: ApplicationSemanticEvidence, observed: tuple[int, ...] = ()) -> ApplicationSemanticEvidenceBundle:
    return ApplicationSemanticEvidenceBundle(
        bundle_id="bundle-test",
        evidence=evidence,
        source_binding=_binding(),
        observed_cardinalities=observed,
        produced_at=NOW,
    )


def _claims(independent: bool = True) -> dict[str, object]:
    return {
        "input_unit": "JSONL_RECORD",
        "decomposition_model": "DYNAMIC_ITEMS",
        "cardinality_semantics": "RUNTIME_DISCOVERED",
        "cross_item_dependency": "INDEPENDENT" if independent else "DEPENDENT",
        "shared_mutable_state": "NONE_RELEVANT_TO_ITEM_CORRECTNESS" if independent else "PRESENT",
        "coordination_requirement": "NONE" if independent else "COLLECTIVE",
        "synchronization_requirement": "NONE" if independent else "STEP_SYNCHRONIZED",
        "collective_requirement": not independent,
        "rank_requirement": "NOT_REQUIRED" if independent else "REQUIRED",
        "coordinated_startup_requirement": "NOT_REQUIRED" if independent else "REQUIRED",
        "independent_partitionability": independent,
        "result_composition": "INDEPENDENT_ITEM_RESULTS" if independent else "COORDINATED_RESULT",
        "ordering_requirement": "INPUT_ORDER_PRESERVED",
    }


def test_application_contract_and_static_evidence_resolve_dynamic_independence() -> None:
    descriptor = resolve_application_semantics(_bundle(
        _evidence(SemanticEvidenceSource.APPLICATION_CONTRACT, **_claims()),
        _evidence(SemanticEvidenceSource.STATIC_SOURCE_ANALYSIS, **_claims()),
        observed=(7, 137),
    ))
    assert descriptor.resolution_status is SemanticResolutionStatus.RESOLVED
    assert descriptor.semantic_class == "DYNAMIC_INDEPENDENT"
    assert descriptor.observed_cardinalities == (7, 137)
    analysis = descriptor_to_analysis_result(descriptor, "generic-runtime-workload")
    assert analysis.workload_ir is not None
    assert analysis.workload_ir.parallelism_descriptor.cardinality_known is False
    assert analysis.workload_ir.parallelism_descriptor.fixture_or_observed_cardinality is None


def test_runtime_observation_cannot_prove_independence() -> None:
    descriptor = resolve_application_semantics(_bundle(
        _evidence(SemanticEvidenceSource.RUNTIME_OBSERVATION, **_claims()),
        observed=(7, 137),
    ))
    assert descriptor.resolution_status is SemanticResolutionStatus.UNRESOLVED
    assert descriptor.independent_partitionability is None
    assert "independent_partitionability" in descriptor.unresolved_fields


def test_contradictory_application_evidence_is_fail_closed() -> None:
    descriptor = resolve_application_semantics(_bundle(
        _evidence(SemanticEvidenceSource.APPLICATION_CONTRACT, **_claims(True)),
        _evidence(SemanticEvidenceSource.STATIC_SOURCE_ANALYSIS, **_claims(False)),
    ))
    assert descriptor.resolution_status is SemanticResolutionStatus.CONFLICT
    assert descriptor.contradictions
    assert descriptor.semantic_class == "UNRESOLVED"


def test_missing_contract_does_not_resolve_independence() -> None:
    claims = _claims()
    claims.pop("independent_partitionability")
    descriptor = resolve_application_semantics(_bundle(
        _evidence(SemanticEvidenceSource.STATIC_SOURCE_ANALYSIS, **claims),
    ))
    assert descriptor.resolution_status is SemanticResolutionStatus.UNRESOLVED


def test_source_binding_staleness_is_detectable(tmp_path) -> None:
    source = tmp_path / "app" / "inference.py"
    source.parent.mkdir()
    source.write_text("one", encoding="utf-8")
    contract = tmp_path / "semantic.json"
    contract.write_text("{}", encoding="utf-8")
    from cora.semantics import build_source_binding

    binding = build_source_binding(tmp_path, ("app/inference.py",), "semantic.json", "revision-1")
    assert source_binding_is_fresh(binding, tmp_path, "revision-1")
    source.write_text("changed", encoding="utf-8")
    assert not source_binding_is_fresh(binding, tmp_path, "revision-1")
    assert not source_binding_is_fresh(binding, tmp_path, "revision-2")


def test_collective_claim_cannot_resolve_as_independent() -> None:
    claims = _claims()
    claims.update({
        "cross_item_dependency": "DEPENDENT",
        "coordination_requirement": "COLLECTIVE",
        "synchronization_requirement": "STEP_SYNCHRONIZED",
        "collective_requirement": True,
        "rank_requirement": "REQUIRED",
        "coordinated_startup_requirement": "REQUIRED",
        "independent_partitionability": False,
    })
    descriptor = resolve_application_semantics(_bundle(
        _evidence(SemanticEvidenceSource.APPLICATION_CONTRACT, **claims),
    ))
    assert descriptor.semantic_class == "UNRESOLVED"
    assert descriptor.resolution_status is SemanticResolutionStatus.UNRESOLVED


def test_declared_rank_requirement_conflicts_with_independence() -> None:
    claims = _claims()
    claims["rank_requirement"] = "REQUIRED"
    descriptor = resolve_application_semantics(_bundle(
        _evidence(SemanticEvidenceSource.APPLICATION_CONTRACT, **claims),
    ))
    assert descriptor.resolution_status is SemanticResolutionStatus.CONFLICT
    assert "independent_partitionability" in descriptor.unresolved_fields
