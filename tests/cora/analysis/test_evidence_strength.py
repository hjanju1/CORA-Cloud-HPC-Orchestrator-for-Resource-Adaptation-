from __future__ import annotations

from cora.analysis.evidence import (
    EvidenceSource,
    EvidenceStatus,
    EvidenceStrength,
    SemanticEvidenceRecord,
    is_resolvable,
)


def test_only_direct_or_strong_evidence_resolves_a_property():
    source = EvidenceSource(source_type="test", path="fixture", detail="bounded observation")
    for strength in (EvidenceStrength.DIRECT, EvidenceStrength.STRONG):
        record = SemanticEvidenceRecord(
            property="example",
            inferred_value=True,
            evidence_sources=(source,),
            reason="test",
            strength=strength,
            status=EvidenceStatus.INFERRED,
        )
        assert is_resolvable(record)

    for strength in (EvidenceStrength.SUPPORTING, EvidenceStrength.WEAK):
        record = SemanticEvidenceRecord(
            property="example",
            inferred_value=True,
            reason="test",
            strength=strength,
            status=EvidenceStatus.INFERRED,
        )
        assert not is_resolvable(record)
