"""Derive target-neutral capability requirements from resolved semantics."""

from __future__ import annotations

from cora.analysis.semantic import SemanticAnalysisResult, SemanticProperty
from cora.core.canonical import sha256_digest

from .models import (
    CapabilityRequirement,
    CapabilityRequirementSet,
    CapabilityRequirementStatus,
)


def derive_capability_requirements(
    result: SemanticAnalysisResult,
    artifact_plan: object | None = None,
) -> CapabilityRequirementSet:
    values = {
        record.property: record.inferred_value
        for record in result.evidence
        if record.status.value in {"OBSERVED", "INFERRED"}
        and record.strength.value in {"DIRECT", "STRONG"}
    }
    requirements = [
        _requirement(
            "independent_units",
            values.get(SemanticProperty.INDEPENDENT_PARTITIONABILITY.value),
            true_status=CapabilityRequirementStatus.REQUIRED,
            false_status=CapabilityRequirementStatus.NOT_REQUIRED,
            reason_true="resolved semantics permit independent logical units",
            reason_false="resolved semantics prohibit independent partitioning",
            unresolved_reason="independent partitionability is unresolved",
            evidence=(SemanticProperty.INDEPENDENT_PARTITIONABILITY.value,),
        ),
        _requirement(
            "coordinated_multi_rank",
            values.get(SemanticProperty.REQUIRES_COORDINATED_STARTUP.value),
            true_status=CapabilityRequirementStatus.REQUIRED,
            false_status=CapabilityRequirementStatus.NOT_REQUIRED,
            reason_true="coordinated startup is required by resolved source semantics",
            reason_false="coordinated startup is resolved as unnecessary",
            unresolved_reason="coordinated startup is unresolved",
            evidence=(SemanticProperty.REQUIRES_COORDINATED_STARTUP.value,),
        ),
        _requirement(
            "collective_communication",
            values.get(SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION.value),
            true_status=CapabilityRequirementStatus.REQUIRED,
            false_status=CapabilityRequirementStatus.NOT_REQUIRED,
            reason_true="collective communication is required by resolved source semantics",
            reason_false="collective communication is resolved as unnecessary",
            unresolved_reason="collective communication is unresolved",
            evidence=(SemanticProperty.REQUIRES_COLLECTIVE_COMMUNICATION.value,),
        ),
        _requirement(
            "inter_task_networking",
            values.get(SemanticProperty.REQUIRES_COORDINATED_STARTUP.value),
            true_status=CapabilityRequirementStatus.REQUIRED,
            false_status=CapabilityRequirementStatus.NOT_REQUIRED,
            reason_true="coordinated startup requires task-to-task networking",
            reason_false="no coordinated startup requirement is resolved",
            unresolved_reason="networking requirement follows unresolved startup semantics",
            evidence=(SemanticProperty.REQUIRES_COORDINATED_STARTUP.value,),
        ),
    ]
    if artifact_plan is not None:
        requirements.append(_artifact_requirement(artifact_plan))
    requirement_payload = [item.model_dump(mode="python") for item in requirements]
    requirement_set_id = "requirements-" + sha256_digest(
        {"workload_id": result.snapshot_id, "requirements": requirement_payload}
    )[:24]
    return CapabilityRequirementSet(
        requirement_set_id=requirement_set_id,
        workload_id=result.snapshot_id,
        requirements=tuple(requirements),
    )


def _requirement(
    name: str,
    value: object,
    *,
    true_status: CapabilityRequirementStatus,
    false_status: CapabilityRequirementStatus,
    reason_true: str,
    reason_false: str,
    unresolved_reason: str,
    evidence: tuple[str, ...],
) -> CapabilityRequirement:
    if value is True:
        status, reason = true_status, reason_true
    elif value is False:
        status, reason = false_status, reason_false
    else:
        status, reason = CapabilityRequirementStatus.UNRESOLVED, unresolved_reason
    return CapabilityRequirement(name=name, status=status, reason=reason, semantic_evidence=evidence)


def _artifact_requirement(artifact_plan: object) -> CapabilityRequirement:
    items = getattr(artifact_plan, "items", ())
    unresolved = any(getattr(item, "status", None).value != "RESOLVED" for item in items)
    private = any(
        getattr(getattr(item, "artifact", None), "artifact_class", None)
        and getattr(getattr(item, "artifact", None), "artifact_class", None).value == "PRIVATE_SOURCE_ONLY"
        for item in items
    )
    if private:
        return CapabilityRequirement(
            name="private_staging",
            status=CapabilityRequirementStatus.REQUIRED,
            reason="a private source-only artifact requires future staging support",
            semantic_evidence=("artifact_class.PRIVATE_SOURCE_ONLY",),
        )
    if unresolved:
        return CapabilityRequirement(
            name="artifact_resolution",
            status=CapabilityRequirementStatus.UNRESOLVED,
            reason="one or more required artifact resolutions remain unresolved",
        )
    return CapabilityRequirement(
        name="artifact_resolution",
        status=CapabilityRequirementStatus.NOT_REQUIRED,
        reason="all discovered artifact actions are resolved at the planning boundary",
    )
