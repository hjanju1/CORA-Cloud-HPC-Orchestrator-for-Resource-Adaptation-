"""Primitive capability matching, deliberately not architecture feasibility."""

from __future__ import annotations

from cora.core.canonical import sha256_digest

from .models import (
    CapabilityMatchItem,
    CapabilityMatchReport,
    CapabilityMatchStatus,
    CapabilityRequirement,
    CapabilityRequirementSet,
    CapabilityRequirementStatus,
)
from cora.core.models import TargetCapabilityPassport


def match_capabilities(
    requirements: CapabilityRequirementSet,
    target: TargetCapabilityPassport,
) -> CapabilityMatchReport:
    items = tuple(_match_requirement(item, target) for item in requirements.requirements)
    if any(item.match_status is CapabilityMatchStatus.UNSATISFIED for item in items):
        overall = CapabilityMatchStatus.UNSATISFIED
    elif any(item.match_status is CapabilityMatchStatus.UNRESOLVED for item in items):
        overall = CapabilityMatchStatus.UNRESOLVED
    else:
        overall = CapabilityMatchStatus.SATISFIED
    report_id = "capability-match-" + sha256_digest(
        {"requirement_set": requirements.requirement_set_id, "target": target.passport_id}
    )[:24]
    return CapabilityMatchReport(
        report_id=report_id,
        target_passport_id=target.passport_id,
        requirement_set_id=requirements.requirement_set_id,
        overall_status=overall,
        items=items,
    )


def _match_requirement(
    requirement: CapabilityRequirement,
    target: TargetCapabilityPassport,
) -> CapabilityMatchItem:
    if requirement.status is CapabilityRequirementStatus.NOT_REQUIRED:
        return CapabilityMatchItem(
            requirement_name=requirement.name,
            requirement_status=requirement.status,
            match_status=CapabilityMatchStatus.SATISFIED,
            target_value=None,
            reason="requirement is explicitly not required",
        )
    if requirement.status is CapabilityRequirementStatus.UNRESOLVED:
        return CapabilityMatchItem(
            requirement_name=requirement.name,
            requirement_status=requirement.status,
            match_status=CapabilityMatchStatus.UNRESOLVED,
            reason="source semantic requirement is unresolved",
        )

    supported_parallelism = set(target.supported_parallelism)
    access = set(target.artifact_access)
    if requirement.name == "independent_units":
        value = _target_bool(target.provider_metadata.get("scheduler_independent_units"), "INDEPENDENT_UNITS" in supported_parallelism)
        return _bool_item(requirement, value, "target independent-unit support")
    if requirement.name == "coordinated_multi_rank":
        value = _target_bool(target.provider_metadata.get("scheduler_coordinated_multi_rank"), "COORDINATED_MULTI_RANK" in supported_parallelism)
        return _bool_item(requirement, value, "target coordinated multi-rank support")
    if requirement.name == "collective_communication":
        value = _target_bool(target.provider_metadata.get("collectives_supported"), bool(target.supported_collectives))
        return _bool_item(requirement, value, "target collective capability")
    if requirement.name == "inter_task_networking":
        value = _tri_state(target.provider_metadata.get("inter_task_networking"), target.networking.available)
        return _bool_item(requirement, value, "target inter-task networking")
    if requirement.name == "private_staging":
        return _bool_item(requirement, "private_staging" in access if access else None, "target private artifact staging")
    if requirement.name == "public_fetch":
        return _bool_item(requirement, "public_fetch" in access if access else None, "target public artifact fetch")
    if requirement.name == "shared_reference":
        return _bool_item(requirement, "shared_reference" in access if access else None, "target shared artifact reference")
    if requirement.name == "artifact_resolution":
        return CapabilityMatchItem(
            requirement_name=requirement.name,
            requirement_status=requirement.status,
            match_status=CapabilityMatchStatus.SATISFIED,
            reason="artifact resolution is a source-side planning result",
        )
    return CapabilityMatchItem(
        requirement_name=requirement.name,
        requirement_status=requirement.status,
        match_status=CapabilityMatchStatus.UNRESOLVED,
        reason="no generic target capability mapping exists for this requirement",
    )


def _bool_item(requirement: CapabilityRequirement, value: bool | None, label: str) -> CapabilityMatchItem:
    status = (
        CapabilityMatchStatus.SATISFIED
        if value is True
        else CapabilityMatchStatus.UNSATISFIED
        if value is False
        else CapabilityMatchStatus.UNRESOLVED
    )
    return CapabilityMatchItem(
        requirement_name=requirement.name,
        requirement_status=requirement.status,
        match_status=status,
        target_value=value,
        reason=f"{label}: {status.value}",
    )


def _target_bool(metadata_value: str | None, fallback: bool) -> bool | None:
    if metadata_value == "true":
        return True
    if metadata_value == "false":
        return False
    if metadata_value == "unknown":
        return None
    return fallback


def _tri_state(metadata_value: str | None, value: bool | None) -> bool | None:
    if metadata_value == "true":
        return True
    if metadata_value == "false":
        return False
    return value
