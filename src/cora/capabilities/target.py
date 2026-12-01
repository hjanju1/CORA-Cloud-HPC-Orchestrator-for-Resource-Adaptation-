"""Declared target capability intake; no live target discovery."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from cora.core.models import ResourceCapability, TargetCapabilityPassport

from .models import (
    CapabilityProvenance,
    CapabilityProvenanceSource,
    CapabilityVerificationStatus,
    DeclaredTargetCapabilityProfile,
    TargetCapabilityEnvelope,
)


def load_declared_target_profile(path: str | Path) -> DeclaredTargetCapabilityProfile:
    value = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("target profile must contain a mapping")
    return DeclaredTargetCapabilityProfile.model_validate(value)


def normalize_target_capability(
    profile: DeclaredTargetCapabilityProfile,
    *,
    captured_at: datetime | None = None,
) -> TargetCapabilityEnvelope:
    scheduler = profile.scheduler
    parallelism = profile.parallelism
    collective = profile.collectives
    artifact_access = profile.artifact_access
    runtime = profile.container_runtime
    storage = profile.storage
    networking = profile.networking
    supported_parallelism = tuple(
        value
        for value, enabled in (
            ("INDEPENDENT_UNITS", parallelism.independent_units),
            ("COORDINATED_MULTI_RANK", parallelism.coordinated_multi_rank),
        ("SINGLE_ALLOCATION_INTERNAL_WORKERS", parallelism.single_allocation_internal_workers),
        )
        if enabled is True
    )
    access = tuple(
        value
        for value, enabled in (
            ("public_fetch", artifact_access.public_fetch),
            ("shared_reference", artifact_access.shared_reference),
            ("private_staging", artifact_access.private_staging),
        )
        if enabled is True
    )
    metadata = {
        **profile.provider_metadata,
        "target_id": profile.target_id,
        "profile_source": profile.profile_source.value,
        "verification_status": profile.verification_status.value,
        "platform_family": profile.platform_family,
        "container_conversion_supported": _bool_string(runtime.conversion_supported),
        "collectives_supported": _bool_string(collective.supported),
        "inter_task_networking": _bool_string(networking.inter_task_networking),
        "rendezvous_support": _bool_string(networking.rendezvous_support),
        "scheduler_independent_units": _bool_string(scheduler.independent_units_supported),
        "scheduler_coordinated_multi_rank": _bool_string(scheduler.coordinated_multi_rank_supported),
        "memory_allocation_policy": profile.memory_policy.policy.value,
        "memory_per_requested_cpu_gb": (
            str(profile.memory_policy.memory_per_requested_cpu_gb)
            if profile.memory_policy.memory_per_requested_cpu_gb is not None else "unknown"
        ),
        "explicit_memory_request_required": _bool_string(profile.memory_policy.explicit_memory_request_required),
        "explicit_memory_request_supported": _bool_string(profile.memory_policy.explicit_memory_request_supported),
        "memory_policy_provenance": profile.memory_policy.provenance,
    }
    passport = TargetCapabilityPassport(
        passport_id=f"target:{profile.target_id}:declared-v1",
        platform=profile.platform_family,
        captured_at=captured_at or datetime.now(timezone.utc),
        cpu=ResourceCapability(available=profile.cpu_supported),
        gpu=ResourceCapability(available=profile.gpu_supported),
        memory=ResourceCapability(
            capacity=profile.memory_capacity,
            metadata={
                "allocation_policy": profile.memory_policy.policy.value,
                "memory_per_requested_cpu_gb": (
                    str(profile.memory_policy.memory_per_requested_cpu_gb)
                    if profile.memory_policy.memory_per_requested_cpu_gb is not None else "unknown"
                ),
                "explicit_memory_request_required": _bool_string(profile.memory_policy.explicit_memory_request_required),
                "explicit_memory_request_supported": _bool_string(profile.memory_policy.explicit_memory_request_supported),
                "provenance": profile.memory_policy.provenance,
            },
        ),
        storage=ResourceCapability(available=storage.shared_filesystem_available),
        networking=ResourceCapability(available=networking.inter_task_networking),
        container_runtime=tuple(
            value for value in (runtime.kind, *runtime.accepted_formats) if value
        ),
        scheduler=tuple(value for value in (scheduler.kind,) if value),
        shared_filesystem=storage.shared_filesystem_available,
        artifact_access=access,
        supported_parallelism=supported_parallelism,
        supported_collectives=collective.known_backends_or_launch_modes if collective.supported is not False else (),
        provider_metadata=metadata,
        provenance=(f"profile:{profile.target_id}",),
        verification_status=profile.verification_status.value,
    )
    return TargetCapabilityEnvelope(
        passport=passport,
        provenance=CapabilityProvenance(
            source=profile.profile_source,
            verification_status=profile.verification_status,
            reference=f"target-profile:{profile.target_id}",
            details={"live_discovery": "NO"},
        ),
    )


def validate_declared_target_profile(profile: DeclaredTargetCapabilityProfile) -> None:
    """Trigger model validation explicitly for callers using a profile object."""

    DeclaredTargetCapabilityProfile.model_validate(profile.model_dump(mode="python"))


def _bool_string(value: bool | None) -> str:
    return "true" if value is True else "false" if value is False else "unknown"
