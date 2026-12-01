"""Source/target capability passports and primitive requirement matching."""

from .models import (
    CapabilityMatchReport,
    CapabilityMatchStatus,
    CapabilityProvenance,
    CapabilityRequirement,
    CapabilityRequirementSet,
    CapabilityRequirementStatus,
    DeclaredTargetCapabilityProfile,
)
from .requirements import derive_capability_requirements
from .source import normalize_source_capability
from .target import load_declared_target_profile, normalize_target_capability, validate_declared_target_profile
from .validation import match_capabilities

__all__ = [
    "CapabilityMatchReport",
    "CapabilityMatchStatus",
    "CapabilityProvenance",
    "CapabilityRequirement",
    "CapabilityRequirementSet",
    "CapabilityRequirementStatus",
    "DeclaredTargetCapabilityProfile",
    "derive_capability_requirements",
    "load_declared_target_profile",
    "match_capabilities",
    "normalize_source_capability",
    "normalize_target_capability",
    "validate_declared_target_profile",
]
