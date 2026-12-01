"""Stable source capability passport normalization."""

from cora.core.models import SourceCapabilityPassport

from .models import (
    CapabilityProvenance,
    CapabilityProvenanceSource,
    CapabilityVerificationStatus,
    SourceCapabilityEnvelope,
)


def normalize_source_capability(passport: SourceCapabilityPassport) -> SourceCapabilityEnvelope:
    normalized = passport.model_copy(
        update={
            "verification_status": CapabilityVerificationStatus.VERIFIED.value,
            "provenance": ("source-adapter-observation",),
        }
    )
    return SourceCapabilityEnvelope(
        passport=normalized,
        provenance=CapabilityProvenance(
            source=CapabilityProvenanceSource.LIVE_DISCOVERED,
            verification_status=CapabilityVerificationStatus.VERIFIED,
            reference=passport.passport_id,
            details={"scope": "source-platform-only"},
        ),
    )
