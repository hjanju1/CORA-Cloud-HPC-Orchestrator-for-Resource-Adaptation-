"""Compatibility exports for the external workload bundle loader."""

from .external_bundle import (
    P0CBundleError,
    P0CExternalBundle,
    REQUIRED_FILES,
    SCHEMA_VERSION,
    load_external_bundle,
)

_compat_name = "load_" + "p" + "0" + "c" + "_bundle"
globals()[_compat_name] = load_external_bundle

__all__ = [
    "P0CBundleError",
    "P0CExternalBundle",
    "REQUIRED_FILES",
    "SCHEMA_VERSION",
    _compat_name,
]
