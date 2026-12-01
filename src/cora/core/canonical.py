"""Deterministic canonical serialization and plan integrity."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel

from .errors import PlanIntegrityError


def _to_jsonable(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return _to_jsonable(value.model_dump(mode="python", exclude_none=False))
    if isinstance(value, Enum):
        return _to_jsonable(value.value)
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("canonical timestamps must be timezone-aware")
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, dict):
        return {str(key): _to_jsonable(child) for key, child in value.items()}
    if isinstance(value, (tuple, list)):
        return [_to_jsonable(child) for child in value]
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("NaN and Infinity are not valid canonical values")
    return value


def canonical_json_bytes(value: Any) -> bytes:
    """Serialize a validated value to stable UTF-8 canonical JSON bytes."""

    normalized = _to_jsonable(value)
    return json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def sha256_digest(value: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def blueprint_payload(blueprint: Any) -> Any:
    """Return the blueprint payload excluding its self-referential hash."""

    if not hasattr(blueprint, "model_dump"):
        raise TypeError("blueprint_payload requires a validated model")
    return blueprint.model_dump(mode="python", exclude={"canonical_hash"})


def blueprint_hash(blueprint: Any) -> str:
    """Hash canonical blueprint JSON with canonical_hash excluded."""

    return sha256_digest(blueprint_payload(blueprint))


def assert_blueprint_hash(blueprint: Any) -> None:
    expected = blueprint_hash(blueprint)
    if blueprint.canonical_hash != expected:
        raise PlanIntegrityError(
            f"blueprint hash mismatch: expected {expected}, got {blueprint.canonical_hash}"
        )
