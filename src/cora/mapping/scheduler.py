"""Scheduler-level descriptions with no provider command rendering."""

from __future__ import annotations

from math import ceil


def logical_unit_groups(cardinality: int, max_per_scheduler_unit: int) -> tuple[tuple[str, ...], ...]:
    if cardinality < 1:
        raise ValueError("cardinality must be positive")
    if max_per_scheduler_unit < 1:
        raise ValueError("max_per_scheduler_unit must be positive")
    return tuple(
        tuple(
            f"unit-{index:06d}"
            for index in range(start, min(start + max_per_scheduler_unit, cardinality))
        )
        for start in range(0, cardinality, max_per_scheduler_unit)
    )


def grouped_scheduler_units(cardinality: int, max_per_scheduler_unit: int) -> int:
    return ceil(cardinality / max_per_scheduler_unit)
