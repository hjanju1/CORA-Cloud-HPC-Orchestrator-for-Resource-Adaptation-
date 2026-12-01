from __future__ import annotations

import pytest

from cora.evaluation.orchestration import OrchestrationMetrics
from cora.evaluation.resources import derive_cpu_hours, derive_memory_hours


def test_resource_derivations_are_pure_and_units_are_explicit() -> None:
    assert derive_cpu_hours(7200) == 2.0
    assert derive_memory_hours(1024, 3600) == 1024
    with pytest.raises(ValueError):
        derive_cpu_hours(-1)


def test_orchestration_metrics_reject_negative_counts() -> None:
    with pytest.raises(ValueError):
        OrchestrationMetrics(-1, 0, 0, 0, 0, 0, 0, 0)
