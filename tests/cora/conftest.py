from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

SRC = Path(__file__).parents[2] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from cora.core import (  # noqa: E402
    ExecutionBlueprint,
    ExecutionMode,
    FeasibilityResult,
    FeasibilityStatus,
    HPCArchitectureCandidate,
)
from cora.core.canonical import blueprint_hash  # noqa: E402


@pytest.fixture
def timestamp() -> datetime:
    return datetime(2026, 10, 26, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def candidate() -> HPCArchitectureCandidate:
    return HPCArchitectureCandidate(
        candidate_id="candidate-a",
        scheduler_shape="generic",
        scheduler_units=1,
        resources_per_unit={"cpu": "4", "memory": "8Gi"},
        application_launcher="launcher",
        application_parallelism="single-program",
        rationale="A minimal target-native candidate for unit tests.",
    )


@pytest.fixture
def feasible_result(candidate: HPCArchitectureCandidate, timestamp: datetime) -> FeasibilityResult:
    return FeasibilityResult(
        status=FeasibilityStatus.FEASIBLE,
        candidate_id=candidate.candidate_id,
        validated_at=timestamp,
        validator_version="test-validator/v1",
    )


@pytest.fixture
def blueprint(
    candidate: HPCArchitectureCandidate,
    feasible_result: FeasibilityResult,
    timestamp: datetime,
) -> ExecutionBlueprint:
    unsigned = ExecutionBlueprint(
        blueprint_id="blueprint-a",
        workload_snapshot_id="snapshot-a",
        workload_ir_id="ir-a",
        source_capability_passport_id="source-passport-a",
        target_capability_passport_id="target-passport-a",
        artifact_manifest_id="manifest-a",
        selected_candidate=candidate,
        feasibility_result=feasible_result,
        execution_mode=ExecutionMode.EXECUTION,
        created_at=timestamp,
        created_by="test",
    )
    return unsigned.model_copy(update={"canonical_hash": blueprint_hash(unsigned)})
