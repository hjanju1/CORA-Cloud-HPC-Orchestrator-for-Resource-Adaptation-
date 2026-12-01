"""Explicit fail-closed CORA lifecycle state machine."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone

from .enums import ExecutionMode, ExecutionState
from .errors import StateTransitionError
from .models import StateTransitionRecord


LEGAL_TRANSITIONS: dict[ExecutionState, frozenset[ExecutionState]] = {
    ExecutionState.NEW: frozenset({ExecutionState.DISCOVERING}),
    ExecutionState.DISCOVERING: frozenset({ExecutionState.DISCOVERED, ExecutionState.DISCOVERY_FAILED}),
    ExecutionState.DISCOVERED: frozenset({ExecutionState.ANALYZING}),
    ExecutionState.ANALYZING: frozenset({ExecutionState.ANALYZED, ExecutionState.ANALYSIS_FAILED}),
    ExecutionState.ANALYZED: frozenset({ExecutionState.RESOLVING_ARTIFACTS}),
    ExecutionState.RESOLVING_ARTIFACTS: frozenset({ExecutionState.ARTIFACTS_RESOLVED, ExecutionState.ARTIFACT_RESOLUTION_FAILED}),
    ExecutionState.ARTIFACTS_RESOLVED: frozenset({ExecutionState.PLANNING}),
    ExecutionState.PLANNING: frozenset({ExecutionState.PLAN_OPTIONS_READY, ExecutionState.PLANNING_FAILED}),
    ExecutionState.PLAN_OPTIONS_READY: frozenset({ExecutionState.AWAITING_SELECTION}),
    ExecutionState.AWAITING_SELECTION: frozenset({ExecutionState.SELECTED}),
    ExecutionState.SELECTED: frozenset({ExecutionState.BLUEPRINT_READY}),
    ExecutionState.BLUEPRINT_READY: frozenset({ExecutionState.AWAITING_APPROVAL}),
    ExecutionState.AWAITING_APPROVAL: frozenset({ExecutionState.APPROVED, ExecutionState.REJECTED}),
    ExecutionState.APPROVED: frozenset({ExecutionState.STAGING}),
    ExecutionState.REJECTED: frozenset(),
    ExecutionState.STAGING: frozenset({ExecutionState.STAGED, ExecutionState.STAGING_FAILED}),
    ExecutionState.STAGED: frozenset({ExecutionState.VALIDATING}),
    ExecutionState.VALIDATING: frozenset({ExecutionState.READY_TO_EXECUTE, ExecutionState.VALIDATION_FAILED}),
    ExecutionState.READY_TO_EXECUTE: frozenset({ExecutionState.SUBMITTING}),
    ExecutionState.SUBMITTING: frozenset({ExecutionState.SUBMITTED, ExecutionState.SUBMISSION_FAILED}),
    ExecutionState.SUBMITTED: frozenset({ExecutionState.RUNNING, ExecutionState.EXECUTION_FAILED}),
    ExecutionState.RUNNING: frozenset({ExecutionState.COLLECTING, ExecutionState.EXECUTION_FAILED}),
    ExecutionState.COLLECTING: frozenset({ExecutionState.VERIFYING, ExecutionState.COLLECTION_FAILED}),
    ExecutionState.VERIFYING: frozenset({ExecutionState.COMPLETED, ExecutionState.VERIFICATION_FAILED}),
    ExecutionState.COMPLETED: frozenset(),
    ExecutionState.DISCOVERY_FAILED: frozenset(),
    ExecutionState.ANALYSIS_FAILED: frozenset(),
    ExecutionState.ARTIFACT_RESOLUTION_FAILED: frozenset(),
    ExecutionState.PLANNING_FAILED: frozenset(),
    ExecutionState.STAGING_FAILED: frozenset(),
    ExecutionState.VALIDATION_FAILED: frozenset(),
    ExecutionState.SUBMISSION_FAILED: frozenset(),
    ExecutionState.EXECUTION_FAILED: frozenset(),
    ExecutionState.COLLECTION_FAILED: frozenset(),
    ExecutionState.VERIFICATION_FAILED: frozenset(),
}

_EXECUTION_STATES = frozenset(
    {
        ExecutionState.STAGING,
        ExecutionState.STAGED,
        ExecutionState.VALIDATING,
        ExecutionState.READY_TO_EXECUTE,
        ExecutionState.SUBMITTING,
        ExecutionState.SUBMITTED,
        ExecutionState.RUNNING,
        ExecutionState.COLLECTING,
        ExecutionState.VERIFYING,
        ExecutionState.COMPLETED,
    }
)


class CORAStateMachine:
    """Mutable lifecycle cursor with immutable transition records."""

    def __init__(
        self,
        execution_mode: ExecutionMode = ExecutionMode.EXECUTION,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.execution_mode = execution_mode
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._state = ExecutionState.NEW
        self._history: list[StateTransitionRecord] = []

    @property
    def state(self) -> ExecutionState:
        return self._state

    @property
    def history(self) -> tuple[StateTransitionRecord, ...]:
        return tuple(self._history)

    def can_transition(self, to_state: ExecutionState) -> bool:
        if to_state not in LEGAL_TRANSITIONS[self._state]:
            return False
        return self._mode_allows(to_state)

    def transition(
        self,
        to_state: ExecutionState,
        *,
        actor: str,
        reason: str,
        correlation_id: str,
        timestamp: datetime | None = None,
    ) -> StateTransitionRecord:
        if to_state not in LEGAL_TRANSITIONS[self._state]:
            raise StateTransitionError(f"illegal transition {self._state} -> {to_state}")
        if not self._mode_allows(to_state):
            raise StateTransitionError(
                f"execution mode {self.execution_mode} cannot transition into {to_state}"
            )
        record = StateTransitionRecord(
            from_state=self._state,
            to_state=to_state,
            timestamp=timestamp or self._clock(),
            actor=actor,
            reason=reason,
            correlation_id=correlation_id,
        )
        self._history.append(record)
        self._state = to_state
        return record

    def _mode_allows(self, to_state: ExecutionState) -> bool:
        if self.execution_mode in {ExecutionMode.OBSERVE, ExecutionMode.ADVISORY}:
            return to_state not in _EXECUTION_STATES
        return True
