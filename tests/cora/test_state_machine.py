from __future__ import annotations

from datetime import datetime, timezone

import pytest

from cora.core import CORAStateMachine, ExecutionMode, ExecutionState
from cora.core.errors import StateTransitionError


def test_legal_transitions_are_recorded_with_injected_time():
    timestamp = datetime(2026, 10, 26, 12, 0, tzinfo=timezone.utc)
    machine = CORAStateMachine(clock=lambda: timestamp)
    machine.transition(
        ExecutionState.DISCOVERING,
        actor="test",
        reason="begin discovery",
        correlation_id="corr-1",
    )
    assert machine.state is ExecutionState.DISCOVERING
    assert machine.history[0].timestamp == timestamp
    assert machine.history[0].from_state is ExecutionState.NEW


def test_illegal_transition_fails_closed():
    machine = CORAStateMachine()
    with pytest.raises(StateTransitionError):
        machine.transition(
            ExecutionState.RUNNING,
            actor="test",
            reason="illegal shortcut",
            correlation_id="corr-1",
        )
    assert machine.state is ExecutionState.NEW
    assert machine.history == ()


@pytest.mark.parametrize("mode", [ExecutionMode.OBSERVE, ExecutionMode.ADVISORY])
def test_non_execution_modes_cannot_enter_execution_lifecycle(mode):
    machine = CORAStateMachine(execution_mode=mode)
    for state in [
        ExecutionState.DISCOVERING,
        ExecutionState.DISCOVERED,
        ExecutionState.ANALYZING,
        ExecutionState.ANALYZED,
        ExecutionState.RESOLVING_ARTIFACTS,
        ExecutionState.ARTIFACTS_RESOLVED,
        ExecutionState.PLANNING,
        ExecutionState.PLAN_OPTIONS_READY,
        ExecutionState.AWAITING_SELECTION,
        ExecutionState.SELECTED,
        ExecutionState.BLUEPRINT_READY,
        ExecutionState.AWAITING_APPROVAL,
        ExecutionState.APPROVED,
    ]:
        machine.transition(
            state,
            actor="test",
            reason="progress",
            correlation_id="corr-1",
        )
    with pytest.raises(StateTransitionError):
        machine.transition(
            ExecutionState.STAGING,
            actor="test",
            reason="must be blocked",
            correlation_id="corr-1",
        )


def test_rejected_state_has_no_outgoing_execution_transition():
    machine = CORAStateMachine()
    for state in [
        ExecutionState.DISCOVERING,
        ExecutionState.DISCOVERED,
        ExecutionState.ANALYZING,
        ExecutionState.ANALYZED,
        ExecutionState.RESOLVING_ARTIFACTS,
        ExecutionState.ARTIFACTS_RESOLVED,
        ExecutionState.PLANNING,
        ExecutionState.PLAN_OPTIONS_READY,
        ExecutionState.AWAITING_SELECTION,
        ExecutionState.SELECTED,
        ExecutionState.BLUEPRINT_READY,
        ExecutionState.AWAITING_APPROVAL,
    ]:
        machine.transition(state, actor="test", reason="progress", correlation_id="corr-1")
    machine.transition(ExecutionState.REJECTED, actor="reviewer", reason="reject", correlation_id="corr-1")
    assert not machine.can_transition(ExecutionState.SUBMITTING)
