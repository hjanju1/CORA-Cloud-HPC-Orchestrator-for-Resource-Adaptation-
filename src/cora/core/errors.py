"""CORA-specific domain errors."""


class CORAError(Exception):
    """Base class for typed CORA domain failures."""


class CORAValidationError(CORAError):
    """A typed model or invariant failed validation."""


class StateTransitionError(CORAError):
    """A lifecycle transition is illegal or disallowed by execution mode."""


class PlanIntegrityError(CORAError):
    """A canonical plan hash does not match its payload."""


class ApprovalError(CORAError):
    """An approval is missing, stale, rejected, or bound to another plan."""


class InterfaceContractError(CORAError):
    """A future provider/interface contract is incomplete or invalid."""
