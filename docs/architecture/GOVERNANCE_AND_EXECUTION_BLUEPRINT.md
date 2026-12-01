# Governance and ExecutionBlueprint

## Purpose and human gate

CORA-04A turns candidate options and their evaluations into reviewable governance artifacts. It does not decide for a human. The real P0-C candidate remains explicitly unselected, unapproved, and unauthorized.

```text
candidate options
        ↓
CandidateReviewPacket
        ↓
explicit candidate identifier supplied by a human
        ↓
CandidateSelection
        ↓
ExecutionBlueprint
        ↓
explicit approval or rejection
        ↓
execution-authorization gate
```

There is no first-candidate default and one candidate is still a choice. A review packet with zero options cannot create a selection or blueprint.

## Review packet and preview

`CandidateReviewPacket` presents candidate evaluations, semantic feasibility, execution readiness, readiness blockers, target capability provenance, live-verification status, and artifact-resolution status. It has no selected candidate and no approval.

`ExecutionBlueprintPreview` is a candidate-specific presentation artifact, not a human selection. It is explicitly marked:

```text
selection_status=PENDING_HUMAN_SELECTION
approval_status=UNAPPROVED
execution_authorized=NO
```

Current P0-C review state:

```text
semantic feasibility = FEASIBLE
execution readiness = BLOCKED
blockers = ARTIFACT_RESOLUTION_INCOMPLETE,
           TARGET_CAPABILITIES_NOT_LIVE_VERIFIED
execution mode = ADVISORY
```

P0-B has no candidates because architecture synthesis is blocked; it receives no blueprint.

## ExecutionBlueprint and canonical integrity

The validated `ExecutionBlueprint` is the single logical source for all representations. YAML, JSON, and PDF are generated from that object. YAML is a persisted human-readable representation; JSON is API-safe; PDF is a presentation artifact.

The logical blueprint hash remains:

```text
canonical_hash = SHA256(canonical JSON serialization of the validated blueprint payload excluding canonical_hash)
```

YAML whitespace and PDF bytes do not participate in the logical blueprint hash. A PDF byte SHA-256 may be recorded separately, but it is not the blueprint hash.

Material changes to rank count, candidate shape, artifact references, execution mode, readiness, or target verification produce a new canonical hash. Any existing approval bound to the old hash is stale and invalid.

## Selection and approval

`CandidateSelection` requires an offered candidate ID, actor, timestamp, and reason. `ApprovalRecord` binds a decision to the exact blueprint ID and canonical hash. Rejected decisions can be recorded as governance outcomes but cannot authorize execution.

Approval is necessary but not sufficient. `authorize_execution` independently checks:

```text
blueprint integrity
exact approval hash
execution mode
semantic feasibility
execution readiness
artifact resolution
target live verification
```

Thus an approved advisory blueprint remains blocked, and an approved P0-C blueprint remains blocked while artifacts are unresolved or target capabilities are not live-verified. No approval can override a technical readiness blocker.

## State-machine integration

The existing fail-closed state machine continues to own lifecycle transitions:

```text
PLAN_OPTIONS_READY
        ↓
AWAITING_SELECTION
        ↓ explicit selection
SELECTED
        ↓ blueprint construction
BLUEPRINT_READY
        ↓ review request
AWAITING_APPROVAL
        ↓ explicit decision
APPROVED or REJECTED
```

CORA-04A does not perform the real P0-C selection or approval transitions. Test-only helpers exercise those transitions with explicit actors and records.

## CORA-05 implication

When future phases complete artifact resolution, live-verify target capabilities, or bind provider realization details, material blueprint content may change. That produces a new canonical hash, invalidates any earlier approval, and requires a new human approval. This is intentional plan-integrity behavior.

## Security and non-goals

The governance package has no shell, Kubernetes, SSH, scheduler, staging, transfer, or execution authority. It contains no agent decision-making. Human decisions are bounded typed inputs; they are not inferred from feasibility or candidate count.
