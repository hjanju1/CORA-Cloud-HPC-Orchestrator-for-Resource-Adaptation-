# CORA Core Foundation

## Purpose and scope

CORA (Cloud–HPC Orchestrator for Resource Adaptation) compiles workload
semantics into target-native HPC execution architectures. It does not migrate
Kubernetes Pods. CORA-00 establishes the platform-neutral, typed foundation
for that future compilation boundary.

This phase provides immutable contracts, controlled vocabularies, canonical
plan serialization, a fail-closed lifecycle state machine, validation
primitives, and abstract provider interfaces. It does not discover a
platform, contact infrastructure, transfer artifacts, submit jobs, monitor a
run, or make agent decisions.

## Contract architecture

The core contract flow is:

```text
SourceAdapter
    ↓
CloudWorkloadSnapshot
    ↓
WorkloadIR
    ↓
Capability Passports
    ↓
HPCArchitectureCandidate[]
    ↓
FeasibilityResult
    ↓
CandidateSelection
    ↓
ExecutionBlueprint
    ↓
ApprovalRecord
    ↓
Provider boundary
```

Most arrows are contracts only in CORA-00. The source adapter, target
provider, artifact stager, monitor, verifier, and provenance recorder are
protocols without infrastructure implementations.

`CloudWorkloadSnapshot` is an observation boundary and may carry source
metadata, but it does not contain raw platform client objects. `WorkloadIR`
is the future runtime semantic representation. The versioned P0-D semantic
contracts are frozen ground-truth fixtures; loading one into an IR-shaped
model is representation, not inference.

Core behavior is driven by typed semantic dimensions and capability data. It
must not dispatch on fixture names or encode a provider's behavior in the
semantic layer.

## State machine and execution modes

`CORAStateMachine` owns one explicit lifecycle cursor and an immutable record
for every successful transition. The authoritative transition table includes
discovery, analysis, artifact resolution, planning, selection, approval,
staging, validation, submission, execution, collection, and verification,
with separate failure states for each failure location. Illegal transitions
fail closed with a typed `StateTransitionError`.

The modes are:

* `OBSERVE`: discovery and analysis only; no staging or submission.
* `ADVISORY`: candidates and blueprints may be produced; no staging or
  submission.
* `EXECUTION`: the execution lifecycle is available only after explicit,
  exact approval.

The state machine enforces the mode boundary. The validation layer separately
requires an approved decision, a feasible candidate, a matching blueprint
hash, and a matching approval hash before execution authorization.

## Canonical plan hashing

Canonical serialization uses UTF-8 JSON with stable key ordering, compact
separators, no insignificant whitespace, explicit enum values, UTC ISO-8601
timestamps, and rejected non-finite numbers. The canonical hash of an
`ExecutionBlueprint` is:

```text
SHA256(canonical JSON serialization of the blueprint payload excluding canonical_hash)
```

The `canonical_hash` field is deliberately excluded so the hash does not
recursively hash itself. Hashes are lowercase hexadecimal SHA-256 values.
Changing a candidate resource, artifact manifest reference, rank count, or
execution mode changes the hash. Changing only the stored `canonical_hash`
does not change the payload digest.

## Human governance and immutability

Critical models are frozen after construction. A changed plan is a new model
instance and must receive a new canonical hash. An `ApprovalRecord` binds an
approval or rejection to an exact blueprint ID and canonical hash. If the
blueprint payload changes, the prior approval is stale and cannot authorize
execution.

There is no UI or database in this phase. The typed records are the audit
boundary for future persistence.

## Provider boundaries and security

The deterministic execution boundary is:

```text
Agent proposes
    ↓
typed CORA contract
    ↓
schema/model validation
    ↓
policy/semantic validation
    ↓
human selection/approval where required
    ↓
provider interface
    ↓
deterministic provider implementation
```

No future LLM or agent receives unrestricted shell, SSH, cluster-control, or
filesystem authority. Provider-specific execution belongs behind
`HPCProvider`, and artifact transfer belongs behind `ArtifactStager`.
CORA-00 contains no execution subprocesses, remote commands, scheduler
commands, Kubernetes clients, or transfer implementation.

Credential material is not a transferable ordinary artifact. Future
credential support must use opaque references and policy-controlled provider
interfaces rather than placing secret values in core models.

## Extension points and non-goals

Future phases may add source adapters, capability discovery, semantic
observation/inference, candidate generation, provider implementations,
artifact realization, monitoring, verification, and optional agent assistance.
Those additions must preserve the typed boundaries, exact approval/hash
binding, fail-closed transitions, and platform/workload neutrality defined
here. CORA-00 does not implement those behaviors.
