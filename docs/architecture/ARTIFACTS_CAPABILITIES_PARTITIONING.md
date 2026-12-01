# CORA-02 Artifacts, Capabilities, and Logical Partitioning

## Scope

CORA-02 adds three platform-neutral planning foundations without creating an
HPC execution architecture:

1. structural artifact discovery and resolution planning;
2. source and declared-target capability passports with provenance; and
3. semantic logical-work partition planning.

No artifact is transferred, converted, staged, or downloaded. No scheduler,
node, task, queue, or launcher mapping is generated. Capability matching is a
primitive preflight comparison, not candidate feasibility.

## Pipeline

```text
CloudWorkloadSnapshot
        +
SemanticAnalysisResult / WorkloadIR
        ↓
Artifact Discovery
        ↓
ArtifactManifest
        ↓
ArtifactResolutionPlan

Semantic requirements
        +
SourceCapabilityPassport
        +
TargetCapabilityPassport
        ↓
CapabilityMatchReport

SemanticAnalysisResult / WorkloadIR
        ↓
WorkPartitionPlan

CORA-03
        ↓
HPCArchitectureCandidate[]
```

## Artifacts

`ArtifactDescriptor` identifies a structural artifact category such as a
container image, model reference, input/configuration, executable, output
location, or storage reference. Discovery uses snapshot structure—images,
arguments, volume references, ConfigMap references, and bounded source facts—
not fixture or project names.

`ArtifactManifest` is deterministic for equivalent source observations. It
preserves known immutable revisions/digests and carries opaque
`CredentialReference` values separately from ordinary artifacts.

Artifact classification is evidence-based. Explicit public-immutable,
shared-access, or source-only evidence can resolve a class; otherwise the
class remains unresolved. A valid source path or Kubernetes PVC/ConfigMap
reference is not evidence that the same path exists on a target. Source-local
content is therefore never silently classified as shared-accessible.

`ArtifactResolutionPlan` maps each artifact to a planned action:

```text
PUBLIC_REPRODUCIBLE → FETCH_PUBLIC
SHARED_ACCESSIBLE   → REFERENCE_EXISTING
PRIVATE_SOURCE_ONLY → STAGE_PRIVATE
format mismatch     → CONVERT_CONTAINER
```

The action is selected only when target capability and artifact evidence
support it. The plan records unresolved blockers when they do not. These are
plans, not staging results; a future staging phase will record what was
actually materialized.

Secret references never become `ArtifactDescriptor` instances and no secret
value or decoded payload is represented.

## Capability passports and provenance

The source passport is normalized from the read-only source adapter and is
marked as observed source-side information. The target passport is normalized
from a typed operator declaration in CORA-02. Each passport retains a
provenance source and verification status:

```text
LIVE_DISCOVERED              / VERIFIED
DECLARED_BY_OPERATOR        / DECLARED_NOT_LIVE_VERIFIED
STATIC_REFERENCE             / UNKNOWN
UNKNOWN                      / UNKNOWN
```

Unknown means unknown; it is not converted to unsupported. The declared MN5
profile contains only operator-supplied generic capabilities and explicitly
does not claim live validation. A synthetic generic target uses the same
normalization and matching logic; there is no target-name branch.

`CapabilityRequirementSet` is derived only from resolved semantic evidence.
Each requirement is `REQUIRED`, `NOT_REQUIRED`, or `UNRESOLVED`. In particular,
unresolved P0-B independence remains an unresolved independent-unit
requirement. `CapabilityMatchReport` returns `SATISFIED`, `UNSATISFIED`, or
`UNRESOLVED` for primitive requirements. It explicitly records that capability
match is not candidate feasibility.

## Logical work partitioning

`WorkPartitionPlan` describes semantic logical work before target shaping. It
has no scheduler, node, task-per-node, queue, or launcher fields.

```text
INDEPENDENT_UNITS
    logical units may execute independently

COORDINATED_GROUP
    members form one dependent semantic execution group

DYNAMIC_UNRESOLVED
    dynamic items are observed, but independence is not proven

UNRESOLVED
    the source evidence is insufficient for a safe logical plan
```

P0-C's resolved rank topology, dependent execution, collective coordination,
and observed cardinality two produce one `COORDINATED_GROUP` with two members.
The plan retains unresolved synchronization/data/model dimensions but does
not downgrade the already-proven group dependence. A synthetic cardinality
four collective source uses the same logic and produces four members.

P0-B's dynamic cardinality is preserved, but CORA-01 did not prove
independent partitionability. CORA-02 therefore produces
`DYNAMIC_UNRESOLVED` with explicit blockers rather than an independent-unit
plan. A generic manually supplied independent WorkloadIR is supported by the
same planner and is used only in tests.

## Ground-truth and uncertainty boundaries

P0-D contracts remain evaluation-only. Artifact discovery, capability
requirements, capability matching, and partition planning do not import or
read them. Changing a ground-truth mapping cannot change runtime planning for
the same source analysis result.

Unresolved semantics are propagated rather than upgraded. This is a safety and
scientific-integrity rule: a conservative unresolved result is preferable to
a confident unsupported assumption. Logical work partitioning is not physical
scheduler mapping, and no execution architecture is generated in CORA-02.

## Application semantic evidence

Platform observation tells CORA what a deployment is doing; it does not, by
itself, establish which transformations are scientifically valid. In
particular, observing one successful batch run cannot prove that input items
are independent. `ApplicationSemanticEvidence` therefore separates
application contracts and static source analysis from runtime and platform
observations. Independence claims require application-level evidence.

`ApplicationSemanticDescriptor` is produced by a deterministic, fail-closed
reconciliation step. Missing claims remain unresolved, contradictory claims
produce a conflict, and negative evidence is retained. The descriptor is
bound to the application source revision and source hash; a changed source or
contract makes the evidence stale. Observed fixture cardinalities remain
observations and are never promoted to semantic constants.

The semantic classes supported by the generic pipeline are:

```text
FIXED_INDEPENDENT
DYNAMIC_INDEPENDENT
STATIC_COLLECTIVE
```

The resulting architecture stack is:

```text
CloudWorkloadSnapshot
    -> ApplicationSemanticEvidence
    -> ApplicationSemanticDescriptor
    -> WorkloadIR
    -> WorkPartitionPlan
    -> HPCArchitectureCandidate[]
    -> FeasibilityEngine
    -> human selection and blueprint approval
```

Semantic evidence never authorizes execution. Candidate selection, execution
blueprint approval, and typed action authorization remain separate governance
boundaries. Evaluation-only ground truth is not a runtime-planner input.
