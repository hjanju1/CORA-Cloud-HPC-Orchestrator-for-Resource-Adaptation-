# HPC Mapping and Semantic Feasibility

## Purpose and boundary

CORA-03 turns a resolved semantic `WorkPartitionPlan` into target-native HPC architecture candidates and assesses those candidates against known semantic and declared capability constraints. It does not select, approve, render, stage, submit, monitor, or execute a candidate.

The architectural boundary remains:

```text
CORA does not migrate Kubernetes Pods.
CORA compiles workload semantics into target-native HPC execution architectures.
```

Candidate synthesis, semantic/capability feasibility, and execution readiness are separate outcomes. A candidate can be structurally synthesized and semantically feasible while execution remains blocked by unresolved artifacts or unverified target capabilities.

## Parallelism levels

Scheduler-level parallelism describes how a target scheduler may allocate resources: independent units, grouped independent units, one allocation, or one coordinated allocation. Application-level parallelism describes what the application does inside that allocation: no application coordination, internal workers, or coordinated ranks.

These levels are independent. In particular, one scheduler allocation does not mean one process. A coordinated allocation may contain multiple application ranks, and an independent scheduler fan-out is not a substitute for application-level collective coordination.

## Candidate families

The provider-neutral candidate families are:

```text
INDEPENDENT_SCHEDULER_UNITS
GROUPED_INDEPENDENT_UNITS
SINGLE_ALLOCATION_INTERNAL_WORKERS
COORDINATED_MULTI_RANK
```

For independent logical work, the first three families are possible when their target primitives are available or remain to be checked. Grouping is generic: it uses cardinality and an explicit policy bound, supports uneven final groups, and does not encode historical shapes such as `32x1`, `4x8`, or `1x32`.

For a `COORDINATED_GROUP`, synthesis produces a coordinated multi-rank candidate. Its scheduler shape is one coordinated allocation, while its application shape is a coordinated rank group. Concrete launch commands are deliberately absent; a future provider may realize the generic launcher requirement using its native mechanism.

```text
INDEPENDENT_UNITS
       ↓
[ independent scheduler units
  grouped scheduler units
  single allocation/internal workers ]

COORDINATED_GROUP
       ↓
coordinated scheduler allocation
       +
application-level rank launcher
```

## Synthesis and feasibility

`HPCMappingGenerator` consumes semantic work structure and emits deterministic candidate options. An unresolved partition plan is a hard planning blocker: current runtime P0-B therefore produces zero candidates while dependency, coordination, and independent partitionability remain unresolved.

The `FeasibilityEngine` checks known semantic constraints and target capability values. Known incompatibilities are `INFEASIBLE`, with stable issue codes such as:

```text
COLLECTIVE_WORKLOAD_CANNOT_USE_INDEPENDENT_UNITS
RANK_TOPOLOGY_REQUIRED
COORDINATED_STARTUP_MISSING
COLLECTIVE_COMMUNICATION_REQUIRED
COORDINATED_MULTI_RANK_UNSUPPORTED
COLLECTIVE_COMMUNICATION_UNSUPPORTED
```

Unknown capabilities are not treated as false. They produce an unresolved evaluation and block execution readiness. This is distinct from a known semantic or capability conflict.

## Execution readiness

`CandidateEvaluation` preserves these distinctions:

```text
semantic_feasibility: FEASIBLE or INFEASIBLE
evaluation_status: RESOLVED or BLOCKED
execution_readiness: READY or BLOCKED
```

Artifact blockers remain readiness blockers. A planned `CONVERT_CONTAINER` action blocks readiness until a future staging phase performs and verifies conversion, but it does not invalidate an otherwise semantically correct architecture. Declared-but-not-live-verified target capabilities also prevent an execution-ready result.

No candidate is automatically ranked or selected. `CandidateSelection` and `ExecutionBlueprint` remain outside CORA-03.

## Capability boundary

MN5 and the generic batch profile are operator-declared inputs. They can support advisory synthesis and capability assessment, but they are not live provider discovery. Capability matching and candidate feasibility are not execution-architecture validation against a live queue, partition, filesystem, or resource state.

The models are scheduler-neutral. Slurm fields and commands are intentionally absent from production mapping code. A future provider boundary will translate a selected generic candidate into provider-native realization.

## Ground truth and dispatch safety

P0-D contracts remain evaluation-only. Runtime synthesis and feasibility consume observed semantic plans, capability passports, and artifact plans; they do not load semantic contract YAML. Candidate families are derived from orthogonal semantic properties, never from fixture IDs, display names, source controller kinds, target IDs, or scheduler names.

The same implementation handles generic cardinalities, dynamic independent work, and coordinated groups of 2, 4, or 8 members. A false independent-array candidate injected against P0-C is rejected by semantic rules, demonstrating that the mapper is not merely emitting the desired answer.

## CORA-03 flow

```text
WorkPartitionPlan
        +
CapabilityRequirementSet
        +
TargetCapabilityPassport
        +
ArtifactResolutionPlan
        ↓
HPCMappingGenerator
        ↓
HPCArchitectureCandidate[]
        ↓
FeasibilityEngine
        ↓
CandidateEvaluation[]
```

Most downstream execution arrows are contracts only in CORA-03. Rendering, staging, submission, monitoring, approval, and execution are future phases.
