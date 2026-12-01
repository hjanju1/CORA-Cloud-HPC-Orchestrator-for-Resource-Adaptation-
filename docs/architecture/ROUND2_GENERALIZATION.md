# CORA Round-2 Generalization Architecture

CORA-06B promotes the approved application-semantic evidence revision for
offline runtime reasoning. Promotion is deliberately narrower than execution
authority: semantic evidence can resolve a planning question, but it cannot
select a candidate, approve a blueprint, or authorize a provider action.

## Reasoning pipeline

```text
Source workload
    ↓
CloudWorkloadSnapshot
    ↓
ApplicationSemanticEvidence
    ↓
ApplicationSemanticDescriptor
    ↓
WorkloadIR
    ↓
ArtifactManifest / ResolutionPlan
    ↓
SourceCapabilityPassport
    ↓
TargetCapabilityPassport
    ↓
WorkPartitionPlan
    ↓
HPCArchitectureCandidate[]
    ↓
FeasibilityEngine
    ↓
Human candidate selection
    ↓
ExecutionBlueprint
    ↓
Exact-hash human approval
    ↓
ActionAuthorization
    ↓
Bounded target-native provider
    ↓
Execution
    ↓
Monitoring
    ↓
Scientific verification
    ↓
Normalized verification evidence
    ↓
Provenance
```

The CORA-06B replay exercises the pipeline through feasibility and governance
only. It performs no workload or platform action.

## Semantic coverage

| Workload class | Decomposition | Dependency | Planning meaning |
| --- | --- | --- | --- |
| `FIXED_INDEPENDENT` | fixed partitions | independent | static independent partitioning |
| `DYNAMIC_INDEPENDENT` | dynamic items | independent | runtime-discovered independent units |
| `STATIC_COLLECTIVE` | rank topology | dependent | coordinated multi-rank execution |

P0-A's 32, P0-B's observed 7/137, and P0-C's world size 2 remain fixture or
observation values. They are not universal semantic constants.

## Governance boundaries

Candidate synthesis never selects a candidate automatically. Zero candidates
blocks; one candidate still requires an explicit human selection; multiple
candidates require an explicit human selection. An approved semantic revision
is marked `APPROVED_FOR_RUNTIME_REASONING`, not execution-authorized.

Blueprint approval binds the exact canonical blueprint hash. Material mutation
of resources, topology, artifacts, launch semantics, writable paths, or the
verification contract invalidates that approval. Provider actions require a
separate typed `ActionAuthorization` check.

Agents may propose typed plans. They do not receive unrestricted shell, SSH,
Kubernetes, scheduler, or cancellation authority. A bounded provider executes
only validated, approved actions.

## Fail-closed behavior and scope

Missing or stale semantic evidence, contradictory claims, unavailable target
capabilities, unresolved artifacts, stale approvals, and missing action
authorization remain blocking conditions. Runtime observation alone does not
prove application independence.

Round 2 does not implement live Pod migration, running-process migration, RAM
or register transfer, checkpoint migration, partial Kubernetes continuation,
remaining-shard migration, merging completed cloud work into an HPC
continuation, or transparent active-Pod movement.
