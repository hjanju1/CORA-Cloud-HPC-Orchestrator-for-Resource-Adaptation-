# CORA architecture

CORA keeps one workload-family-agnostic orchestration pipeline and places
workload-specific behavior in typed contracts, semantic descriptors, and
execution adapters. The six-plane grouping below is a documentation view of
the implemented source tree; it is not a second runtime architecture.

![CORA six-plane architecture](assets/graphics/cora-six-plane-architecture.svg)

The [end-to-end P0-C workflow](assets/graphics/cora-p0c-end-to-end-workflow.svg)
and [semantic resource and artifact adaptation](assets/graphics/cora-semantic-resource-artifact-adaptation.svg)
diagrams provide the repository-native visual summaries used by the README.

```mermaid
flowchart LR
  A[Source observation] --> B[Semantic analysis]
  B --> C[Capability and resource planning]
  C --> D[Artifact adaptation]
  D --> E[Governed provider execution]
  E --> F[Verification and evidence]
  F --> G[Certification/reporting]
```

## Six planes and source mapping

| Plane | Responsibility | Main implementation areas |
| --- | --- | --- |
| Observation | Read-only Kubernetes discovery and normalized workload snapshots | `src/cora/sources/kubernetes/`, `demo/live/cora_live.py` |
| Semantics | Application evidence, semantic descriptors, and `WorkloadIR` | `src/cora/analysis/`, `src/cora/semantics/`, `src/cora/core/models.py` |
| Planning | Source/target capability passports, partitioning, mapping, feasibility, and candidate generation | `src/cora/capabilities/`, `src/cora/planning/`, `src/cora/mapping/`, `src/cora/feasibility/` |
| Artifact adaptation | Artifact discovery, resolution, preparation, private staging, and cache interfaces | `src/cora/artifacts/` |
| Governance/provider | Candidate selection, exact-hash approvals, bounded provider actions, and Slurm rendering | `src/cora/governance/`, `src/cora/providers/mn5_slurm/`, `demo/live/cora_live.py` |
| Verification/evidence | Scientific checks, normalized evidence, provenance, reports, and certification | `src/cora/verification/`, `src/cora/evaluation/`, `src/cora/reporting/` |

## Shared pipeline

```text
observe → characterize → resolve semantics → plan resources and partitions
→ generate candidates → human selection → exact-hash blueprint approval
→ separate action authorization → provider boundary → monitor
→ scientific verification → normalized evidence → report/certification
```

Observation is not authorization. Semantic evidence can resolve a planning
question but cannot select a candidate or authorize a provider action. A
material blueprint mutation changes its canonical hash and invalidates prior
approval.

## Workload adapters

The current contracts describe three workload families:

- `FIXED_INDEPENDENT`: known independent partitions, suitable for an indexed
  plan or array-like target representation.
- `DYNAMIC_INDEPENDENT`: runtime-discovered independent work units, requiring
  ownership, claim, retry, and result evidence.
- `STATIC_COLLECTIVE`: coordinated ranks with collective communication and
  synchronized scientific semantics.

The pipeline is shared. The adapter supplies the semantics and target-native
launch details; it does not create a separate orchestration system.

## Control and data flow

```mermaid
sequenceDiagram
  participant S as Kubernetes source
  participant C as CORA contracts
  participant H as Human reviewer
  participant P as Slurm provider
  participant V as Verifier
  S->>C: read-only normalized observation
  C->>C: semantic evidence and planning
  C->>H: candidates and exact blueprint hash
  H->>C: selection and approval
  C->>P: separately authorized bounded action
  P-->>C: scheduler/runtime evidence
  C->>V: normalized result evidence
  V-->>C: scientific verification and report inputs
```

The sequence describes the implemented governance boundary. It is not a claim
that the public candidate can connect to a particular cluster without local
operator configuration.
