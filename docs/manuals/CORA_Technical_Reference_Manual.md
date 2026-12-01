# CORA: Cloud–HPC Orchestrator for Resource Adaptation

## Architecture, Semantic Orchestration, Governed Execution and Scientific Validation

**Document status:** implementation-grounded release documentation for the
proposed CORA v1.0.0-RC1 source candidate.

This manual describes the code and evidence that are actually present in the
public candidate. It distinguishes local implementation and offline validation
from the historically demonstrated, site-connected P0-C execution. It does not
claim universal infrastructure portability, live Pod migration, or a fresh
cluster execution by the public candidate.

## 1. Executive summary

CORA turns evidence about a workload into a governed, target-native execution
plan. It separates observation, semantic interpretation, resource planning,
artifact adaptation, provider actions, and scientific verification. The shared
pipeline is workload-family agnostic; typed contracts and provider adapters
carry family- and target-specific meaning.

The public candidate contains:

- read-only Kubernetes observation adapters and offline fixtures;
- semantic analysis and `WorkloadIR`-style contracts;
- capability passports, logical partitioning, mapping and feasibility checks;
- artifact identity, preparation, staging and verification contracts;
- human-governed provider boundaries, including MN5/Slurm rendering;
- scientific verification, provenance and certification reporting; and
- a safe local P0-C rehearsal and a 269-test regression suite.

The candidate does not contain private run directories, credentials, model
weights, OCI/SIF artifacts, raw cluster evidence or a target-connected proof.

## 2. Motivation and design principles

Cloud and HPC expose different execution contracts. A Kubernetes object can
describe Pods, images, replicas, environment, volumes and resource requests;
that information does not by itself establish application semantics, data
ownership, rank coordination, scheduler policy or scientific completion.

CORA therefore follows six principles:

1. Observe before planning.
2. Preserve application meaning rather than copying syntax.
3. Make resource and topology choices explicit.
4. Bind artifacts, plans and actions to immutable identities and hashes.
5. Separate human governance from provider execution.
6. Treat scientific verification and provenance as independent evidence.

## 3. Six-plane architecture

```mermaid
flowchart LR
    A[Observation] --> B[Semantics]
    B --> C[Planning]
    C --> D[Artifact adaptation]
    D --> E[Governance and provider execution]
    E --> F[Verification and evidence]
    F --> G[Certification and reporting]
```

| Plane | Implemented responsibility | Primary source areas |
|---|---|---|
| Observation | Bounded source snapshots and normalized workload facts | `src/cora/sources/kubernetes/`, `demo/live/cora_live.py` |
| Semantics | Application evidence, semantic descriptors and workload contracts | `src/cora/analysis/`, `src/cora/semantics/`, `src/cora/core/` |
| Planning | Capability passports, partitioning, mapping, feasibility and candidates | `src/cora/capabilities/`, `src/cora/planning/`, `src/cora/mapping/`, `src/cora/feasibility/` |
| Artifact adaptation | Artifact discovery, resolution, preparation, staging and cache contracts | `src/cora/artifacts/` |
| Governance/provider execution | Selection, exact-hash approvals, bounded actions and Slurm rendering | `src/cora/governance/`, `src/cora/providers/mn5_slurm/`, `demo/live/cora_live.py` |
| Verification/evidence | Scientific checks, normalized evidence, provenance and reports | `src/cora/verification/`, `src/cora/evaluation/`, `src/cora/reporting/` |

The six-plane grouping is a documentation view of the implemented source tree,
not a second runtime architecture.

## 4. Shared orchestration workflow

```text
observe → characterize → resolve semantics → plan resources and partitions
→ generate candidates → human selection → exact-hash blueprint approval
→ separately authorize an action → provider boundary → monitor
→ verify science → normalize evidence → report/certify
```

Observation does not authorize execution. Semantic evidence can resolve a
planning question but cannot select a candidate. A material blueprint change
changes its canonical hash and invalidates an earlier approval. Preparation,
staging, submission and result collection are separate action records.

## 5. Observation and workload discovery

The Kubernetes source adapter is designed for bounded, read-only discovery.
Offline tests use serialized fixtures and a recording client; they do not
contact a cluster. The adapter normalizes controller kind, namespace, name,
UID, replicas, Pods, resource requests, environment hints and volumes into
typed facts.

Discovery is intentionally incomplete evidence. A controller shape or replica
count does not prove independent work, dynamic ownership, collective
communication or scientific completion. Missing or contradictory source facts
remain unresolved rather than being inferred.

## 6. Semantic characterization and WorkloadIR

CORA classifies the execution family using application evidence:

- `FIXED_INDEPENDENT`: known independent partitions that can map to indexed or
  array-like execution;
- `DYNAMIC_INDEPENDENT`: runtime-discovered work requiring ownership, claims,
  retries and result identity; and
- `STATIC_COLLECTIVE`: coordinated ranks requiring stable topology, collective
  communication and synchronized scientific semantics.

The semantic layer records dependency, coordination, rank, data, resource and
completion requirements in platform-neutral form. The target adapter consumes
that meaning; it does not simply translate YAML keys into scheduler flags.

## 7. Capability passports and planning

Source and target capabilities are represented separately. Planning combines:

1. source evidence and semantic requirements;
2. target capability and policy facts;
3. resource and topology constraints;
4. artifact and data placement requirements; and
5. governance and verification prerequisites.

Logical partitioning describes how work is divided before a provider-specific
realization is selected. Candidate generation can produce more than one
feasible architecture. Feasible does not mean optimal, approved or live
verified.

## 8. Artifact adaptation

Artifact adaptation is distinct from semantic planning. The MN5/Slurm boundary
models an operator-supplied OCI archive, conversion to SIF where authorized,
digest verification, target staging and target-side verification.

The public workflow is:

1. supply a locally controlled artifact;
2. verify path, size, digest and inspection evidence;
3. create a run-bound preparation request;
4. review and authorize preparation separately;
5. perform conversion only within the approved provider boundary; and
6. verify the resulting artifact before staging or execution.

The candidate does not bundle an OCI archive, SIF, private model weights or
remote staging evidence. Artifact mismatch fails closed. Artifact adaptation is
not live Pod migration and does not transfer process memory or register state.

## 9. Governance and safety

The state machine separates planning, candidate selection, blueprint approval,
preparation, staging, execution and verification. Each material action is
bound to the run, specification, approval, authorization and relevant source or
artifact hashes.

The provider boundary is not an unrestricted shell or SSH authority. Typed
inputs, validated paths, target identity checks, explicit action authorization
and reconciliation protect the boundary. An action-local field such as
`slurm_submission_performed` describes that action record; it is not a
replacement for authoritative scheduler evidence.

## 10. Provider-native Slurm execution

The MN5 provider renders a selected blueprint into a native Slurm script. The
P0-C reference contract uses one shared allocation, two coordinated ranks,
Gloo/CPU semantics and explicit CPU/memory/topology checks.

The provider supports separate stages for read-only discovery, scheduler
validation, preparation, staging, submission, monitoring, reconciliation and
result verification. The declared target profile is
`DECLARED_NOT_LIVE_VERIFIED` in the public candidate. A real target requires
site-approved identities, account, partition, QoS, runtime, storage, artifact
and authorization evidence.

The public parser uses exact `NodeList`/`Nodes` keys, never treats
`ReqNodeList` or `ExcNodeList` as the allocated node, retains accounting
fallback where documented, and fails closed on genuine independent scheduler
contradictions.

## 11. Verification, evidence and certification

Scientific verification is separate from scheduler success. The P0-C verifier
checks normalized worker/result identity, rank cardinality, training
completion, finite metrics and synchronization invariants. Artifact verification
checks per-file identity and hashes where evidence is available.

Certification preserves six criteria:

1. evidence integrity;
2. governance bindings;
3. artifact integrity;
4. Slurm execution;
5. scientific verification; and
6. scientific output integrity.

The reporting layer selects append-only report revisions using revision ordering
and evidence integrity. A later certified report can supersede an earlier
failed intermediate report for the same run without erasing the earlier record.

## 12. Workload maturity boundary

| Workload | Public implementation | Validated claim |
|---|---|---|
| P0-A fixed-independent | Observation, partitioning and planning contracts with offline fixtures | Offline interface/planning support; no scientific target certificate |
| P0-B dynamic-independent | Semantic and generic planning path | Offline semantic/planning support; executable application/container environment deferred from core-first v0.1.0 |
| P0-C static-collective | Kubernetes observation, governed MN5/Slurm path, verifier and operator CLI | Historically demonstrated and finally CORA-certified; executable application/container environment deferred; not a fresh public-candidate live execution |

## 13. Historical certified P0-C case study

The historical run `20261113T161232Z-p0c-webinar-replay` completed scheduler
execution, distributed rank coordination, scientific verification and output
integrity checks. Intermediate report `r001` failed because the defective
parser captured `ReqNodeList=(null)` as `NodeList`. Later append-only report
`r002` certified the same run. Both revisions remain auditable.

Phase 4 corrected the parser in the isolated public candidate and added eleven
targeted regression tests. The defective behavior was reproduced in an offline
fixture; corrected offline replay certified with all six criteria. This is
preserved historical and offline evidence, not a new infrastructure execution.

The core-first v0.1.0 snapshot does not bundle the P0-B or P0-C executable
application/container environments. Those stacks are deferred pending
third-party dependency remediation and genuine local workload qualification.

## 14. Reproducibility and qualification

From the public repository root:

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest -q
./demo/p0c/run_demo.sh --mode replay
```

The qualified core-first candidate produced 269 passing tests and compiled 203
core Python files under Python 3.11.18 in an isolated validation environment. The offline
rehearsal reported zero Slurm submission attempts and zero Kubernetes
mutations. A fresh live run remains outside the public validation claim.

## 15. Limitations

CORA does not implement transparent live Pod movement, process-state transfer,
RAM/register migration, checkpoint continuation or universal platform support.
Target scheduler behavior, storage, runtime, artifacts, identity and policy
remain site-specific. P0-A and P0-B are not promoted to full live validation.

## 16. Technical references

- [CORA architecture](../architecture.md)
- [Governance and authorization](../governance.md)
- [Artifact adaptation](../artifact_adaptation.md)
- [Slurm execution](../slurm_execution.md)
- [Result verification](../result_verification.md)
- [P0 support matrix](../publication/P0_SUPPORT_MATRIX.md)
- [Reproducibility boundary](../reproducibility.md)
- [Interactive P0-C evidence](../evidence/p0c/comparison/index.html)

