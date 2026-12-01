# Cloud–HPC Workload Adaptation Best Practices

## A MINERVA technical guide informed by CORA

**Scope:** This guide combines general engineering recommendations with
lessons from the CORA reference workflow. Sections marked **CORA-specific**
describe implemented concepts; the remaining guidance is general practice and
must be adapted to the target organization.

## 1. Start with the workload, not the platform

Before choosing cloud or HPC, record:

- application purpose and scientific success criteria;
- data inputs, outputs, residency and retention requirements;
- dependency and communication structure;
- parallelism, rank identity and ownership semantics;
- CPU, GPU, memory, storage and network needs;
- startup, queue, staging and teardown costs; and
- governance, security and reproducibility requirements.

A valid Kubernetes object is not a complete application specification. A
portable adaptation preserves operational meaning, not merely field names.

## 2. Characterize execution semantics

Use a semantic classification that can be checked against application evidence:

| Family | Questions | Typical target shape |
|---|---|---|
| Fixed-independent | Are partitions known and independently verifiable? | Indexed jobs, arrays or bounded workers |
| Dynamic-independent | How are items claimed, retried and recorded exactly once? | Queue/claim workers with ownership evidence |
| Static-collective | Which ranks coordinate, on what topology and protocol? | Stable rank group and coordinated allocation |

Do not infer collective behavior from a StatefulSet alone. Verify code,
environment, rendezvous, rank and output contracts.

## 3. Assess infrastructure capability and policy

A capability passport should distinguish:

- observed capability from declared configuration;
- technical capacity from policy eligibility;
- resource availability from queue/partition access;
- storage paths from data authorization; and
- runtime availability from artifact compatibility.

For European AI Factories and research infrastructures, document site-specific
identity, quota, account, partition, QoS, accelerator, network and data
governance assumptions. Do not generalize one site's policy to all sites.

## 4. Adapt resources and topology explicitly

Map source intent to target-native resources with a written rationale. Record
whether memory is requested directly or derived from CPU policy, how ranks map
to nodes, and which placement constraints are semantic requirements.

For coordinated training, verify:

- world size and rank identity;
- rendezvous address and port policy;
- one-rank-per-node or same-node policy;
- interconnect and backend compatibility;
- CPU/GPU and memory fit; and
- output ownership and collection order.

Feasibility is not optimality. A feasible candidate still needs human selection,
exact identity binding and authorization.

## 5. Treat containers and data as evidence-bearing artifacts

Use immutable references and independent hashes for images, model manifests,
datasets, scripts and output files. For OCI-to-SIF workflows:

1. verify the operator-controlled source archive;
2. record the conversion tool and inputs;
3. verify the resulting SIF digest;
4. stage only after explicit authorization;
5. verify the target-side identity; and
6. collect provenance with the result evidence.

Do not put credentials in container build arguments. Do not assume a model or
dataset license follows from the software license.

## 6. Kubernetes versus Slurm

| Concern | Kubernetes | Slurm/HPC |
|---|---|---|
| Execution unit | Pod/Job/StatefulSet | Allocation, job steps and tasks |
| Scheduling | Controller and scheduler placement | Queue, partition, account and QoS |
| Identity | Namespace, UID, Pod/rank | Job ID, allocation, node and task IDs |
| Resources | Requests, limits, devices | CPUs, memory, GPUs, walltime and nodes |
| Storage | Volumes, PVCs and object paths | Site filesystems, staging and permissions |
| Governance | RBAC and admission policy | Account/policy gates and operator approval |

Adaptation must reconcile these differences. It is not a claim of transparent
Pod or process migration.

## 7. Govern every material action

Use separate records for:

1. observation;
2. semantic interpretation;
3. candidate generation;
4. human selection;
5. immutable blueprint approval;
6. artifact preparation authorization;
7. staging authorization;
8. execution authorization;
9. submission and reconciliation; and
10. scientific verification and certification.

The action-local fact that a submission handler ran must not replace
authoritative scheduler evidence. A stale approval must not authorize a changed
blueprint.

## 8. Verify science independently

Minimum checks should cover:

- expected rank/task coverage;
- unique and bound output identity;
- completed training or computation steps;
- finite and plausible metrics;
- synchronization and collective invariants;
- artifact and dataset identity; and
- provenance linking results to the exact run and specification.

An exit code of zero, a copied screenshot or a scheduler `COMPLETED` state is
not, by itself, scientific validation.

## 9. Reproducibility and evidence lifecycle

Maintain three clearly labeled layers:

- **offline implementation evidence:** contracts, fixtures, tests and local
  rehearsals;
- **historical execution evidence:** preserved records from a named run; and
- **fresh target validation:** a new run with current configuration, artifact,
  approvals and independent verification.

Append-only report revisions should preserve failed intermediate checks and
identify the later authoritative revision. Never overwrite an earlier report to
make a narrative simpler.

## 10. Operational checklists

### Before planning

- [ ] Source snapshot is bounded and read-only.
- [ ] Application semantics are supported by evidence.
- [ ] Unknowns and contradictions are recorded.
- [ ] Source data and artifact obligations are identified.

### Before preparation or staging

- [ ] Candidate selection is explicit.
- [ ] Blueprint hash is recorded.
- [ ] Artifact path, size and digest are verified.
- [ ] Target identity and storage policy are approved.
- [ ] Preparation/staging authorization is separate from execution approval.

### Before submission

- [ ] Script hash and readiness revision match.
- [ ] Account, partition, QoS, walltime and runtime are approved.
- [ ] Output directory policy is verified.
- [ ] Job identity and reconciliation plan are ready.
- [ ] The operator has acknowledged unresolved runtime risks.

### Before certification

- [ ] Scheduler terminal state and exit code are authoritative.
- [ ] Independent scheduler observations agree or documented fallback applies.
- [ ] Rank topology and output ownership are verified.
- [ ] Scientific outputs and hashes are complete.
- [ ] All six certification criteria are evaluated.

## 11. Common failure modes

| Failure | Why it matters | Correct response |
|---|---|---|
| Copying Kubernetes syntax into Slurm | Syntax does not preserve semantics | Reconstruct a target-native plan |
| Treating declared profile as observed capability | Site policy and runtime may differ | Run bounded, approved checks |
| Confusing request and allocation fields | Requested and allocated nodes differ | Parse exact keys and retain raw evidence |
| Reusing an approval after mutation | Identity binding is broken | Create a new specification and approval |
| Treating scheduler success as scientific proof | The application may be wrong | Run independent output verification |
| Bundling private paths or credentials | Publication can disclose operational access | Sanitize and obtain owner clearance |
| Claiming universal portability | Target policy and runtime vary | State site-specific limitations |

## 12. Lessons from the CORA P0-C demonstration

The historical P0-C workload completed on Slurm, passed scientific verification
and achieved final CORA certification in a later append-only report. An earlier
report failed because an unbounded scheduler parser matched `ReqNodeList` as
`NodeList`. Exact-key parsing and fail-closed mismatch detection are therefore
part of the implementation lesson.

The public candidate reproduces the defect offline, validates the corrected
parser, and certifies the corrected offline replay. It does not claim a fresh
live run or bundled remote reproducibility.

## 13. Guidance for European AI Factories and research infrastructures

For a new site, begin with a small, auditable reference workload and establish:

- identity and access ownership;
- resource and queue policy;
- container/runtime support;
- data movement and residency rules;
- result provenance and retention;
- security and attribution responsibilities; and
- a reproducible verification contract.

Prefer explicit capability and policy passports over assumptions. Design the
workflow so that a site can reject a candidate safely without creating partial
or ambiguous execution evidence.

## 14. CORA-specific versus general guidance

| Topic | CORA-specific implementation | General recommendation |
|---|---|---|
| Evidence-backed planning | Typed source, semantic, capability and provider contracts | Keep decision inputs inspectable and versioned |
| Governance | Separate selection, approval and action authorization | Require human accountability for material actions |
| Provider adaptation | MN5/Slurm boundary with exact scheduler parsing | Encapsulate site-native execution semantics |
| Verification | P0-C rank/output/synchronization checks and six criteria | Verify application results independently of infrastructure status |
| Portability | Shared pipeline with workload-family adapters | State tested scope and avoid universal claims |

