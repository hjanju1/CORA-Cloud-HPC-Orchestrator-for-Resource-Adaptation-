# Cloud–HPC Workload Adaptation Best Practices

## A practical MINERVA guide informed by CORA v0.1.0

**Audience:** researchers, platform engineers, HPC operators, and reviewers
who need to move a workload from a cloud-native source environment toward an
HPC target while preserving scientific meaning, provenance, and human control.

**Status:** expanded release guide synchronized with the public CORA core
candidate. CORA-specific statements describe the implementation and evidence
available in this repository. General recommendations must be adapted to the
target organization.

## How to use this guide

Read Sections 1–8 before choosing a target. Read Sections 9–13 before creating
an artifact, moving data, or requesting execution. Sections 15–18 are the
workload case studies. The exact operator procedure is the recovered [P0-C
webinar runbook](../../demo/p0c/runbook/WEBINAR_RUNBOOK.md), and the actual
configuration variables are in [the CORA configuration reference](../configuration.md).

This guide has three evidence labels:

- **Offline implementation:** code, contracts, fixtures, and regression tests
  executed without a cluster or remote HPC target.
- **Historical execution:** a preserved result from a named earlier run. It is
  evidence about that run, not a credential, approval, or reusable artifact.
- **Fresh site validation:** a new run with current identities, artifacts,
  approvals, scheduler evidence, and independent scientific verification.

The public core release has substantial offline implementation evidence and a
historically certified P0-C reference path. It does not claim that a compatible
container alone reproduces P0-C, that the public candidate has a fresh MN5
execution, or that a generic Kubernetes cluster is an HPC integration test.

## 1. Start with the scientific workload

The first practical mistake in Cloud–HPC adaptation is to start with a target
object: a Kubernetes `Job`, a StatefulSet, an `sbatch` template, or a container
image. Those are execution mechanisms. Begin with the work that must be done
and the observation that will prove it was done correctly.

### 1.1 Write a workload card

For each workload, record the following before selecting infrastructure:

| Question | What to write down | Why it matters |
|---|---|---|
| What is the scientific task? | Inputs, transformation/model, outputs, and success metric | Prevents infrastructure status from becoming a substitute for scientific success |
| How is work decomposed? | Fixed partitions, dynamically claimed items, or coordinated ranks | Determines whether arrays, workers, or one shared allocation are meaningful |
| What must be shared? | Parameters, gradients, barriers, rendezvous, files, or nothing | Identifies communication and topology requirements |
| What identifies a unit? | Partition ID, item ID, rank, dataset revision, or output key | Makes ownership and result verification possible |
| What is the completion rule? | Expected coverage, steps, convergence, synchronization, or artifact set | Gives the verifier an independently checkable predicate |
| What can fail? | Retry, partial result, stale claim, rank loss, corrupt artifact, timeout | Shapes recovery and prevents unsafe automatic retries |
| What is governed? | Data, model, image, account, destination, walltime, and human approvals | Separates technical feasibility from permission to act |

Do not fill an unknown field with a plausible default. In CORA, unresolved or
contradictory semantics remain a planning blocker. A declared resource profile
is not observed capacity; a replica count is not proof of independent work; and
a process exit code is not scientific validation.

### 1.2 Classify execution semantics

CORA's reference semantic families are:

| Family | Meaning | Useful target shapes | Evidence to require |
|---|---|---|---|
| `FIXED_INDEPENDENT` | A known set of independent partitions can be processed separately | Indexed jobs, bounded workers, arrays, or grouped tasks | Partition list, ownership, exact-once or retry rule, output coverage |
| `DYNAMIC_INDEPENDENT` | Items are discovered or claimed at runtime and remain independent | Queue/claim workers, dynamic worker pools, batched consumers | Claim identity, lease/retry semantics, duplicate handling, result key |
| `STATIC_COLLECTIVE` | A stable group of ranks must coordinate during the computation | One allocation with coordinated tasks and a communication backend | Rank/world-size contract, rendezvous, backend, synchronized outputs |

The classification is not a workload-name shortcut. It is a conclusion from
source observation, application contracts, and semantic evidence. A StatefulSet
may host a collective workload, but the object shape alone cannot prove
collective behavior.

## 2. Choose workload cases deliberately

The CORA cases were chosen because they exercise different adaptation problems:

| Case | Why it was chosen | Cloud-to-HPC adaptation question | Verified public result |
|---|---|---|---|
| P0-A — MS MARCO / MiniLM | Fixed independent partitions make partitioning and ownership visible | Can fixed cloud work be represented as bounded target-native units? | Offline observation/planning support; no scientific target certificate |
| P0-B — LLM batch inference | Dynamic independent work exposes runtime cardinality and claim semantics | Can dynamic ownership survive a target with different worker and queue primitives? | Offline semantic/planning evidence; executable environment deferred; no live result |
| P0-C — distributed LLM training | Coordinated ranks expose topology, artifact, scheduler, and scientific verification gates | Can one collective cloud workload become a governed Slurm allocation without losing meaning? | Historical two-rank run completed with scheduler `0:0`, synchronization checks, artifact hashes, and later CORA certification; no fresh public-candidate live run |

These are not three interchangeable demos. P0-A and P0-B must not inherit
P0-C approvals, artifacts, run IDs, or scientific results. The historical P0-C
result is retained as evidence about the named run; the public core release
retains contracts and verifiers but intentionally omits the vulnerable or
third-party-heavy executable P0-B/P0-C environments.

## 3. Prepare the cloud-side infrastructure

The cloud side supplies the source facts. It is not automatically the source of
truth for target capacity or policy.

### 3.1 Select a bounded Kubernetes observation scope

Use a dedicated namespace and a short-lived read-only identity. Confirm the
context and cluster identity before querying the workload. The minimum useful
source snapshot normally includes:

- namespace, controller kind/name/UID, generation, and desired/observed counts;
- Pod names/UIDs, owner references, phase, readiness, node placement, and
  declared rank or worker identity;
- Services and rendezvous fields when coordination is involved;
- ConfigMaps or other public contract objects needed to interpret the run;
- resource requests/limits, volumes, image references, and relevant environment
  hints; and
- the source revision, dataset contract, model manifest, and output contract.

Do not query Secrets or print raw kubeconfig credentials as part of ordinary
workload characterization. If a source fact is not available to the bounded
observer, record it as unknown rather than widening access casually.

### 3.2 Use the beginner path for a first local lab

For a new researcher, [Kubernetes setup](../kubernetes_setup.md) explains
existing-cluster access, kind-based local learning clusters, kubeconfig,
contexts, TLS/authentication, read-only RBAC, and inspection commands. The
public starter workload under `examples/starter_deterministic/` is deliberately
small: a pinned-safe learning image, synthetic three-line input, deterministic
hash output, and a verifier using only the Python standard library.

The starter workload answers “can this operator deploy and verify a bounded
Kubernetes Job?” It does not answer “has CORA converted and run the historical
P0-C scientific application on HPC?” Run it only in an isolated learning
namespace, and report a CORA observation as genuine only when the actual CORA
observation command has been run against the actual objects.

### 3.3 Record source evidence

A good source record explains how each conclusion was obtained:

```text
source object → bounded field → normalized fact → semantic consequence
```

For example, a two-replica StatefulSet is an observation of two desired
replicas. It becomes a two-rank collective requirement only when application
evidence confirms rank identity, rendezvous, communication backend, and
synchronized completion. Keep those claims separate in the report.

## 4. Prepare the HPC infrastructure

HPC preparation is a joint technical and administrative task. A site may have
the physical capacity but not the account, partition, QoS, runtime, filesystem,
network policy, or data authorization needed for a specific run.

### 4.1 Minimum target questions

Ask the target administrator to confirm, in writing or an approved ticket:

1. Which control/login host and transfer host are approved?
2. Which operator and transfer identities may be used?
3. Which account/project, partition, QoS, node type, walltime, CPU/GPU and
   memory limits apply?
4. Which container runtime and exact version are supported on compute nodes?
5. Where may an artifact be staged, who owns it, and what mode is required?
6. Which filesystem and network paths are permitted for input and output?
7. Which scheduler fields are authoritative for allocation, completion, and
   exit status?
8. What monitoring, retention, and cancellation rules apply?

For the demonstrated MN5 provider, these facts are represented by the actual
`CORA_MN5_*` variables documented in [configuration](../configuration.md).
The names describe the implemented provider and are not a universal Slurm
profile. A generic Slurm queue being reachable does not prove that the MN5
predicates pass.

### 4.2 Separate declared and observed capability

Keep three states distinct:

- `DECLARED_BY_OPERATOR`: supplied in configuration or site documentation;
- `LIVE_READ_ONLY_VERIFIED`: observed by bounded provider checks; and
- `LIVE_DRY_VALIDATED`: the current generated scheduler request was accepted by
  a test-only validation such as `sbatch --test-only`.

None of these states alone means a job was scientifically successful. A target
profile with an account and partition is not an allocation. A test-only
scheduler response is not a submission. A completed job is not a verified
scientific result.

## 5. Understand scheduler-level and application-level parallelism

Cloud and HPC use overlapping words for different layers. Write the layers
explicitly in the plan.

### 5.1 Application level

Application-level parallelism describes what the program does: partition IDs,
workers, ranks, threads, data batches, collectives, barriers, and ownership.
It determines scientific semantics and the verifier's expected evidence.

### 5.2 Scheduler level

Scheduler-level parallelism describes what the target allocates: nodes, tasks,
CPUs per task, GPUs, memory, walltime, job steps, and placement constraints.
It determines queue policy and resource consumption, but it does not invent
application semantics.

### 5.3 The mapping must be explicit

For P0-C, the historical contract maps two coordinated application ranks to a
single shared Slurm allocation with two tasks and four CPUs per task, using
Gloo/CPU semantics. The mapping is not “two Pods become two jobs.” It is a
target-native coordinated allocation with a stable rank topology and one
governed submission.

For P0-A, fixed partitions may map to independent scheduler units, but the
number of partitions is not automatically the number of nodes. For P0-B,
dynamic claims need an ownership and retry implementation; submitting one task
per observed fixture item would be a category error if runtime cardinality is
not fixed.

## 6. Map resources and topology

Create a resource table before generating a target script:

| Source intent | Target field | Evidence or decision needed |
|---|---|---|
| Number of coordinated ranks | Tasks/ranks and rank placement | Application contract and backend |
| CPU per rank | CPUs per task or equivalent | Benchmark, memory, and site policy |
| Accelerator type/count | Generic accelerator request | Model/runtime compatibility and quota |
| Memory | Per-task/per-node memory | Peak working set plus safety margin |
| Communication | Network/backend/topology | Gloo/NCCL/MPI and target support |
| Startup budget | Walltime and queue choice | Current site review, not historical guess |
| Data locality | Mount, filesystem, or transfer path | Data authorization and path ownership |
| Output ownership | Directory owner/mode and manifest | Result collection and security policy |

### 6.1 Check feasibility before optimality

First ask whether a candidate satisfies every hard predicate. Only then compare
cost, queue time, throughput, or energy. A candidate that is cheaper but
changes rank coordination is not an optimization; it is a different workload.

### 6.2 Record allocation-time guards

Some facts can only be confirmed by the scheduler at allocation time. Keep
those as explicit guards in readiness. Do not silently convert them into a
pass because the site documentation looks plausible. The operator should know
which facts are already verified and which will be checked by the generated
runtime guard.

## 7. Convert containers without losing identity

Cloud images and HPC runtimes have different assumptions. A conversion plan
must describe the actual bytes and the runtime contract.

### 7.1 Required artifact evidence

Before conversion, retain:

- immutable OCI archive or registry reference and SHA-256 digest;
- OCI inspection evidence including manifest/config identity;
- source code revision and source contract;
- model manifest and model identity;
- dataset contract and dataset revision/identity;
- conversion tool name/version and command policy; and
- destination format, runtime version, and target platform constraints.

After conversion, record the SIF digest, file metadata, inspection result, and
the relationship to the exact source archive. A new archive or changed model
manifest requires a new plan and new approval.

### 7.2 Do not use a compatible container as a shortcut

The public P0-C interface requires source contracts, semantic revision, model
manifest, OCI inspection evidence, artifact binding, and independent hash
verification. The actual public release does not include the historical
application environment. The external bundle procedure in
[p0c_external_bundle.md](../p0c_external_bundle.md) supplies a narrow,
fail-closed interface for a site-approved bundle; it cannot fabricate evidence
or bypass readiness.

### 7.3 Avoid dependency and credential leakage

Do not publish model bytes, private datasets, credentials, private registry
URLs, private hostnames, or institutional storage paths. Do not put credentials
in Docker build arguments or bake them into an image. Keep the populated
`.cora-operator.env` ignored and use public-safe placeholders in examples.

## 8. Stage data and artifacts deliberately

Data movement is an action with provenance, not a side effect of “running the
job.” Define a source, destination, identity, authorization, hash, and result
for each transfer.

### 8.1 Staging sequence

1. Resolve the approved source archive and contracts.
2. Verify local bytes and record the hash.
3. Prepare or convert locally under the preparation authorization.
4. Verify the target artifact before transfer.
5. Run remote read-only staging preflight.
6. Request and separately authorize the exact transfer destination.
7. Transfer only the declared artifact.
8. Re-verify target hash, owner, mode, path, and runtime compatibility.
9. Record a manifest that links source, conversion, transfer, and execution.

The same principle applies to data and output directories. A path that is
writable is not necessarily approved; a path that exists is not necessarily
empty, private, owned by the operator, or safe to recover.

### 8.2 Data residency and retention

Document where data starts, where it is copied, who may read it, how long it
remains, and how deletion is authorized. Treat temporary staging and failed
output recovery as part of the retention plan. Do not use broad cleanup commands
when a run-specific path can be handled explicitly.

## 9. Govern material actions

The useful governance pattern is a chain of narrow, inspectable records:

```text
observation → semantic interpretation → candidates → human selection
→ blueprint review → preparation authorization → staging authorization
→ final readiness → execution authorization → submission
→ scheduler reconciliation → scientific verification → certification
```

Each material action should bind the run ID, the relevant input/specification
hashes, the actor, the reason, the scope, and the resulting evidence. A later
change to the source contract, artifact, target, resource mapping, or output
path invalidates an earlier approval.

### 9.1 Human approval is not a shell flag

`--decision APPROVED --authorized-by ...` records a decision supplied by a
human. It must not be hard-coded into a reusable script. The public webinar
runner prints these commands but does not execute them. The operator must
inspect fresh evidence before entering each approval.

### 9.2 Provider boundaries

Use provider functions that accept typed, validated inputs and return bounded
evidence. Do not add a generic “run arbitrary command on the target” escape
hatch. For the MN5 flow, direct `sbatch`, unbounded shell commands, automatic
tunnels, and broad remote cleanup are outside the governed path.

## 10. Monitor execution and reconcile truth

Monitoring has two questions:

1. What did the provider report about the job?
2. What did the application prove about its work?

Collect scheduler state, job ID, allocation, exit status, task/rank evidence,
output manifest, and application result records. Use the job ID returned by the
current submission; never invent or reuse a historical ID. If a submission
response is ambiguous, preserve the attempt and resolve it with the scheduler
before considering a retry.

For P0-C, inspect the generated specification and Slurm script before the
submission, run the scheduler test-only check, then monitor the submitted job.
Do not interpret `COMPLETED` as proof that all ranks synchronized or that the
scientific output is valid.

## 11. Verify science independently

Verification should be possible from result evidence, not from operator belief.
At minimum check:

- expected worker/rank/item coverage;
- unique output identity and ownership;
- completed steps or expected item count;
- finite, plausible metrics and no silent NaN/Inf;
- collective synchronization and parameter/gradient invariants where relevant;
- exact artifact, model, dataset, and source identities; and
- lineage from source snapshot through plan, job, result, and report.

For the historical P0-C result, the preserved summary reports two ranks,
world-size 2, Gloo, 12/12 steps, synchronization checks, pinned identities,
per-file artifact hashes, scheduler `COMPLETED` with exit `0:0`, and later
final CORA certification. That is a historical result. The public candidate
does not contain the private bytes needed to recompute it as a new target run.

## 12. Troubleshoot by plane

| Symptom | Likely plane | What to inspect | Correct response |
|---|---|---|---|
| Wrong namespace or cluster | Observation/identity | Context, API endpoint, expected cluster, namespace | Stop; correct kubeconfig or approved tunnel; never disable TLS |
| RBAC denied | Observation | Specific read-only verb/resource | Request minimum read-only permission; do not broaden to admin |
| Replica count conflicts with semantics | Semantics | Application source, rank/worker contract, rendezvous | Mark unresolved; do not force a candidate |
| No feasible target candidate | Planning | Capability passport, partitioning, account/queue policy | Resolve facts or choose another target; do not weaken the contract |
| Artifact hash mismatch | Artifact | Source archive, inspection JSON, conversion output | Stop and rebuild the approved artifact; never edit evidence hashes |
| Staging destination unsafe | Transfer | Owner, mode, emptiness, symlink, approved root | Stop; request a fresh isolated path or conditional recovery |
| Scheduler rejects test-only plan | Provider | Account, partition, QoS, resource shape, runtime module | Obtain current site review and regenerate the plan |
| Job completes but scientific check fails | Verification | Rank identity, outputs, metrics, artifact lineage | Do not certify; preserve failure and investigate application evidence |
| Report claims more than evidence | Reporting | Evidence revision and provenance labels | Rewrite the claim boundary, not the underlying evidence |

The historical P0-C report preserves an instructive parser failure: an
unbounded scheduler parser matched `ReqNodeList` as `NodeList`. Exact-key
parsing and fail-closed contradiction detection are therefore scientific
reliability practices, not cosmetic implementation details.

## 13. Reproducibility and evidence lifecycle

Keep the following layers in every release or paper supplement:

1. source and semantic contracts;
2. target capability and policy observations;
3. artifact manifests and independent hashes;
4. plan, approval, and action records;
5. scheduler and application results;
6. independent verification; and
7. report/certification revision history.

Preserve failed intermediate checks. A later append-only certified revision may
supersede an earlier report for interpretation, but it must not erase the
earlier failure. This is how the P0-C `r001` parser failure and later `r002`
certification remain understandable.

For a fresh reproduction, create a new run ID, use current identities and
paths, record the exact source and target revisions, obtain fresh approvals,
and re-run artifact and scientific verification. Never reuse historical
approval records, staging paths, private job IDs, or missing hashes.

## 14. Operational checklists

### Workload characterization

- [ ] Scientific task, inputs, outputs, and success criteria are written.
- [ ] Dependency and coordination family is supported by application evidence.
- [ ] Ownership, retry, rank, and completion semantics are explicit.
- [ ] Unknown or contradictory facts are recorded as blockers.

### Cloud preparation

- [ ] A dedicated namespace and read-only identity are selected.
- [ ] Context, cluster, API TLS, and namespace are confirmed.
- [ ] Controller, Pods, Services, ConfigMaps, resources, and UIDs are recorded.
- [ ] Secrets and private data are not printed or copied into evidence.
- [ ] A local starter workload is labeled as a learning test, not P0-C proof.

### HPC preparation

- [ ] Control and transfer endpoints are separately approved.
- [ ] Operator, account, partition, QoS, runtime, and staging root are current.
- [ ] Declared capability is distinguished from read-only observation.
- [ ] Walltime and any hold policy have a human reviewer and reason.
- [ ] Data residency, filesystem ownership, and retention are understood.

### Artifact and staging

- [ ] Source archive, source revision, model, dataset, and OCI evidence are bound.
- [ ] Conversion tool/version and output digest are recorded.
- [ ] Staging preflight is read-only and the destination is isolated.
- [ ] Transfer authorization names the exact artifact and destination.
- [ ] Target hash, owner, mode, path, and runtime are independently verified.

### Before submission

- [ ] Candidate selection and blueprint hash are fresh.
- [ ] Final plan and generated script match the reviewed resources/topology.
- [ ] Scheduler test-only validation passed for the current specification.
- [ ] Output directory is prepared and independently checked.
- [ ] Final readiness has no unexplained blocker.
- [ ] A human authorizer has reviewed the complete packet.

### After execution

- [ ] The returned job ID is recorded and reconciled with the scheduler.
- [ ] Terminal state and exit code come from authoritative scheduler evidence.
- [ ] Outputs are present, owned correctly, and hash-bound.
- [ ] Application-level scientific verification passes independently.
- [ ] Report labels offline, historical, and fresh evidence correctly.
- [ ] Certification is private/internal unless publication approval exists.

## 15. Case study P0-A — fixed-independent MS MARCO / MiniLM

### Why it was chosen

P0-A is a useful first semantic case because independent partitions are easy to
describe but easy to over-map. The frozen experiment contains 32 logical
partitions and 3,125 passages per partition. The important semantic fact is
independence; the number 32 is fixture metadata, not a universal requirement
for 32 scheduler units.

### Cloud-side shape

The source record identifies a bounded partition set, a model/input contract,
and independently attributable outputs. A Kubernetes realization could use
indexed Jobs or a bounded worker pool, but the observation must still establish
partition identity, input revision, output key, and completion coverage.

### HPC adaptation

The target plan can choose arrays, grouped tasks, or a small number of workers
based on queue policy and data locality. The mapping should state whether a
worker processes one partition or a group, how a failed partition is retried,
and how duplicate output is prevented. It should not create a collective
allocation merely because the source used a multi-replica controller.

### Verified result boundary

The public support matrix records offline interface, observation, partitioning,
and planning support only. No scientific target completion certificate is
claimed for P0-A. A future result must include actual output coverage, model
and dataset identities, metrics, and independent verification; a planned 32-way
mapping is not that result.

## 16. Case study P0-B — dynamic-independent LLM batch inference

### Why it was chosen

P0-B tests a different failure mode: runtime cardinality is dynamic. The
observed 137-item and 7-item runs are fixture instances, not an intrinsic
constant. A design that blindly creates one scheduler unit per observed item
may be wrong when the input queue, claim lease, retry behavior, or batch size
changes.

### Cloud-side shape

The application-semantic contract must identify the item key, claim/lease
operation, retry behavior, exactly-once or duplicate-tolerant rule, model
identity, and result key. A Kubernetes worker pool can scale independently,
but Pod count does not prove item ownership or complete result coverage.

### HPC adaptation

An HPC design may use a bounded worker pool, job array, or grouped task that
pulls a queue from approved storage. The plan must preserve dynamic ownership
and make queue access, batching, retries, and output ordering explicit. It
should not turn dynamic work into a fixed partition count without a contract
that explains the change.

### Verified result boundary

The public candidate retains offline classification, application-semantic
evidence, dynamic orchestration concepts, and generic planning evidence. The
executable P0-B application/container environment is deferred because its
third-party dependency stack requires separate security remediation and genuine
local qualification. Therefore no fresh P0-B scientific or target-execution
result is claimed. The correct release statement is “offline
semantic/planning support,” not “batch inference validated on HPC.”

## 17. Case study P0-C — coordinated distributed LLM training

### Why it was chosen

P0-C exercises the complete Cloud→HPC boundary: source observation, semantic
coordination, one shared target allocation, OCI-to-SIF adaptation, governed
staging, scheduler validation, submission, monitoring, output integrity, and
scientific verification.

### Cloud-side contract

The historical source contract describes a static collective with two ranks,
dependent computation, Gloo communication, a stable rendezvous/topology, and
synchronized training. The Kubernetes observation establishes the source
controller and Pods; source/application evidence establishes what the ranks
mean. CORA's semantic result is not inferred from replica count alone.

### HPC mapping

The demonstrated target plan uses one shared allocation, one node, two Slurm
tasks, four CPUs per task, Gloo/CPU semantics, explicit runtime requirements,
and a reviewed walltime. This is scheduler-level realization of a coordinated
application, not two independent jobs. The target's account, partition, QoS,
runtime, filesystem, identity, and artifact paths must be freshly observed or
declared according to site policy.

### Artifact and governance path

The exact path is:

```text
source/model/dataset contract
→ OCI inspection and archive hash
→ preparation authorization
→ local conversion and verification
→ staging preflight
→ staging authorization and transfer
→ target hash verification
→ post-staging readiness and final plan
→ scheduler test-only validation
→ output preparation
→ final readiness and execution authorization
→ one governed submission
```

The public external bundle interface supplies the minimum source and artifact
inputs at an external absolute path. It intentionally does not carry approval
decisions, credentials, historical run directories, or fabricated results.

### Historical verified result

The preserved historical P0-C evidence reports two ranks completing 12/12
steps, world size 2, Gloo, gradient and parameter synchronization, pinned
identities, per-file artifact hashes, scheduler `COMPLETED` with exit `0:0`,
and final CORA certification in later append-only report `r002`. Earlier
report `r001` failed because `ReqNodeList` was incorrectly matched as
`NodeList`; both revisions remain preserved and the corrected parser is tested
offline.

### Public reproduction boundary

The public core release does not include the private application environment,
model bytes, raw cluster evidence, remote SIF, credentials, or institutional
paths. A site that wants a new P0-C run must prepare the approved external
bundle, configure current Kubernetes/MN5 values, run the exact human runbook,
and satisfy every scientific, integrity, authorization, and readiness
predicate. A compatible OCI image by itself is not sufficient. Until that is
done, the honest status is “historical certified reference; public candidate
offline validation; fresh live reproduction not established.”

## 18. CORA onboarding procedure

For a new researcher, the practical sequence is:

1. Read the README Getting Started links and choose the starter workload or the
   historical P0-C documentation path.
2. Prepare Python 3.11 and the hash-pinned environment; run the regression
   suite and offline rehearsal.
3. Configure an isolated Kubernetes learning cluster or obtain a read-only
   context from the administrator.
4. Deploy and independently verify the deterministic starter Job. Record that
   it is a local Kubernetes learning result.
5. Run the CORA `observe` command against that actual workload only if the
   current parser/interface supports the selected object contract; do not call
   the observation a full end-to-end CORA execution without an actual pass.
6. For P0-C, obtain a separately approved external bundle and current target
   profile. Follow the runbook's read-only identity and provider checks.
7. Rehearse the full command sequence with the safe runner before asking for
   any human approval.
8. Execute only the phases approved by the site and preserve every stop
   condition, failed attempt, and evidence revision.
9. Verify scientific outputs independently, then report whether the result is
   offline, historical, or fresh site validation.

This sequence keeps the beginner Kubernetes exercise useful without implying
that it validates the private P0-C scientific path.

## 19. Final release and publication checklist

- [ ] README links to Kubernetes setup, starter workload, installation,
  configuration, exact runbook, testing, scientific verification, and this
  expanded guide.
- [ ] Markdown, editable Word, and PDF versions of this guide are rebuilt from
  the same Markdown source.
- [ ] Public examples contain no credentials, private paths, or real hostnames.
- [ ] The external P0-C bundle is documented but not included.
- [ ] Historical evidence is preserved and labeled as historical.
- [ ] Offline tests, rehearsal, runner dry-run, CLI syntax, and documentation
  links have been run and recorded.
- [ ] Any fresh local Kubernetes test names the actual cluster/context and
  workload; if none was approved, the blocker is reported explicitly.
- [ ] No GitHub push, release creation, ownership transfer, or media
  publication is inferred from local preparation.

## 20. References

- [Kubernetes setup](../kubernetes_setup.md)
- [Installation](../installation.md)
- [Configuration](../configuration.md)
- [External P0-C bundle](../p0c_external_bundle.md)
- [Recovered P0-C webinar runbook](../../demo/p0c/runbook/WEBINAR_RUNBOOK.md)
- [P0 support matrix](../publication/P0_SUPPORT_MATRIX.md)
- [CORA result verification](../result_verification.md)
- [CORA reproducibility boundary](../reproducibility.md)
- [Interactive historical P0-C evidence](../evidence/p0c/comparison/index.html)
