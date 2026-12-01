# MN5/Slurm Provider Boundary

## Purpose and boundary

`MN5SlurmProvider` is CORA's deterministic target-provider boundary. It
accepts typed CORA plans and exposes target-native capability observations,
provider-plan validation, and deterministic Slurm rendering. CORA-05A does
not stage artifacts, convert containers, submit jobs, launch workloads, or
collect results.

The provider does not migrate Kubernetes Pods. It realizes resolved workload
semantics as a future target-native HPC execution plan.

## Controlled transport

The transport accepts only provider-owned, structured argument vectors. It
uses `subprocess.run(..., shell=False)` and a read-only command allowlist.
The allowlist covers bounded identity, Slurm version/configuration, runtime
version, and filesystem-observation probes. `sbatch --test-only` is a distinct
optional dry-validation command; a real `sbatch` command is never authorized
by CORA-05A.

No agent receives SSH, shell, `sbatch`, `srun`, or cancellation authority.
The endpoint is taken from explicit operator configuration (`CORA_MN5_HOST`)
and is never guessed. The initial gate had no endpoint; the continuation
recheck may perform only the bounded read-only probes when the operator
supplies one.

## Capability provenance

The declared profile remains separate from live evidence. Capability facts may
be marked `DECLARED_BY_OPERATOR`, `LIVE_READ_ONLY_VERIFIED`,
`LIVE_DRY_VALIDATED`, `UNVERIFIED`, or `CONFLICTING`. Unknown facts remain
unknown; they are not converted into support claims. A missing endpoint
therefore produces a blocked validation report and an unverified reconciled
passport.

## Artifact materialization planning

`ArtifactMaterializationPlan` is an immutable, non-mutating plan. It records
the source reference, digest, action, target reference, preconditions, and
integrity status. The generic planner can represent `STAGE_PRIVATE`,
`CONVERT_CONTAINER`, `FETCH_PUBLIC`, and other CORA actions without executing
them. Source container bytes, target staging roots, and target runtime support
must be resolved before an action can be marked ready.

Public reproducibility is not treated as byte availability. A source-local
path is not rewritten into a target path, and Kubernetes storage references
are not assumed to be present on HPC.

## Provider execution plan

`ProviderExecutionPlan` keeps scheduler allocation and application-level
coordinated ranks distinct. It records nodes, tasks, tasks-per-node, CPU and
memory baselines, runtime, artifact references, rendezvous semantics, and
configuration references. Account, partition, QOS, staging root, runtime,
and image values remain unresolved when the provider cannot verify them.

The Round-2 cross-node one-rank-per-node arrangement is an explicit
experimental placement policy, not a semantic requirement. Rank count and
`MASTER_PORT` are plan values, not CORA-wide constants.

## Slurm rendering

The renderer emits deterministic provider-native script text only after a
validated complete provider plan is supplied. Rank identity is derived from
Slurm allocation metadata:

```text
WORLD_SIZE <- SLURM_NTASKS
RANK       <- SLURM_PROCID
LOCAL_RANK <- SLURM_LOCALID
```

The rendezvous address is derived from the first allocated hostname. The
runtime executable and image reference are plan fields; the provider does not
assume `singularity` versus `apptainer` without capability evidence.

Rendered scripts are statically checked for unresolved placeholders, source
Kubernetes paths, Pod/service references, and secret material. Rendering is
not submission.

## Approval and action boundaries

The CORA-04 advisory approval is historical and is not valid for any future
materialized execution blueprint. If CORA-05 later resolves artifacts,
live-verifies capabilities, or changes execution mode/provider realization,
the blueprint hash changes and a new human approval is required.

Action authorization is separate from human approval. Staging and submission
require an exact approved `EXECUTION` blueprint plus their respective
technical prerequisites. CORA-05A returns blocked action authorization and
never performs those actions.

## CORA-05B action boundary

CORA-05B adds typed, provider-owned actions for target-directory creation,
exact-file SCP transfer, remote SHA-256 verification, validated Singularity
conversion, exact script staging, one-time `sbatch` submission, Slurm status
observation, and result collection. Each action receives a separate
fail-closed authorization result bound to the exact approved blueprint hash.

The mutation transport accepts only structured allowlisted vectors. It uses
`shell=False`; it does not accept shell strings, wildcards, arbitrary remote
commands, or agent-provided arguments. The transfer transport is separate from
the control transport and transfers only explicitly named files.

Conversion syntax is discovered with a read-only Singularity help query before
the single conversion attempt. Conversion failure and scheduler rejection are
terminal CORA-05B outcomes; there is no automatic retry, resubmission, or
adaptive plan mutation. Derived SIF and result hashes are execution/provenance
artifacts and never alter the approved blueprint hash.

## Historical target-validation boundary

The webinar implementation included bounded read-only provider checks and a
later governed P0-C execution. Those checks were site-specific and depended on
operator-supplied identity, scheduler, filesystem, and container-runtime
configuration. They are not replayable from this candidate and are not
represented here as live capability guarantees.

The retained provider code still models the complete boundary: declared versus
live capability provenance, source-artifact inspection, OCI-to-SIF planning,
CPU-derived memory policies, deterministic Slurm rendering, separate human
approval, typed action authorization, and fail-closed execution/result
verification. A real deployment must repeat those checks for its own target.

## MN5 CPU-derived memory policy

Resource intent and target scheduler syntax are distinct. The P0-C source
baseline is approximately 6 GiB per rank, while the operator-declared MN5
site policy allocates 2 GB per requested CPU core. For the experimental
two-node, one-rank-per-node realization, four CPUs per rank therefore provide
8 GB nominal memory per rank and 16 GB in aggregate. The MN5 provider records
this as `CPU_DERIVED` memory policy and omits an explicit `--mem` directive.

This is an MN5 target policy, not a universal CORA or Slurm rule. Generic
explicit-memory plans remain supported; a provider translates source resource
intent through its target capability policy before rendering scheduler syntax.
The previous explicit `--mem=6G` plan was rejected by MN5 before job creation,
so the CPU-derived replan requires a new blueprint hash and fresh human
approval. Existing OCI/SIF materialization may be reused after read-only
integrity verification without changing the source artifact.

## Container artifact versus launch-semantics portability

An OCI-to-SIF byte conversion does not, by itself, prove that an explicit
`singularity exec` invocation reproduces the image's launch contract. The
image metadata may define a working directory, entrypoint, command, and
environment that are not automatically restored when CORA supplies an
explicit command.

`ContainerLaunchContract` records the minimal generic launch metadata needed
for deterministic reproduction: working directory, executable, arguments,
environment, module search path, and provenance. The MN5 renderer uses the
validated Singularity working-directory option (`--pwd`) rather than a shell
`cd` or an unrestricted command string.

The R3 diagnosis demonstrated this distinction on the existing P0-C SIF:
the OCI declared `WorkingDir=/opt/cora` and contained `/opt/cora/app`, while
the previous launch started in `<HPC_OPERATOR_HOME>` and `find_spec("app")`
returned no module. A fixed non-training probe with `--pwd /opt/cora`
resolved `/opt/cora/app/__init__.py`. The corrected launch changes only this
launch-contract detail; candidate, resources, memory policy, artifacts, and
scientific workload semantics remain unchanged. It still requires a new
blueprint hash and explicit human approval.

## Distributed environment contract

R4 showed the next portability boundary: both Slurm tasks reached
`python -m app.train`, but `--containall` did not expose the exported task
environment and the application failed on `RANK`. Container filesystem
portability and distributed launch-environment portability are separate
properties.

`DistributedEnvironmentContract` is a generic typed allowlist. It maps
logical distributed values to provider sources and records scope, target
name, propagation method, and task-context expansion. The MN5 R5 mapping is:

```text
RANK        <- SLURM_PROCID
LOCAL_RANK  <- SLURM_LOCALID
WORLD_SIZE  <- SLURM_NTASKS
MASTER_ADDR <- provider-derived first allocated hostname
MASTER_PORT <- blueprint-bound provider port
```

Singularity CE 4.1.5 exposes `--env` and `--env-file`. The provider retains
`--containall` and uses an explicit allowlist with a provider-owned per-task
`bash -c` wrapper. The wrapper expands Slurm task variables inside each
`srun` task context, then supplies the resulting values to Singularity. This
avoids expanding `SLURM_PROCID` prematurely in the batch shell and does not
expose the entire host environment.

The three CORA translation layers are therefore:

```text
resource intent       -> MN5 CPU-derived memory policy
OCI working directory -> Singularity --pwd /opt/cora
Slurm task metadata   -> explicit contained-process --env values
```

The R5 environment probe is non-training and does not initialize Gloo. A
new execution blueprint and human approval are required because environment
propagation is part of the executable launch contract.

## Writable output data plane

R6 demonstrated a fourth portability boundary. The application successfully
initialized its distributed runtime and reached `app.train`, but its default
scientific output namespace `/outputs` was inside the immutable SIF filesystem
under `--containall`. Both ranks consequently failed with `OSError: [Errno
30] Read-only file system` when writing their rank summaries.

`WritablePathContract` keeps the image filesystem and mutable result data
separate. It records the container path, execution-scoped host path, access
mode, purpose, required status, and scope. The MN5 realization uses a narrow
explicit bind:

```text
/gpfs/scratch/project/cora/executions/<execution-lineage>/output
    -> /outputs:rw
```

The provider preserves `--containall` and `/opt/cora`; it does not make the
SIF writable, expose the whole scratch filesystem, or bind a user's home. A
disposable provider-owned probe verifies that a fixed file written at
`/outputs` is visible on the host with matching content/hash while the
working-directory, application-module, and explicit distributed-environment
probes remain valid. Production output-directory creation, if needed, is a
future approved execution action.

The four CORA target translations now demonstrated are:

```text
resource intent       -> MN5 CPU-derived memory policy
OCI working directory -> Singularity --pwd /opt/cora
Slurm task metadata   -> explicit contained-process --env values
application /outputs  -> narrow writable GPFS --bind host:/outputs:rw
```

Container image portability does not imply writable-path portability. The R7
bind correction is therefore part of a new execution blueprint and requires
fresh human approval; it does not authorize submission by itself.

## Verification-evidence portability

R8 completed the scientific workload successfully at the scheduler and
application levels, but the frozen P0-C verifier rejected the result because
its rank-topology check required Kubernetes-style `pod_name` values ending in
the numeric rank. MN5 summaries contain the actual allocated worker
hostnames, such as `mn5-worker-a` and `mn5-worker-b`, so the scientific execution
was represented differently even though both ranks participated on distinct
workers.

This is a fifth portability layer:

```text
resource policy       -> target-native resource representation
container workdir     -> target-native working-directory option
distributed metadata  -> contained-process environment allowlist
writable data plane   -> target-native writable bind
scientific evidence   -> normalized RankTopologyEvidence
```

`RankTopologyEvidence` separates the scientific invariant from platform
syntax. It records world size, rank IDs, worker identities, rank-to-worker
mapping, unique counts, placement relation, coordination type, backend, and
evidence sources. Kubernetes and MN5 adapters normalize their native evidence
into this contract; the portable P0-C verifier then reuses every frozen
scientific check and replaces only the Kubernetes naming interpretation.

The original verifier and its R8 failure remain immutable historical evidence.
The portable verifier is explicitly versioned and must receive a separate
human verification-contract approval before the CORA-05B result is
recertified. Scientific invariant equivalence is not evidence-encoding
identity, and worker-name syntax is not a universal rank-topology rule.

## CORA-05B-R10 recertification

The approved verification-contract revision
`verification-contract-p0c-portable-topology-v2` recertifies the completed
R8 execution without rerunning the workload. The original frozen verifier
result remains `FAIL` because its Kubernetes-specific pod-name representation
is preserved as historical evidence. The approved portable verifier result is
`PASS` because normalized `RankTopologyEvidence` proves the same scientific
topology invariant from MN5 worker evidence.

The final CORA-05B portability stack is therefore:

```text
resource policy       -> MN5 CPU-derived memory policy
container workdir     -> Singularity --pwd /opt/cora
distributed metadata  -> explicit contained-process environment
writable data plane   -> narrow GPFS /outputs bind
verification evidence -> normalized platform-neutral topology evidence
```

R10 records the distinction between the original frozen result and the
approved V2 recertification; it does not rewrite either execution evidence or
the original verifier report. Recertification is governance-only and requires
no scheduler interaction or workload rerun.
