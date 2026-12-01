# Kubernetes Source Discovery and Semantic Analysis

## Boundary

CORA-01 is a read-only source-side boundary:

```text
Kubernetes API read/list calls
        ↓
sanitized source observations
        ↓
CloudWorkloadSnapshot
        ↓
discrete semantic evidence
        ↓
deterministic analysis
        ↓
WorkloadIR or unresolved findings
```

`KubernetesSourceAdapter` accepts a bounded namespace/kind/name or label
selector request. Its client abstraction contains only namespace, workload,
pod, service, and ConfigMap reads. The official Kubernetes client wrapper is
optional and has no mutation, shell, or command-execution path. Controller
kind is evidence, not a semantic conclusion: a Job is not automatically
independent and a StatefulSet is not automatically collective.

## Normalization

Kubernetes dictionaries are normalized into typed source facts and then into
the existing platform-neutral `CloudWorkloadSnapshot`. The snapshot retains
controller identity, templates, images, commands, arguments, selected
environment metadata, resource requests/limits, volume references, services,
placement facts, observed pod identities, node placement, ConfigMap digests,
bounded ConfigMap content, and object provenance.

Raw Kubernetes client objects are never persisted. Stable object digests omit
volatile fields such as `resourceVersion`, UID, generation, creation time,
and managed fields. Observation time remains a separate UTC snapshot field.

Secret values are never read. Literal environment values with sensitive names
are redacted, `secretKeyRef` and secret volume data are represented only as
opaque references, and no Secret API call is part of the source contract.
ConfigMap content is bounded by request size; larger values remain digest and
size metadata.

## Evidence model and conservative inference

Each semantic record contains a property, value, evidence source, reason,
discrete strength, optional confidence, and status. Strength is one of
`DIRECT`, `STRONG`, `SUPPORTING`, or `WEAK`; status is one of `OBSERVED`,
`INFERRED`, `UNRESOLVED`, or `CONFLICTING`.

Only direct or strong evidence resolves a semantic property. Supporting
evidence is useful context but is insufficient for safety-sensitive
conclusions. Weak or conflicting evidence remains unresolved. Absence of a
signal is not evidence that the opposite semantic is true.

Examples of generic collective evidence include an explicit world size,
rank identity, rendezvous endpoint, stable ordinal topology, coordinated
startup structure, and a distributed runtime/backend signal. A replica count
without those signals does not establish collective communication. A
world-size environment variable without rank and rendezvous evidence also
does not establish a rank topology.

The P0-C source fixture therefore strongly supports rank topology, dependent
execution, collective coordination, coordinated startup, non-independent
partitionability, and observed cardinality two. Synchronization, data
sampler, and model distribution remain unresolved when they are not visible
in Kubernetes source observations. A synthetic world-size-four source fixture
demonstrates that the rule is not a world-size-two special case.

For P0-B, two otherwise equivalent Job source configurations with different
bounded input counts provide source-only evidence for runtime-flexible item
cardinality. The analyzer does not hard-code 137 or 7 and does not infer item
independence merely from the Job controller. Independence remains unresolved
unless source/application evidence proves it.

## WorkloadIR policy

The analyzer derives summary classes only after resolving orthogonal
dimensions. It never dispatches on workload names, fixture IDs, image names,
or contract filenames. If all required IR dimensions meet the direct/strong
threshold, it constructs a generic `WorkloadIR`; otherwise
`SemanticAnalysisResult.workload_ir` is `None` and unresolved properties are
reported explicitly.

Thus:

```text
source observations → evidence → dimensions → optional WorkloadIR/class
```

not:

```text
fixture identity → semantic class
```

## Ground-truth evaluation separation

P0-D contracts are evaluation-only inputs. The semantic analyzer does not
import, load, or read them. `compare_to_ground_truth` accepts a separately
supplied mapping and emits dimension-by-dimension `MATCH`, `MISMATCH`,
`UNRESOLVED`, or `NOT_OBSERVABLE` results. Changing an evaluation contract
can change a comparison report but cannot change the inference result for a
source snapshot.

This keeps experimentally established ground truth separate from the
observational inference path and makes false confident conclusions more
serious than honest unresolved findings.

## Limitations

CORA-01 does not discover target capabilities, create mappings, stage
artifacts, produce blueprints, approve plans, submit jobs, execute workloads,
monitor runs, or perform agent reasoning. Live validation also requires an
operator-provided Kubernetes client configuration; the repository's offline
fixtures and tests remain authoritative when no live cluster configuration is
available.
