# CORA User and Operator Guide

## Scope

This guide covers installation, safe local use and the governed operator
workflow implemented by the public candidate. Infrastructure-connected commands
require approved site configuration and explicit human authorization. The
offline path is the default starting point.

## 1. Requirements and installation

The package declares Python `>=3.11`.

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest -q
```

The base package requires Pydantic and PyYAML. The `test` extra adds pytest and
jsonschema. The optional Kubernetes client extra is:

```bash
python -m pip install -e '.[kubernetes]'
```

Installation does not download model weights, datasets, container archives or
cluster credentials.

## 2. Configuration boundary

Copy the example operator environment only into a local, ignored path after
site approval:

```bash
cp .cora-operator.env.example .cora-operator.env
```

Populate it with site-approved values for control/transfer identities,
staging roots, Slurm account/partition/QoS/walltime, runtime locations and any
operator-supplied artifact path. Never commit the populated file. The declared
MN5 profile is configuration, not proof of live capability.

## 3. Safe offline quick start

Run the deterministic local rehearsal first:

```bash
./demo/p0c/run_demo.sh --mode replay
```

Expected terminal markers are:

```text
DEMO_COMPLETE=OFFLINE_SIMULATED
REMOTE_WRITES_PERFORMED=NO
SLURM_SUBMISSION_ATTEMPTS=0
KUBERNETES_MUTATIONS=0
```

Inspect the safe guided live prefix without contacting infrastructure:

```bash
./demo/p0c/run_demo.sh --mode live --dry-run
```

The rehearsal is a workflow demonstration, not a scientific execution
certificate.

## 4. CLI entry point

```bash
./demo/live/cora-live --help
```

The help output is authoritative for the complete command list. The principal
groups are:

| Group | Purpose |
|---|---|
| `preflight`, `doctor`, `connect` | Local or explicitly requested connection/readiness checks |
| `start`, `observe`, `analyze` | Create a run and capture source/semantic evidence |
| `plan`, `select`, `preview`, `blueprint` | Generate, review and bind target candidates |
| `approval-request`, `authorize-preparation` | Create and record human decisions |
| `prepare-*`, `stage-*` | Artifact preparation and staging boundaries |
| `final-readiness`, `final-approval-inspect` | Reconcile prerequisites before execution approval |
| `execution-*`, `runtime-validation-*` | Governed submission, monitoring and result evidence |
| `output-*`, `certify-run`, `generate-report` | Output handling, certification and reporting |
| `report-inspect`, `indexed-*` | Evidence inspection and indexed-workload examples |

Run each command with `--help` before use. A command name alone is not
authorization to contact a target or mutate it.

## 5. Workload discovery and semantic inspection

The operator workflow is intentionally staged:

1. create an explicit run identity;
2. observe a bounded source snapshot;
3. inspect semantic evidence and unresolved findings;
4. review target candidates and feasibility;
5. select a candidate explicitly;
6. inspect the immutable blueprint and hashes; and
7. obtain the required approval and action authorization.

The public fixtures demonstrate these stages locally. A target-connected
observation requires a valid, approved Kubernetes read-only configuration.

## 6. Resource mapping and governance

Resource requests, rank topology, storage, runtime and site policy are mapped
separately. The system may return multiple candidates or a blocked readiness
state. Human selection and exact-hash blueprint approval precede preparation;
preparation authorization is not execution authorization.

Do not reuse a prior run ID, approval, artifact digest or output directory for
a new execution. A material blueprint change requires a new hash and review.

## 7. Artifact preparation

The public candidate does not bundle the target artifact. An operator must
supply an approved local artifact and evidence for its path, size, digest and
inspection. The governed workflow can model OCI-to-SIF conversion and staging,
but the operation remains separately authorized and target-specific.

Missing evidence or a binding mismatch fails closed. Do not put credentials in
manifests or image build arguments.

## 8. Slurm execution boundary

The MN5 provider renders a selected blueprint into native Slurm syntax. The
reference P0-C shape is one coordinated allocation with two Gloo/CPU ranks.
Before a real execution, the operator must verify identity, account,
partition, QoS, runtime, artifact, storage, output directory, script hash,
readiness and approvals.

The parser distinguishes exact `NodeList`/`Nodes` fields from request and
exclusion fields. Scheduler contradictions remain failures. The provider
does not claim that the declared target profile is live-verified.

## 9. Result verification

Scheduler exit success is not scientific proof. Verification must bind the run,
job, specification, artifact, ranks, output files and expected workload
semantics. P0-C checks coordination, rank identity, cardinality, training
completion, finite metrics and synchronization invariants.

Certification preserves separate criteria for evidence, governance, artifacts,
Slurm execution, scientific verification and scientific output integrity.

## 10. Reproducible core validation

The core regression checks are local and synthetic:

```bash
python -m pytest -q
```

The executable P0-B and P0-C application/container environments are deferred
from the core-first release pending dependency-security remediation and
genuine local workload validation. These checks are not Kubernetes-connected
or MN5 execution certificates. Model weights and executable example
environments are not included in this source candidate.

## 11. Troubleshooting

| Symptom | Meaning | Action |
|---|---|---|
| Offline replay reports blocked evidence | Expected: no live source or target evidence is supplied | Review the local rehearsal markers; do not fabricate evidence |
| Target profile is `DECLARED_NOT_LIVE_VERIFIED` | Configuration has not been observed against the site | Run approved read-only checks only |
| Artifact binding fails | Path, size, hash or inspection evidence does not match | Re-check the operator-controlled artifact and start a new preparation request |
| Scheduler node mismatch | Independent scheduler sources disagree or parsing is unresolved | Stop and inspect raw evidence; do not substitute a convenient node |
| Report is not certified | One or more criteria remains unresolved or failed | Inspect append-only report lineage and all six criteria |
| Browser/Pages path fails | Site is being served under a project subpath | Use relative links and test the exact repository path |

## 12. Safety reminders

- Never authenticate with credentials found in historical material.
- Never commit `.cora-operator.env`, raw evidence, model weights or artifacts.
- Never treat a dry run, fixture or historical report as a fresh live run.
- Never bypass candidate selection, approval or action authorization.
- Never describe CORA as a live Pod migration framework.

## References

- [Installation](../installation.md)
- [Quick start](../quickstart.md)
- [Configuration](../configuration.md)
- [Governance](../governance.md)
- [Artifact adaptation](../artifact_adaptation.md)
- [Slurm execution](../slurm_execution.md)
- [Result verification](../result_verification.md)
- [Limitations](../limitations.md)

