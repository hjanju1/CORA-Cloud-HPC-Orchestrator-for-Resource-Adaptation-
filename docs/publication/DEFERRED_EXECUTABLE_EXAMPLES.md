# Deferred executable workload examples

## Scope

CORA v0.1.0 is a core-first release. The workload-agnostic orchestration
framework and its offline validation are included, while the executable P0-B
and P0-C application/container environments are deferred.

The deferred environments are:

- `examples/llm_batch_inference/` (P0-B batch inference)
- `examples/distributed_llm/` (P0-C distributed training)

The complete directories were excluded, including Dockerfiles, dependency
requirements and locks, model materialization code, application entry points,
Kubernetes manifests, workload fixtures, and example-specific verifiers.

## Reason for deferral

The supplied example environments depend on third-party machine-learning
stacks whose security remediation and compatibility qualification are not
complete for this release. The core release therefore does not encourage
installation or execution of those dependency stacks.

This boundary does not remove CORA's generic observation, semantic, planning,
governance, artifact-adaptation, Slurm-provider, verification, or reporting
capabilities. It also does not alter the historical evidence: the recorded
P0-C run completed successfully, passed scientific verification, and achieved
final CORA certification in later report revision `r002`. The public snapshot
has not performed a fresh infrastructure-connected run.

## Future-release acceptance criteria

A future example release should include, at minimum:

1. A reviewed and hash-pinned dependency lock for each example environment.
2. Security-audited Python and base-image dependencies.
3. Verified immutable model revisions and local-only loading controls.
4. Genuine local P0-B inference and two-rank P0-C training validation.
5. Re-run scientific verifiers and preservation of the existing scientific
   contracts.
6. Independent review of model, dataset, container, and media distribution
   rights.

Until those checks are complete, the core-first release is the supported public
scope for v0.1.0.
