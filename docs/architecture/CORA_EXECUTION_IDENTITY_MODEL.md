# CORA execution identity model

This document is the authoritative identity boundary for Track-A execution.

## Scientific identity

Scientific identity is the frozen scientific contract together with the
logical shard or partition identity. For the Fixed MS MARCO contract this is
the contract hash plus logical shard IDs `000` through `031`, with 3,125
passages per shard. The aggregation key is `shard_id`; it is not a scheduler
identifier.

`execution_id` scopes one run. Kubernetes Job UID, Kubernetes Pod UID, Slurm
JobID, and Slurm ArrayTaskID are runtime provenance. They may be recorded for
traceability, but changing them must not change the scientific shard identity
or the correctness result.

## Kubernetes provenance

`job_uid` is optional authoritative Kubernetes provenance. When the
orchestrator has the authoritative Job object, it may record
`metadata.uid`. A worker event or cross-platform record must omit it when it
does not have that value. It must never be copied from `pod_uid`, derived from
`job_name`, or replaced with a fabricated UUID.

The cross-platform `ShardExecutionRecord` therefore treats `job_uid`,
`pod_name`, and `pod_uid` as optional provenance fields. Required fields are
the logical shard, execution/contract context, result location and hashes,
timings/status, and enough worker information for the frozen completeness
checks.

## MN5 provenance

On MN5, `shard_id` remains the logical scientific key. The Slurm parent
JobID, array task ID, raw task JobID, node, and accounting timestamps are
provenance. They are not substituted for the logical shard ID.

## Compatibility rule

An execution record with identical logical shard IDs but different runtime
provenance is the same scientific work shape. This is tested offline in
`tests/cora/evaluation/test_tierc_reference_verification.py` and in the
existing optional-`job_uid` and preserved-payload replay tests.

The Tier-C reference implementation historically required Kubernetes Job and
Pod fields in its Kubernetes execution-record validator, but its actual
aggregation lookup was still keyed by `shard_id`. CORA keeps the proven
scientific behavior while removing the accidental cross-platform provenance
requirement.
