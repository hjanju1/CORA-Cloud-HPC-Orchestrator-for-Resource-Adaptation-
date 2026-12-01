# Contributing to CORA

Contributions should preserve the shared, workload-family-agnostic pipeline,
typed contracts, fail-closed governance, and evidence provenance.

Before proposing a change:

1. run the local test suite;
2. add or update focused offline fixtures;
3. document any semantic or provider-boundary change;
4. repeat secret and path scans; and
5. state clearly whether a result is offline, local, or target-connected.

Do not submit credentials, kubeconfigs, private datasets, model weights,
container archives, raw scheduler logs, or unredacted run directories.
Infrastructure-connected tests must be opt-in and must never run in the normal
local test command.
