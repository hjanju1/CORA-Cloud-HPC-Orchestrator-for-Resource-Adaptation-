# Result verification

Scientific verification is distinct from scheduler success. The P0-C verifier
checks the normalized worker/result contract, rank identity and cardinality,
training completion, finite metrics, and synchronization invariants. The core
regression suite exercises these checks with local fixtures; the executable
P0-C application/container environment is deferred from v0.1.0.

The historical P0-C summary reports scheduler completion and passing
synchronization checks. The authorized artifact-verification record also
contains per-file hashes, but the raw output bytes are not bundled for fresh
recomputation. The workload achieved final CORA certification in a later
append-only report revision; an earlier report failed because a scheduler
node-field parser confused `ReqNodeList` with `NodeList`. That history and the
distinction between scientific verification and certification are preserved in
`demo/p0c/expected_results.json` and the support matrix.

For independent workers, verification must also establish ownership, exactly
once result identity, expected item coverage, and output ordering. A successful
process exit or a copied operator expectation is not scientific proof.
