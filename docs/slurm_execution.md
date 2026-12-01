# Slurm execution

The MN5 provider compiles a selected blueprint into a target-native Slurm
execution specification and script. The P0-C reference model uses one shared
allocation with two coordinated ranks and Gloo/CPU semantics. The script
contains allocation checks, runtime checks, rank environment construction, and
the application launch contract.

The provider boundary can model read-only discovery, test-only scheduler
validation, preparation, staging, submission, monitoring, reconciliation, and
result verification. The command surface exposes these stages separately.

No public command should be interpreted as permission to use a real target.
Before a target-connected operation, the operator must supply approved site
configuration and pass the provider's identity, capability, artifact, output,
authorization, and readiness gates.

The declared target profile intentionally reports
`DECLARED_NOT_LIVE_VERIFIED`. The historical P0-C summary records a completed
two-rank demonstration, but no remote run directory or scheduler log is
bundled here. The historical execution later achieved final CORA certification;
an earlier report revision failed because the scheduler status parser confused
`ReqNodeList` with the allocated `NodeList`. The corrected public parser uses
exact scheduler keys, preserves accounting fallback when appropriate, and
keeps genuine independent scheduler contradictions fail-closed.
