# Publication support matrix

This matrix is the publication claim boundary for the isolated candidate. It
was reconciled against the authoritative MINERVA Cloud–HPC webinar source tree
on 2026-11-24. “Implemented” means code and offline tests are present; it does
not mean that a live target execution was certified.

| Workload | Generic path in this candidate | Audited maturity | Publication claim |
| --- | --- | --- | --- |
| P0-A — MS MARCO / MiniLM | Fixed-independent contract, indexed Kubernetes observation, logical partitioning, and provider planning | Offline interface/observation and planning path; scientific completion remained unknown; no target execution certificate | Offline fixed-independent support only |
| P0-B — LLM batch inference | Dynamic-independent contract, application-semantic evidence, dynamic orchestration, and generic provider planning | Offline classification and generic planning evidence retained; executable application/container environment deferred because its third-party dependency stack requires separate security remediation and genuine local qualification | Offline semantic/planning support only; no bundled executable environment or fresh target-execution certificate |
| P0-C — distributed LLM training | Coordinated-collective contract, Kubernetes StatefulSet observation, governed planning, MN5/Slurm provider, scientific verifier, and operator CLI | Historical two-rank Cloud→HPC demonstration completed with scheduler exit `0:0`, passing synchronization checks, archived per-file artifact hashes, and final CORA certification in later append-only report `r002`; earlier `r001` failed because of a scheduler node-field parsing defect; executable application/container environment deferred | Historically certified demonstrated reference path and historical replay summary; not a claim of bundled remote reproducibility or a fresh target run |

## Evidence discipline

- P0-A and P0-B must not inherit P0-C approvals, artifacts, run IDs, or
  scientific results.
- Synthetic fixtures and generic mapping tests are not target-execution
  certification.
- Unknown or contradictory semantics remain blocked; they are not promoted to
  support claims.
- P0-C's historical result is summarized in
  [`demo/p0c/expected_results.json`](../../demo/p0c/expected_results.json).
  The candidate intentionally excludes raw cluster evidence, private paths,
  remote artifacts, and credentials.
- CORA does not claim transparent live workload migration, process-state
  transfer, checkpoint continuation, or active Pod movement.
