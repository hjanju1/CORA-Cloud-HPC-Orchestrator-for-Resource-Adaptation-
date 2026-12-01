# Governance and authorization

CORA uses separate records for planning, selection, approval, preparation,
staging, execution, and verification. This separation is central to the
security model.

```mermaid
flowchart TD
  P[Plan candidates] --> S[Human selection]
  S --> B[Exact-hash blueprint]
  B --> A[Human approval]
  A --> X[Separate action authorization]
  X --> R[Bounded provider action]
  R --> V[Independent verification]
```

The state machine fails closed on illegal transitions. A stale approval cannot
authorize a changed blueprint. Preparation and staging have their own request,
preflight, authorization, attempt, and verification records. Submission
reconciliation distinguishes a known failure from an uncertain outcome.

The public candidate does not treat an LLM or agent as an unrestricted shell,
SSH, Kubernetes, Slurm, or filesystem authority. Provider methods remain
bounded by validated typed inputs and explicit operator gates.
