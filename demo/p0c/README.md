# P0-C demonstration runner

`run_demo.sh` is a thin operator guide over the existing `cora-live` command
handlers. It does not implement a second execution engine and it never
approves or submits operations automatically.

## Offline rehearsal

The packaged default is a deterministic, local-only guided rehearsal:

```bash
./demo/p0c/run_demo.sh --mode replay
```

It exercises the evidence-transparent P0-A/P0-B/P0-C presentation path without
contacting Kubernetes, MN5, SSH, Slurm, or a container runtime. It is a
workflow rehearsal, not a scientific execution certificate.

## Historical P0-C result

The webinar source audit recorded a successful coordinated two-rank P0-C
execution with completed scheduler status, passing scientific synchronization
checks, and final CORA certification in a later append-only report revision.
An earlier report revision failed because the scheduler status parser confused
`ReqNodeList=(null)` with the allocated `NodeList`; it did not indicate a
failed workload. Per-file artifact hashes are preserved in the historical
evidence, while raw output bytes are intentionally not bundled here. Only this
sanitized summary is retained in the candidate; private run directories,
remote paths, credentials, and container bytes are excluded.

## Fresh target planning

```bash
./demo/p0c/run_demo.sh --mode live --dry-run
```

For a real target, create a new run identity and invoke each observation,
planning, authorization, staging, execution, monitoring, and certification
command separately. A fresh demonstration must use a separately reviewed
execution specification and an explicit `DEMO_NO_HOLD` decision where
applicable. The runner does not start Kubernetes, approve artifacts, authorize
execution, or submit Slurm automatically.
