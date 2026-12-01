# Quick start

## Offline P0-C rehearsal

The safe first command is:

```bash
./demo/p0c/run_demo.sh --mode replay
```

The rehearsal exercises the guided P0-C readiness path and reports that live
observation, target validation, authorization, and execution remain blocked
without their explicit gates. Expected terminal markers include:

```text
DEMO_COMPLETE=OFFLINE_SIMULATED
REMOTE_WRITES_PERFORMED=NO
SLURM_SUBMISSION_ATTEMPTS=0
KUBERNETES_MUTATIONS=0
```

To inspect the safe live prefix without executing it:

```bash
./demo/p0c/run_demo.sh --mode live --dry-run
```

## CLI entry point

The implemented operator wrapper is:

```bash
./demo/live/cora-live --help
```

Important command groups include `preflight`, `connect`, `start`, `observe`,
`analyze`, `plan`, `select`, `preview`, `blueprint`, `certify-run`,
`generate-report`, `report-inspect`, `indexed-observe`, and
`indexed-results-verify`. The full help output is authoritative for command
names and flags.

`start`, `observe`, and later commands operate on an explicitly named run.
The wrapper does not approve a blueprint or submit a job automatically.

## Core regression checks

```bash
python -m pytest -q
```

The executable P0-B and P0-C application/container environments are deferred
from this core-first release pending independent dependency remediation and
genuine local workload validation. Their historical scientific evidence is
described separately; it is not a claim that this snapshot has performed a
fresh target-connected run.
