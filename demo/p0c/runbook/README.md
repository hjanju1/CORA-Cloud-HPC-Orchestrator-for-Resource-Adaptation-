# Recovered P0-C webinar runbook

This directory contains the exact practical command sequence recovered from the read-only historical P0-C webinar repository. The source record is:

`reports/p0c_webinar_recovery/LIVE_TERMINAL_RUNBOOK.md` in `cora-p0c-webinar-20261112`.

The sequence has 46 CORA CLI invocations. The count excludes shell activation, environment assignment, and the read-only `kubectl` diagnostics that precede the CORA run. Three commands are conditional output-recovery commands; they are retained because they are part of the recorded command sequence and are run only after the corresponding failure and a fresh approval.

## Use the public runner

The runner is an index and dry-run tool. It never invokes a CORA command, opens Kubernetes/SSH connections, transfers an artifact, creates a directory, requests an approval, submits Slurm work, or reuses a historical run.

```bash
./demo/p0c/runbook/run_webinar.sh list
./demo/p0c/runbook/run_webinar.sh inspect 27
./demo/p0c/runbook/run_webinar.sh dry-run > /tmp/cora-p0c-webinar-dry-run.txt
```

`list` prints the authoritative count and indexed stages. `inspect` prints one exact command plus its plane, risk, prerequisites, evidence, success condition, blocker, and approval boundary. `dry-run` prints every command without executing it. `render-markdown` is available for maintainers who need to inspect the manifest rendering.

The placeholders are intentionally not populated. Before any human live use, replace them with values obtained from current, approved diagnostics: a fresh run ID, current namespace and cluster identity, current provider profile, a new conversion/staging/output/execution attempt ID, and a newly returned job ID. Never reuse values from the historical webinar.

## Files

- `WEBINAR_RUNBOOK.md` — operator-facing narrative, safety rules, phases, evidence, and stop conditions.
- `COMMAND_REFERENCE.md` — parser-checked command index and risk/approval reference.
- `WEBINAR_COMMANDS.json` — machine-readable source consumed by the runner.
- `run_webinar.py` / `run_webinar.sh` — list, inspect, and dry-run interface.

## Safety boundary

The historical sequence is not an authorization. The current operator must inspect every fresh result and approve each mutating boundary. In particular:

- No direct `sbatch` command replaces `execution-submit`.
- No Kubernetes mutation, `kubectl exec`, or `kubectl port-forward` is part of this runbook.
- CORA does not create or repair SSH tunnels.
- `scheduler-validate --live` is test-only; it must not be interpreted as submission.
- `execution-submit` is the single governed submission step and requires a newly recorded execution authorization.
- If a command fails its predicate, stop and preserve the evidence. Do not edit hashes, fabricate approvals, reuse historical records, or retry by changing the target.

For installation, Kubernetes preparation, and the public-safe deterministic starter workload, use the links in the repository README and [the installation guide](../../../docs/installation.md). The P0-C scientific demonstration remains distinct from that starter workload.
