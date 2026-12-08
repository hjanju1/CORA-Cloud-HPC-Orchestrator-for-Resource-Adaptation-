# P0-C command reference

This reference is generated from the same indexed manifest used by the safe runner. The exact command text is in [`WEBINAR_COMMANDS.json`](WEBINAR_COMMANDS.json); inspect one command with:

```bash
./demo/p0c/runbook/run_webinar.sh inspect 16
```

The commands were checked against the public `demo/live/cora-live` parser. The parser exposes the command names below; command-specific flags are accepted by the corresponding subparser and should be checked with `./demo/live/cora-live <command> --help` in the installed environment.

## Indexed command table

| Steps | Plane | Parser commands | Main effect | Approval boundary |
|---:|---|---|---|---|
| 01–02 | Local | `--help`, `start` | Verify parser; create fresh local run | No remote effect; `start` writes local evidence |
| 03–04 | Observation | `connect check`, `observe` | Verify identity and read Kubernetes workload | Read-only Kubernetes plus sanitized local record |
| 05 | Semantics | `analyze` | Derive workload IR and scientific predicates | Local evidence only |
| 06 | Provider | `doctor --live` | Discover MN5 capabilities | Read-only target access |
| 07–09 | Planning | `plan`, `select`, `blueprint` | Bind artifacts and select a resource mapping | Selection is not execution authorization |
| 10–15 | Preparation | `approval-request`, `authorize-preparation`, `prepare-*` | Govern and verify local OCI-to-SIF conversion | Human preparation approval |
| 16–21 | Transfer | `stage-preflight`, `stage-request`, `stage-authorize`, `stage-transfer`, `stage-verify`, `stage-inspect` | Check and transfer one verified artifact | Human staging approval; transfer mutates remote target |
| 22–27 | Readiness | `post-staging-readiness`, `execution-plan`, `execution-plan-inspect`, `slurm-script-inspect`, `final-execution-plan`, `scheduler-validate` | Freeze plan and ask Slurm to test it | Walltime/hold review; scheduler test-only is not submission |
| 28–34 | Output | `output-request`, `output-authorize`, `output-preflight`, `output-prepare`, `output-recovery-*`, `output-recover` | Prepare isolated output path | Human output authorization; recovery is conditional |
| 35–37 | Readiness | `final-readiness`, `final-readiness-inspect`, `final-approval-inspect` | Re-evaluate final gates | Readiness is evidence, not authorization |
| 38–40 | Execution governance | `execution-approval-request`, `execution-authorize`, `execution-submit` | Approve and submit one job | Human execution authorization; submit is remote-mutating |
| 41–46 | Verification | `execution-inspect`, `execution-status`, `execution-results`, `execution-artifact-verify`, `certify-run`, `report-inspect` | Monitor, verify, certify, and inspect report | Certification requires complete fresh evidence |

## Step-by-step reference

Each row points to the exact syntax, prerequisites, evidence, success condition, blocker, risk, plane, and approval in the indexed manifest. This avoids a second hand-maintained command string that could drift from the recovered record.

| Step | Handler | Risk | Approval | Evidence produced or inspected |
|---:|---|---|---|---|
| 01 | `--help` | local read | none | parser help |
| 02 | `start` | local write | none | new run metadata |
| 03 | `connect check` | Kubernetes read | none | connection record |
| 04 | `observe` | Kubernetes read | none | snapshot/passport |
| 05 | `analyze` | local write | none | semantic IR |
| 06 | `doctor --live` | MN5 read | none | provider discovery |
| 07 | `plan` | local write | none | candidates and binding |
| 08 | `select` | local write | human selection | selection record |
| 09 | `blueprint` | local write | none | execution blueprint |
| 10 | `approval-request` | local write | none | preparation request |
| 11 | `authorize-preparation` | local write | human preparation | authorization |
| 12 | `prepare-preflight` | local read | none | conversion preflight |
| 13 | `prepare-convert` | local write | human preparation | conversion attempt |
| 14 | `prepare-verify` | local read | none | converted artifact verification |
| 15 | `prepare-inspect` | local read | none | conversion inspection |
| 16 | `stage-preflight` | MN5 read | none | destination preflight |
| 17 | `stage-request` | local write | none | staging request |
| 18 | `stage-authorize` | local write | human staging | staging authorization |
| 19 | `stage-transfer` | MN5 write | human staging | transfer attempt |
| 20 | `stage-verify` | MN5 read | none | remote hash/metadata |
| 21 | `stage-inspect` | local read | none | staging inspection |
| 22 | `post-staging-readiness` | local write | none | readiness report |
| 23 | `execution-plan` | local write | none | scheduler specification |
| 24 | `execution-plan-inspect` | local read | none | specification inspection |
| 25 | `slurm-script-inspect` | local read | none | script/hash inspection |
| 26 | `final-execution-plan` | local write | human resource review | final plan |
| 27 | `scheduler-validate` | MN5 read/test-only | none | `sbatch --test-only` evidence |
| 28 | `output-request` | local write | none | output request |
| 29 | `output-authorize` | local write | human output | output authorization |
| 30 | `output-preflight` | MN5 read | none | output safety check |
| 31 | `output-prepare` | MN5 write | human output | output attempt |
| 32 | `output-recovery-request` | local write | conditional | recovery request |
| 33 | `output-recovery-authorize` | local write | conditional human recovery | recovery authorization |
| 34 | `output-recover` | MN5 write | conditional human recovery | recovery attempt |
| 35 | `final-readiness` | local write | none | final gate result |
| 36 | `final-readiness-inspect` | local read | none | readiness inspection |
| 37 | `final-approval-inspect` | local read | none | approval-state inspection |
| 38 | `execution-approval-request` | local write | none | execution request |
| 39 | `execution-authorize` | local write | human execution | execution authorization |
| 40 | `execution-submit` | MN5 submission | human execution | new job ID |
| 41 | `execution-inspect` | local read | none | submission inspection |
| 42 | `execution-status` | MN5 read | none | scheduler status |
| 43 | `execution-results` | MN5 read | none | result manifest |
| 44 | `execution-artifact-verify` | MN5 read | none | output integrity |
| 45 | `certify-run` | local write | human certification | certification |
| 46 | `report-inspect` | local read | none | final report |

## Parser verification

The release validation checks the first token of every command against the current parser's registered handlers and checks that all command-specific flags used by the recovered sequence are present in its help output. This is a syntax compatibility check only. It does not connect to Kubernetes, MN5, SSH, Slurm, or an artifact registry, and it does not claim a live workload result.
