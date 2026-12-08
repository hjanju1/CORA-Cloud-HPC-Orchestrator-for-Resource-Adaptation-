# CORA installation and local validation

This procedure installs the public MINERVA v0.1.0 core release. It installs
CORA's framework and test/provider dependencies only. It does not download
model weights, private datasets, deferred P0-B/P0-C application environments,
cluster credentials, or target artifacts.

## 1. Obtain the source

Use the repository URL supplied by the release owner. No official MINERVA
organization URL is assumed in this candidate:

```bash
git clone <OWNER_CONFIRMED_CORA_REPOSITORY_URL> cora-publication-core-v0.1.0
cd cora-publication-core-v0.1.0
git checkout <OWNER_CONFIRMED_RELEASE_COMMIT_OR_TAG>
git status --short --branch
```

For a local archive, unpack it into a new directory and run the same status
check. Do not mix the public core with the historical webinar worktree or copy
historical run directories into `demo/live/runs/`.

## 2. Check the workstation

Python 3.11 is the supported baseline. The lock file is for Python 3.11 and
the release CI uses the same major/minor baseline:

```bash
python3.11 --version
git --version
sha256sum --version | head -1
```

If `python3.11` is unavailable, install it through the Linux distribution or
the site's approved toolchain. Do not silently substitute an unqualified
Python version for a release validation claim.

## 3. Create an isolated environment

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python --version
python -m pip install --upgrade pip
```

The `pip` upgrade is a workstation action. If the site requires an offline
wheelhouse, use its approved wheelhouse and record the source; do not weaken
hash checking to make installation succeed.

## 4. Install the hash-pinned dependencies

Install the committed lock exactly as written:

```bash
python -m pip install --require-hashes -r requirements-py311.lock
python -m pip install --no-deps -e .
```

`--require-hashes` protects the declared third-party package set. The editable
install uses `--no-deps` because the lock already supplies dependencies. The
package distribution name remains `cora-publication-candidate`; the public
description is CORA — Cloud–HPC Orchestrator for Resource Adaptation.

For a package-only smoke check:

```bash
python -c 'import cora; print(cora.__file__)'
./demo/live/cora-live --version
./demo/live/cora-live --help
```

The optional Kubernetes client is included in the release lock. It is needed
for live read-only Kubernetes checks, not for the offline rehearsal.

## 5. Run regression tests

```bash
python -m pytest -q
```

The test count is an observed validation result, not a permanent promise; the
handover records the count produced by the final local run. A failure is a
release blocker until its cause is understood. Do not mark the release green
because a subset of tests passed.

Useful focused checks are:

```bash
python -m pytest tests/contracts -q
python -m pytest tests/cora/sources tests/cora/semantics -q
python -m pytest tests/cora/governance tests/cora/providers/mn5_slurm -q
python -m pytest tests/cora/test_p0c_bundle.py -q
```

## 6. Run the offline rehearsal

The offline path has no Kubernetes, SSH, Slurm, `sbatch`, container-runtime,
or remote filesystem side effect:

```bash
./demo/p0c/run_demo.sh --mode replay
```

Review the explicit markers:

```text
DEMO_COMPLETE=OFFLINE_SIMULATED
REMOTE_WRITES_PERFORMED=NO
SLURM_SUBMISSION_ATTEMPTS=0
KUBERNETES_MUTATIONS=0
```

The guided console is also available for an evidence-transparent rehearsal:

```bash
./demo/live/cora-live guide --demo --family P0-C --plain --no-interactive
```

Neither command is a scientific target execution.

## 7. Check the safe live prefix without executing it

The historical command runner has a dry-run mode that prints sanitized
commands and classifications. It never makes a remote mutation in dry-run:

```bash
./demo/p0c/runbook/run_webinar.sh list
./demo/p0c/runbook/run_webinar.sh inspect 01
./demo/p0c/runbook/run_webinar.sh dry-run
```

The exact command sequence is documented in
[`demo/p0c/runbook/WEBINAR_RUNBOOK.md`](../demo/p0c/runbook/WEBINAR_RUNBOOK.md).
The actual installed parser remains authoritative; validate syntax on the
current tree with:

```bash
for command in preflight doctor start observe analyze plan select blueprint \
  approval-request prepare-preflight prepare-convert prepare-verify \
  prepare-inspect stage-preflight stage-request stage-authorize stage-transfer \
  stage-verify stage-inspect execution-plan execution-plan-inspect \
  slurm-script-inspect final-execution-plan scheduler-validate final-readiness \
  final-readiness-inspect final-approval-inspect execution-approval-request \
  execution-authorize execution-submit execution-status execution-inspect \
  execution-results execution-artifact-verify certify-run report-inspect; do
  ./demo/live/cora-live "$command" --help >/dev/null || {
    echo "CLI_HELP_FAILED=$command" >&2
    exit 1
  }
done
```

Some commands require a run or required flags at execution time. `--help`
validation checks the current parser without contacting a target.

## 8. Configure only when a live operation is approved

```bash
cp .cora-operator.env.example .cora-operator.env
$EDITOR .cora-operator.env
chmod 600 .cora-operator.env
```

Read [configuration](configuration.md), [Kubernetes setup](kubernetes_setup.md),
and the [external P0-C bundle boundary](p0c_external_bundle.md) before adding
values. Never commit the populated file, print its contents, or put credentials
in a manifest, image build argument, command line, or report.

The operator can verify configuration locally without submission:

```bash
./demo/live/cora-live preflight
```

`preflight` may report that the public historical semantic evidence, Kubernetes,
or MN5 is unavailable. The core-first release intentionally omits the private
historical P0-C evidence; a site-approved external bundle makes its semantic
revision available to the same check. A missing or failed preflight is an
honest blocked result, not a reason to add guessed values or copy a historical
run directory.

## 9. Live dry-run boundaries

There are three distinct meanings of “dry run”:

1. `run_webinar.sh dry-run` prints the historical command plan and performs no
   command execution.
2. `cora-live guide --demo` is an offline simulation and performs no live
   contact.
3. `cora-live scheduler-validate --live` performs a bounded `sbatch
   --test-only` action against the target; it is read-only scheduler
   validation, but it still requires a reviewed target and exact run evidence.

None of these authorizes a submission. `execution-submit` remains the single
governed submission handler and requires a separate run-bound human
authorization. The runner never calls it automatically.
