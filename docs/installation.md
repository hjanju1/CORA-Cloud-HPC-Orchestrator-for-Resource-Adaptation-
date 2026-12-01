# Installation

## Local installation

Python 3.11 or newer is required. From the public repository root:

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install --require-hashes -r requirements-py311.lock
python -m pip install --no-deps -e .
```

The base package declares `pydantic` and `PyYAML`. The `test` extra adds
`pytest` and `jsonschema`; the optional `kubernetes` extra is included in the
validated lock for the Kubernetes client path.

`requirements-py311.lock` is the validated Python 3.11 lock for all declared
extras, including the Kubernetes provider. It contains 34 hash-pinned
packages, including `pytest==9.2.0`. Use it with `--require-hashes`; install
the local CORA package with `--no-deps` after the locked dependencies are
installed. The lock does not include workload-specific container dependencies.

The candidate does not download model weights, datasets, containers, or
cluster credentials during installation.

## Local validation

```bash
python -m pytest -q
./demo/p0c/run_demo.sh --mode replay
```

The replay is local-only and is expected to report an offline simulated
rehearsal. It does not submit Slurm jobs or mutate Kubernetes.

## Infrastructure-connected prerequisites

A target-connected operation additionally requires, outside this package:

- an approved Kubernetes read-only configuration;
- a site-approved Slurm account, partition, QoS, and walltime policy;
- an approved Singularity/Apptainer runtime;
- an operator-supplied artifact and its independently verified digest;
- target storage, transfer, and identity checks; and
- separate human approval for every mutating preparation or execution action.

Copy `.cora-operator.env.example` only after site approval. Never commit the
populated file. The declared target profile is an operator input, not live
capability proof.
