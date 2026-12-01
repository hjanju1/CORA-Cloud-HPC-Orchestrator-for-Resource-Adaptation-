# Configuration

## Operator environment

`.cora-operator.env.example` documents the site-specific variables used by the
MN5/Slurm provider boundary. Values in that file are placeholders. A populated
`.cora-operator.env` is ignored and must remain local.

The important categories are:

- control and transfer identities;
- target staging root;
- Slurm account, partition, QoS, and walltime;
- container runtime module and binary; and
- an optional local operator artifact path.

The values must be checked against the actual target before a live operation.
The public candidate does not assume that a declared profile is verified.

## Target profile

`config/targets/mn5_declared.yaml` is a declarative example. Its
`verification_status` is `DECLARED_NOT_LIVE_VERIFIED`, deliberately separating
configuration from observed capability.

## Run-local state

The live wrapper stores append-only run artifacts under a local run root when
an operator explicitly creates a run. Generated runs, reports, and private
artifacts are ignored by `.gitignore` and are not part of the public snapshot.

## Artifact binding

P0-C artifact preparation requires an operator-supplied local artifact and
run-bound evidence. Missing or mismatched paths, sizes, hashes, or inspection
references fail closed. The repository does not bundle an OCI archive or SIF.
