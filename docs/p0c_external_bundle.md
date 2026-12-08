# External approved P0-C workload bundle

## Why this boundary exists

CORA v0.1.0 is a core-first public release. It does not publish the historical
P0-C application, its third-party ML environment, model bytes, private data,
OCI archive, or private cluster evidence. The public controller therefore
fails closed if those inputs are absent.

When a site owner has separately reviewed and approved a P0-C environment, the
operator may point the controller at an external bundle:

```bash
export CORA_P0C_BUNDLE_ROOT=/absolute/path/to/operator-controlled/p0c-bundle
export CORA_P0C_OCI_ARTIFACT=/absolute/path/to/operator-controlled/p0c-bundle/artifact/cora-p0c.oci.tar
```

The bundle root must be an absolute, non-symlinked directory. The loader reads
only the files named by its hash-checked `bundle.json`; it does not search for
nearby files or infer a workload from an image tag. The setting changes input
locations only. It does not create an approval, authorize conversion or
transfer, make a Kubernetes mutation, submit Slurm, or certify science.

## Required structure

The exact relative paths may be chosen by the bundle owner, but all nine
logical files below must be declared in `bundle.json` and SHA-256 checked before
CORA consumes the bundle.

```text
p0c-bundle/
├── bundle.json
├── application/
│   ├── app/train.py
│   ├── docker/Dockerfile
│   ├── kubernetes/dataset-configmap.yaml
│   ├── model_manifest.json
│   └── semantic_contract.yaml
├── evidence/
│   ├── oci_inspection.json
│   └── semantic_evidence_revision.json
├── artifact/
│   └── cora-p0c.oci.tar
└── artifact-binding.json
```

`bundle.json` uses the implemented schema `cora.p0c.external-bundle/v1`:

```json
{
  "schema_version": "cora.p0c.external-bundle/v1",
  "bundle_id": "site-approved-p0c-2026-01",
  "workload_family": "P0-C",
  "source_revision": "git:<reviewed-source-revision>",
  "files": {
    "source_file": "application/app/train.py",
    "dockerfile": "application/docker/Dockerfile",
    "model_manifest": "application/model_manifest.json",
    "dataset_contract": "application/kubernetes/dataset-configmap.yaml",
    "semantic_contract": "application/semantic_contract.yaml",
    "semantic_revision": "evidence/semantic_evidence_revision.json",
    "oci_inspection": "evidence/oci_inspection.json",
    "artifact_binding": "artifact-binding.json",
    "oci_artifact": "artifact/cora-p0c.oci.tar"
  },
  "sha256": {
    "source_file": "<64 hex characters>",
    "dockerfile": "<64 hex characters>",
    "model_manifest": "<64 hex characters>",
    "dataset_contract": "<64 hex characters>",
    "semantic_contract": "<64 hex characters>",
    "semantic_revision": "<64 hex characters>",
    "oci_inspection": "<64 hex characters>",
    "artifact_binding": "<64 hex characters>",
    "oci_artifact": "<64 hex characters>"
  }
}
```

The angle-bracket values are schema examples, not valid evidence. Replace them
with hashes calculated from the final files. Do not publish a real artifact
hash if the artifact or evidence is not approved for publication.

## File requirements

The source and Dockerfile must be the reviewed source that produced the
approved image. The source must expose the same entrypoint and command-line
defaults that the OCI inspection evidence records. The Dockerfile must declare
the runtime paths used by the target launch, including `MODEL_DIR`,
`DATASET_PATH`, and `OUTPUT_DIR` where applicable. A source file copied into
the bundle after the image was built is not sufficient.

`model_manifest.json` must identify the exact model ID, immutable revision,
configuration digest, and weight digest. The Kubernetes dataset contract must
identify the deterministic input, its generation parameters, record count,
and SHA-256 digest. The semantic contract must describe the P0-C invariants:
rank topology, dependent/collective coordination, Gloo or another explicitly
reviewed backend, coordinated startup, synchronized completion, world size,
and non-independent partitionability.

`semantic_evidence_revision.json` must be a typed
`cora.semantic-evidence-revision/v1` record. Its canonical hash must recompute
from the content, and its source-binding and staleness rules must be explicit.
It is evidence for semantic interpretation, not an execution authorization.

`oci_inspection.json` must be produced by an approved OCI inspection process.
It must record, at minimum:

- the source image reference;
- archive size and archive SHA-256;
- OCI layout and manifest/index details;
- the exact container manifest digest;
- the embedded entrypoint, working directory and runtime environment;
- positive evidence that application, dataset and model content are embedded;
- the reviewed model and dataset identities; and
- the inspection tool/version and inspection timestamp.

`artifact-binding.json` must use `cora.p0c.artifact-location/v1` and bind the
archive hash, byte size, source reference, OCI inspection reference, container
manifest digest, and the three embedded-content predicates. Its
`inspection_evidence` value must exactly match the bundle-relative
`oci_inspection` path. The implementation recomputes the archive hash and
compares it with both this declaration and the OCI inspection record; a
compatible container with missing evidence remains blocked.

## Preparation and verification procedure

1. Build or obtain the application image in a separately controlled
   environment. Record the source revision, dependency lock, model revision,
   dataset digest, base image digest, and builder identity.
2. Inspect the OCI layout without executing the application. Preserve the
   inspection JSON and the exact archive bytes under operator control.
3. Generate `bundle.json` only after all paths are final. Compute SHA-256 for
   each required file, including the archive, and verify the hashes from a
   second read.
4. Review the semantic contract, image evidence, source/image relationship,
   licensing, data classification, target runtime compatibility, and artifact
   destination with the responsible human owner.
5. Set `CORA_P0C_BUNDLE_ROOT` in the ignored local `.cora-operator.env` and
   run `./demo/live/cora-live preflight` or the runbook's dry-run checks.
6. Create a new CORA run. Do not copy historical run directories, approvals,
   job IDs, staging paths, or output records.
7. Let `observe`, `analyze`, and `plan` regenerate run-local evidence. Stop if
   source identity, semantic revision, artifact digest, or target evidence
   disagrees with the bundle.
8. Continue through the existing preparation, staging, readiness, scheduler
   test-only, output, authorization, submission, monitoring and verification
   gates only after their separate human decisions have been recorded.

The bundle can supply missing inputs; it cannot satisfy target discovery,
target-side SIF verification, compute-node runtime qualification, output
preparation, scheduler validation, or scientific result verification. Those
remain fresh, run-bound predicates.

## Current public-release status

No external bundle is included in this repository. No P0-C live reproduction
was attempted during this release preparation. The historical P0-C result is
preserved as sanitized evidence and remains distinct from any future run made
with an external bundle.
