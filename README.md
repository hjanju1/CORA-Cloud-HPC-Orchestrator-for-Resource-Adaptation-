# CORA — Cloud–HPC Orchestrator for Resource Adaptation

CORA is an evidence-backed orchestration framework for adapting observed
workloads to target-native execution architectures. Developed within the
MINERVA project at Barcelona Supercomputing Center, it connects workload
semantics, resource planning, governed artifact preparation, provider-native
execution, and scientific verification.

Institutional attribution, copyright ownership, authorship, and citation
metadata remain subject to final BSC/MINERVA approval. The existing GPLv3
licence is retained; it is not silently applied to separately licensed media,
models, datasets, or logos.

## Core-first v0.1.0 scope

This snapshot publishes the workload-agnostic CORA framework, its governed
provider paths, offline evidence workflow, tests, documentation, and
sanitized historical evidence. The executable P0-B and P0-C application and
container environments are intentionally deferred from this release because
their third-party ML dependency stacks require a separate security
remediation and genuine local workload qualification. Their contracts,
architecture, and historical results remain documented where safe.

## What CORA does

```text
observe workload
      ↓
characterize semantics → build WorkloadIR → map capabilities
      ↓                         ↓
generate feasible target architectures → govern selection and approval
      ↓
adapt and stage artifacts → execute through the target provider
      ↓
verify execution, scientific outputs, and evidence integrity
```

The implementation is organized around six planes:

1. Observation — collect structured facts from supported workload sources.
2. Semantics — characterize execution behavior and construct WorkloadIR.
3. Planning — compare workload requirements with capability passports and
   generate feasible logical partitions.
4. Artifact adaptation — translate and stage approved artifacts, including the
   OCI-to-SIF boundary used by the demonstrated path.
5. Governance and provider execution — bind approvals and invoke target-native
   Kubernetes or Slurm operations through explicit policy gates.
6. Verification and evidence — check bindings, terminal state, scientific
   results, hashes, and append-only certification reports.

## Validation and maturity

| Workload family | Public status |
| --- | --- |
| P0-A fixed-independent | Offline observation/planning path; no scientific target-execution certification |
| P0-B dynamic work-semantic | Offline semantic/planning path; executable example environment deferred from v0.1.0 |
| P0-C distributed reference | Historical two-rank Slurm execution completed, passed scientific verification, and achieved final CORA certification in report r002; executable example environment deferred and the public candidate has not had a fresh live execution |

The historical P0-C run is preserved in the review record as an auditable
case study. Its earlier r001 report failed because the scheduler parser
captured `ReqNodeList=(null)` as `NodeList`; the corrected implementation uses
exact-key parsing and the later append-only r002 report certified the same run.
This history must not be confused with live validation of this public snapshot.

## Demonstration and evidence

- [Interactive P0-C comparison](docs/evidence/p0c/comparison/index.html)
- [Evidence index](docs/evidence/index.md)
- [Selected media manifest](docs/evidence/media-manifest.md)
- [Webinar index and selected slides](docs/webinar/index.md)
- Main demonstration video: selected review candidate; hosting, redaction,
  confidentiality, and rights approval remain pending.
- Artifact translation explainer: selected silent 1080p candidate; hosting and
  rights approval remain pending.

No presenter-specific Microsoft Teams URL is published. An attendee-facing or
officially published recording URL must be confirmed before it is added to the
webinar index; `presenterKey` values must not be exposed.

## Technical documentation

- [CORA Technical Reference Manual](docs/manuals/CORA_Technical_Reference_Manual.md)
  ([PDF](docs/manuals/CORA_Technical_Reference_Manual.pdf))
- [CORA User and Operator Guide](docs/manuals/CORA_User_and_Operator_Guide.md)
  ([PDF](docs/manuals/CORA_User_and_Operator_Guide.pdf))
- [Cloud–HPC Workload Adaptation Best Practices](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.md)
  ([PDF](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.pdf))
- [Documentation index](docs/index.md)
- [Architecture](docs/architecture.md)
- [Reproducibility boundary](docs/reproducibility.md)
- [Limitations](docs/limitations.md)

## Installation and offline quick start

The package declares Python `>=3.11`:

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install --require-hashes -r requirements-py311.lock
python -m pip install --no-deps -e .
python -m pytest -q
```

The safe local rehearsal performs no Kubernetes, SSH, Slurm, or container
runtime calls:

```bash
./demo/p0c/run_demo.sh --mode replay
./demo/p0c/run_demo.sh --mode live --dry-run
```

Infrastructure-connected commands require site-approved configuration,
credentials owned by the operator, and explicit governance authorization.
They were not executed for this public release preparation.

The P0-B and P0-C executable example containers are not part of this
core-first snapshot. See [the deferred examples notice](docs/publication/DEFERRED_EXECUTABLE_EXAMPLES.md)
for the future-release boundary.

## Reproducibility, security, and governance

The qualified local core baseline is Python 3.11.18 with pytest 9.2.0, 269
passing regression tests, 203 compiled core Python files, and a passing offline
P0-C rehearsal. The `requirements-py311.lock` file pins the declared core
runtime, test, and optional-provider dependencies with hashes for reproducible
Python 3.11 installation. The
historical implementation, raw run directories, credentials, private datasets,
model weights, deferred executable example stacks, and internal review reports
are excluded from this tree.

Before publication, the release owner must complete independent secret and
dependency vulnerability scans, credential-owner clearance, infrastructure
identifier review, media and presentation rights review, and institutional
licensing approval. See [security](docs/security.md),
[governance](docs/governance.md), and [third-party notices](THIRD_PARTY_NOTICES.md).

## License and citation

The repository includes the existing [GPLv3 licence](LICENSE). The final
approved author list, affiliation statement, DOI, and citation metadata are
not invented in this candidate. Complete them only after written owner
approval. Separate terms apply to third-party packages, models, datasets,
slides, videos, and institutional branding.

## Publication boundary

This is a GitHub-ready candidate snapshot, not a publication event. No GitHub
repository was created or pushed, no GitHub Pages site was deployed, and no
remote infrastructure was modified during preparation.
