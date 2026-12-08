# CORA — Cloud–HPC Orchestrator for Resource Adaptation

**CORA** is an evidence-backed orchestration framework for adapting observed
workloads to target-native execution architectures. It makes workload meaning,
resource feasibility, artifact identity, execution authorization, and
scientific verification explicit across the Cloud–HPC boundary.

This repository is the **core-first v0.1.0** dissemination snapshot. It
publishes the workload-agnostic framework, semantic contracts, planning and
governance paths, artifact adaptation interfaces, Slurm provider code, offline
evidence workflow, tests, manuals, and sanitized historical evidence. The
executable P0-B and P0-C application/container environments are deliberately
deferred because their third-party ML stacks require separate security
remediation and genuine local workload qualification.

> **Claim boundary.** The historical P0-C demonstration was completed,
> scientifically verified, and finally certified in a later append-only report
> revision (`r002`). The published core release has been validated offline; it
> has not undergone a fresh infrastructure-connected P0-C run. P0-A and P0-B
> have no equivalent live certification claim.

## Getting Started

Use this path when setting up CORA for the first time. The deterministic
starter workload is a Kubernetes learning example; it is deliberately separate
from the historical P0-C scientific demonstration.

1. [Prepare Kubernetes](docs/kubernetes_setup.md): install workstation tools,
   select an existing context or create an isolated kind lab, validate TLS and
   read-only RBAC, and inspect the controller, Pods, and nodes.
2. [Deploy and verify the starter workload](examples/starter_deterministic/README.md):
   apply the public-safe manifests and independently check the deterministic
   result.
3. [Install CORA](docs/installation.md): create the Python 3.11 environment,
   install the hash-pinned dependencies, run regression tests, and verify the
   CLI.
4. [Configure cloud and HPC access](docs/configuration.md): use the implemented
   variable names for Kubernetes, the MN5/Slurm profile, artifacts, and run
   state. Keep populated local configuration ignored.
5. [Follow the exact webinar command runbook](demo/p0c/runbook/README.md):
   inspect the recovered 46-command sequence and its approval boundaries.
6. [Run offline and live checks](docs/installation.md#9-live-dry-run-boundaries):
   use the offline rehearsal and safe command dry-run; perform live checks only
   with site approval and current evidence.
7. [Verify scientific results](docs/result_verification.md): distinguish
   scheduler completion, application checks, artifact integrity, and
   certification.
8. [Read the expanded best-practices guide](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.md):
   use the synchronized [Word](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.docx)
   and [PDF](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.pdf)
   versions when preparing a review or training session.

## Navigate the project

- [Scientific motivation and contribution](#scientific-motivation-and-contribution)
- [Six-plane architecture](#six-plane-architecture)
- [End-to-end orchestration](#end-to-end-cloudhpc-orchestration)
- [Workload-family validation matrix](#workload-family-validation-matrix)
- [CORA in Action — End-to-End P0-C Scientific Demonstration](#cora-in-action--end-to-end-p0-c-scientific-demonstration)
- [Installation and offline demonstration](#installation-and-offline-demonstration)
- [Getting Started](#getting-started)
- [Technical documentation and best practices](#technical-documentation-and-best-practices)
- [Scientific evidence and reproducibility](#scientific-evidence-and-reproducibility)
- [Webinar and multimedia materials](#webinar-and-multimedia-materials)
- [Citation, attribution, license, and roadmap](#citation-attribution-license-and-roadmap)

## Scientific motivation and contribution

Cloud and HPC platforms expose different scheduling, storage, networking,
container, and identity contracts. A workload that appears portable at the
process or container level can still be semantically incompatible with a
target system: independent work may require dynamic ownership, or a
multi-process training job may require coordinated startup, rank topology,
collective communication, and synchronized completion.

CORA contributes a governed translation pipeline that keeps those distinctions
auditable:

1. observe the source workload without treating infrastructure shape as
   application meaning;
2. characterize semantics in a typed `WorkloadIR`;
3. compare requirements with target capability passports and generate feasible
   resource and partition candidates;
4. resolve, translate, stage, and verify target artifacts;
5. separate candidate selection, exact-hash approval, action authorization,
   and provider-native execution; and
6. bind scientific outputs, provenance, hashes, and limitations into an
   evidence record suitable for review.

The framework does not claim transparent Pod migration, process-state
transfer, checkpoint continuation, or active Pod movement. It performs an
explicit, evidence-bound adaptation to a target-native execution model.

## Six-plane architecture

![CORA six-plane architecture](docs/assets/graphics/cora-six-plane-architecture.svg)

The six planes are a documentation view of the implemented source tree; they
are not a second runtime architecture.

| Plane | Scientific and technical responsibility | Representative implementation |
| --- | --- | --- |
| **Observation** | Read-only discovery and normalized source workload snapshots | `src/cora/sources/kubernetes/`, `demo/live/cora_live.py` |
| **Semantics** | Application evidence, semantic descriptors, and `WorkloadIR` | `src/cora/analysis/`, `src/cora/semantics/`, `src/cora/core/` |
| **Planning** | Capability passports, partitioning, mapping, feasibility, and candidate generation | `src/cora/capabilities/`, `src/cora/planning/`, `src/cora/mapping/`, `src/cora/feasibility/` |
| **Artifact adaptation** | Artifact discovery, resolution, preparation, private staging, cache interfaces, and OCI-to-SIF boundary | `src/cora/artifacts/` |
| **Governance and provider execution** | Candidate selection, exact-hash approvals, bounded actions, and Kubernetes/Slurm provider boundaries | `src/cora/governance/`, `src/cora/providers/mn5_slurm/`, `demo/live/cora_live.py` |
| **Verification and evidence** | Scientific checks, normalized evidence, provenance, reports, and certification | `src/cora/verification/`, `src/cora/evaluation/`, `src/cora/reporting/` |

Read the [architecture guide](docs/architecture.md) and the [semantic
contracts](docs/architecture/SEMANTIC_CONTRACTS.md) for the authoritative
design description.

## End-to-end Cloud–HPC orchestration

![CORA end-to-end P0-C workflow](docs/assets/graphics/cora-p0c-end-to-end-workflow.svg)

The shared workflow is:

```text
observe → characterize → resolve semantics → plan resources and partitions
→ generate candidates → human selection → exact-hash blueprint approval
→ separate action authorization → provider boundary → monitor
→ scientific verification → normalized evidence → report/certification
```

The P0-C path demonstrates the intended sequence: a Kubernetes StatefulSet is
observed and normalized; checked collective semantics compile into a
`WorkloadIR`; capability and partition planning produce a target shape; an
approved artifact crosses the OCI-to-SIF boundary; explicit governance gates
authorize a target-native Slurm action; and verification separates scheduler
completion from scientific correctness and evidence integrity.

### Semantic characterization, resource adaptation, and artifact translation

![Semantic Cloud–HPC resource and artifact adaptation](docs/assets/graphics/cora-semantic-resource-artifact-adaptation.svg)

The adaptation boundary preserves three separate identities:

- **Source facts:** observed controllers, Pods, requests, limits, runtime
  hints, images, and output contracts.
- **Workload meaning:** execution class, dependency and coordination model,
  communication backend, decomposition, world size, startup, synchronization,
  and completion semantics.
- **Target expression:** feasible allocation and partition candidates,
  target-native launch details, approved artifact digest, staged SIF identity,
  and verifiable output provenance.

Missing, contradictory, or stale evidence remains blocked. It is not inferred
from names alone, and it cannot silently inherit another workload family's
approval or result.

## Workload-family validation matrix

The following matrix is the publication claim boundary for this isolated
candidate. “Implemented” means code, contracts, and offline tests are present;
it does not mean that a live target execution was certified.

| Workload family | What is present in this release | Validation and publication claim |
| --- | --- | --- |
| **P0-A — MS MARCO / MiniLM** (`FIXED_INDEPENDENT`) | Fixed-independent contract, indexed observation, logical partitioning, and provider planning | Offline interface/observation/planning support only. No scientific target-execution certificate. |
| **P0-B — LLM batch inference** (`DYNAMIC_INDEPENDENT`) | Application-semantic evidence, dynamic orchestration, generic planning, ownership/claim/retry/result contracts | Offline semantic/planning support only. Executable application/container environment is deferred; no fresh target-execution certificate and no P0-C result transfer. |
| **P0-C — distributed LLM training** (`STATIC_COLLECTIVE`) | Coordinated-collective contract, StatefulSet observation, governed planning, MN5/Slurm provider, scientific verifier, and operator CLI | Historically certified two-rank Cloud→HPC reference path. Public release validation is offline replay only; executable application/container environment is deferred and no fresh live run is claimed. |

P0-A and P0-B must not inherit P0-C approvals, artifacts, run IDs, or
scientific results. Synthetic fixtures, generic mapping tests, and an offline
rehearsal are not target-execution certification. See the [full support
matrix](docs/publication/P0_SUPPORT_MATRIX.md).

## CORA in Action — End-to-End P0-C Scientific Demonstration

The historical demonstration is retained as a scientific case study, not as a
claim that the public snapshot has just run on a cluster.

### What the historical reference path established

- A Kubernetes StatefulSet with two observed Pods was normalized into source
  evidence.
- Application evidence established `STATIC_COLLECTIVE` semantics, Gloo
  communication, rank topology, world size 2, coordinated startup, and
  synchronized training steps.
- CORA generated and governed a target-native plan for a shared two-task Slurm
  allocation, including resource and artifact checks.
- The recorded workload completed with scheduler exit `0:0`; two-rank
  scientific synchronization checks passed; and per-file artifact hashes were
  archived.
- The later append-only CORA report revision `r002` provided the final
  certification of that historical run. Earlier `r001` is retained as an
  intermediate failure caused by a scheduler parser confusing `ReqNodeList`
  with the allocated `NodeList`; it is not the final scientific interpretation.

The [sanitized expected-results summary](demo/p0c/expected_results.json),
[P0-C demonstration guide](demo/p0c/README.md), and [interactive comparison
portal](docs/evidence/p0c/comparison/index.html) preserve the public evidence
boundary. Raw cluster evidence, private paths, credentials, container bytes,
remote run directories, and raw output bytes are intentionally excluded.

### What the core-first release can reproduce locally

The local rehearsal exercises the guided CORA path without Kubernetes, SSH,
Slurm, a container runtime, model weights, or a remote artifact:

```bash
./demo/p0c/run_demo.sh --mode replay
./demo/p0c/run_demo.sh --mode live --dry-run
```

This is an offline workflow rehearsal and a regression target. It is not a
fresh P0-C scientific execution or a remote reproducibility certificate.

### Prerequisites for a new live P0-C reproduction

A future live reproduction must be a new, separately approved activity. It
requires all of the following outside this repository:

- a site-approved, read-only Kubernetes source context and a fresh run ID;
- the external P0-C application/container environment, including its reviewed
  dependency lock, immutable model and dataset revisions, and a compatible
  container runtime;
- an operator-supplied target artifact with exact digest identity and a
  target-side OCI-to-SIF preparation/staging path;
- MN5/Slurm account, partition, QOS, identity, network, storage, writable
  output, and scheduler policy configuration;
- an explicit execution specification, candidate selection, blueprint hash,
  artifact-preparation approval, staging approval, and execution
  authorization; and
- an evidence bundle containing source observation, semantic evidence,
  capability/plan records, artifact and blueprint hashes, scheduler/runtime
  evidence, scientific result records, and independent verification.

The deferred executable P0-B/P0-C examples are documented in
[DEFERRED_EXECUTABLE_EXAMPLES.md](docs/publication/DEFERRED_EXECUTABLE_EXAMPLES.md).
Do not reuse historical approvals, artifacts, or run identities.

## Installation and offline demonstration

The qualified runtime baseline is Python 3.11. Install into a clean virtual
environment and use the hash-pinned lock:

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install --require-hashes -r requirements-py311.lock
python -m pip install --no-deps -e .
python -m pytest -q
```

The published baseline recorded 269 passing regression tests. The offline
demonstration requires no cluster credentials or external application stack.
Infrastructure-connected commands remain operator-controlled and are not
automatically approved or submitted by the demo runner.

## Technical documentation and best practices

- [Documentation index](docs/index.md)
- [Technical Reference Manual](docs/manuals/CORA_Technical_Reference_Manual.md) ([PDF](docs/manuals/CORA_Technical_Reference_Manual.pdf))
- [User and Operator Guide](docs/manuals/CORA_User_and_Operator_Guide.md) ([PDF](docs/manuals/CORA_User_and_Operator_Guide.pdf))
- [Cloud–HPC Workload Adaptation Best Practices](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.md) ([Word](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.docx), [PDF](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.pdf))
- [Workload discovery](docs/workload_discovery.md), [semantic analysis](docs/semantic_analysis.md), and [resource mapping](docs/resource_mapping.md)
- [Artifact adaptation](docs/artifact_adaptation.md), [governance](docs/governance.md), and [Slurm execution](docs/slurm_execution.md)
- [Result verification](docs/result_verification.md), [security](docs/security.md), and [limitations](docs/limitations.md)

The operational best-practice baseline is to keep observation read-only, bind
planning to explicit semantics and capability evidence, separate approvals
from actions, verify artifact identity at the target, and certify only when
scientific and provenance predicates are complete.

## Scientific evidence and reproducibility

- [Interactive P0-C comparison](docs/evidence/p0c/comparison/index.html)
- [Evidence index and reading order](docs/evidence/index.md)
- [Publication support matrix](docs/publication/P0_SUPPORT_MATRIX.md)
- [Reproducibility boundary](docs/reproducibility.md)
- [Selected media manifest](docs/evidence/media-manifest.md)

The evidence portal is a static, redacted historical comparison. It preserves
the source → `WorkloadIR` → Slurm relationship, lineage, governed sequence,
and integrity limits without exposing raw cluster identities or private
artifacts. It can be served locally from `docs/evidence/p0c/comparison/` and
is designed for a future GitHub Pages subpath deployment; no Pages site has
been enabled by this work.

## Webinar and multimedia materials

The selected source files were inventoried exactly under the adjacent
`../webinar demo data/` directory:

| Role | Exact selected source | Technical summary | Publication status |
| --- | --- | --- | --- |
| Main demonstration | `FINAL_CORA_DEMO.mp4` | 18:01 · 1920×1080 · H.264 · silent · SHA-256 `3ff9e00de495cc3a63726f6fc7a561c527c953f860c97031e3cb72f6bdc41be2` | Source preserved outside the repository; terminal/private-environment review and rights approval remain pending. Do not upload as-is. |
| Artifact translation explainer | `CORA_P0C_Artifact_Translation_Explainer_SILENT_1080p.mp4` | 02:33 · 1920×1080 · H.264 · silent · SHA-256 `b47c46304c3b1f7d02646485c366026446ceba794eb6d33d448482de108bbdcd` | Technically consistent candidate; full-duration confidentiality, accessibility/caption, rights, and final-selection approval remain pending. |

The repository contains publication-safe designed preview cards, not copied
video frames:

- [Main demonstration preview](docs/webinar/media/cora-p0c-main-demonstration-preview.svg)
- [Artifact translation preview](docs/webinar/media/cora-p0c-artifact-translation-preview.svg)

The [webinar index](docs/webinar/index.md) and [release asset catalogue](docs/webinar/RELEASE_ASSETS.md)
separate original source files, review-only derivatives, and any future
approved publication assets. No video is uploaded here, and unavailable
hosting links are explicitly marked **pending** rather than represented as
broken URLs.

## Citation, attribution, license, and roadmap

### Citation and institutional attribution

The final approved author list, affiliation wording, DOI, repository URL, and
formal citation are not invented in this candidate. Complete them only after
written owner approval. The project was developed within the MINERVA context
at Barcelona Supercomputing Center; use of institutional names, marks,
presentations, and recordings remains subject to BSC/MINERVA approval.

### License

The repository includes the existing [GNU GPLv3 license](LICENSE). That
license is not silently applied to separately licensed dependencies, models,
datasets, slides, videos, or logos. Review [third-party notices](THIRD_PARTY_NOTICES.md)
and [security and governance guidance](docs/security.md) before distribution.

### Roadmap

1. Complete independent security, dependency, credential-owner, media-rights,
   institutional-attribution, and citation review for the exact release tree.
2. Qualify reviewed, hash-pinned, executable P0-B and P0-C application
   environments and rerun their scientific verifiers locally.
3. Repeat a separately authorized target-connected P0-C reproduction with a
   fresh run identity and a complete evidence bundle.
4. Publish only approved webinar derivatives and documentation links, then
   maintain the evidence and Pages deployment as separately governed assets.

This local preparation does not assume an official MINERVA organization URL,
repository owner, Pages site, release tag, or publication event. The exact
manual publication commands are recorded in the release handover and require
owner confirmation; no GitHub push was executed by this work.
