# CORA — Cloud–HPC Orchestrator for Resource Adaptation

CORA is an evidence-backed framework developed within the MINERVA project at
Barcelona Supercomputing Center for adapting cloud-native computational
workloads to target-native HPC execution. It addresses the part that simple
syntax translation misses: a Kubernetes object describes infrastructure shape,
but not necessarily application semantics, resource feasibility, data and
artifact identity, scheduler policy, or scientific correctness.

CORA therefore combines:

- semantic workload discovery and characterization, including dependency,
  coordination, rank, ownership, communication, and completion requirements;
- resource-aware mapping from workload meaning to feasible target allocations,
  partitions, topology, runtime, storage, and artifact plans;
- explicit cloud-to-HPC adaptation across Kubernetes, OCI/SIF, and Slurm
  boundaries; and
- governed execution with human approvals, immutable evidence bindings,
  scheduler reconciliation, scientific verification, and certification.

It is not a Kubernetes YAML-to-Slurm converter. CORA preserves the meaning and
identity of the workload while making uncertainty and policy blockers visible;
it does not claim transparent Pod migration, process-state transfer,
checkpoint continuation, or automatic execution authorization.

> **Scientific claim boundary.** The historical P0-C demonstration was
> completed, scientifically verified, and finally certified in append-only
> report revision `r002`. The current public core release is validated through
> offline tests and rehearsal; it does not claim a fresh infrastructure-connected
> P0-C run. P0-A and P0-B have no equivalent live certification claim.

<p align="center">
  <a href="#architecture">Architecture</a> ·
  <a href="#cora-in-action--demonstration-videos">Demonstrations</a> ·
  <a href="#getting-started--installation">Getting started</a> ·
  <a href="#run-cora--main-runner">Run CORA</a> ·
  <a href="#scientific-validation-and-interactive-evidence">Evidence</a>
</p>

## Architecture

<p align="center">
  <img src="docs/assets/graphics/CORA_architecture.png" alt="Original CORA Core Architecture and Agentic CORA Architecture" width="100%">
</p>

CORA separates six planes so that a source observation, a semantic conclusion,
a resource candidate, an artifact action, and a scientific result cannot be
silently treated as the same fact:

| Plane | Responsibility | Representative implementation |
| --- | --- | --- |
| **Observation** | Bounded, read-only discovery and normalization of Kubernetes workload facts. | `src/cora/sources/kubernetes/`, `demo/live/cora_live.py` |
| **Semantics** | Evidence-backed characterization of dependency, coordination, decomposition, rank topology, communication, and completion. | `src/cora/analysis/`, `src/cora/semantics/`, `src/cora/core/` |
| **Planning** | Capability passports, partitioning, resource mapping, feasibility checks, and candidate generation. | `src/cora/capabilities/`, `src/cora/planning/`, `src/cora/mapping/`, `src/cora/feasibility/` |
| **Artifact adaptation** | Artifact discovery, identity binding, preparation, OCI-to-SIF conversion, staging, and verification interfaces. | `src/cora/artifacts/` |
| **Governance and provider execution** | Human selection, exact-hash approvals, bounded provider actions, and Kubernetes/Slurm boundaries. | `src/cora/governance/`, `src/cora/providers/mn5_slurm/`, `demo/live/cora_live.py` |
| **Verification and evidence** | Scientific checks, provenance, normalized evidence, reports, and certification. | `src/cora/verification/`, `src/cora/evaluation/`, `src/cora/reporting/` |

The architecture is a documentation view of the implemented source tree, not
a second runtime architecture. Read the [detailed architecture
documentation](docs/architecture.md) and [semantic contracts](docs/architecture/SEMANTIC_CONTRACTS.md).

<p align="center">
  <a href="docs/assets/graphics/cora-p0c-end-to-end-workflow.svg">
    <img src="docs/assets/graphics/cora-p0c-end-to-end-workflow.svg" alt="CORA end-to-end P0-C workflow from Kubernetes observation through semantic characterization, planning, artifact adaptation, governed Slurm execution, and scientific verification" width="1000">
  </a>
</p>

See the [end-to-end workflow diagram](docs/assets/graphics/cora-p0c-end-to-end-workflow.svg)
and [semantic/resource/artifact adaptation diagram](docs/assets/graphics/cora-semantic-resource-artifact-adaptation.svg).

## CORA in Action — Demonstration Videos

The demonstrations describe the historical P0-C reference path. The video
assets are uploaded to the configured GitHub `v0.1.0` draft release, while the
source recordings remain outside this repository. Because GitHub was not
reachable from the release-preparation environment, these links are retained
as draft/unverified rather than marked publicly available. See the [media
catalogue](docs/evidence/media-manifest.md) and [release-assets plan](docs/webinar/RELEASE_ASSETS.md)
for the controlled update points.

<details open>
<summary><strong>Main demonstration — Kubernetes to MareNostrum 5</strong></summary>

<p align="center">
  <a href="https://github.com/hjanju1/CORA-Cloud-HPC-Orchestrator-for-Resource-Adaptation-/releases/download/v0.1.0/FINAL_CORA_DEMO.mp4">
    <img src="docs/webinar/media/CORA_P0C_Main_Demonstration_Thumbnail.jpg" alt="Watch the CORA P0-C end-to-end Kubernetes-to-MareNostrum 5 demonstration" width="900">
  </a>
</p>

<p align="center"><a href="https://github.com/hjanju1/CORA-Cloud-HPC-Orchestrator-for-Resource-Adaptation-/releases/download/v0.1.0/FINAL_CORA_DEMO.mp4"><strong>▶ Watch / Download Video — FINAL_CORA_DEMO.mp4</strong></a></p>

An end-to-end demonstration of adapting a Kubernetes-observed distributed
training workload to a target-native MareNostrum 5 Slurm execution path,
including semantic characterization, resource planning, governed artifact
preparation, staging, scheduler validation, execution, and scientific
verification.

**Duration:** approximately 18 minutes (`18:01` in the selected source).

**Availability:** GitHub `v0.1.0` draft-release asset uploaded as
`FINAL_CORA_DEMO.mp4`. Public resolution could not be verified from the current
environment, so this is not yet marked as publicly available.

</details>

<details open>
<summary><strong>Artifact translation explainer — OCI identity to verified SIF</strong></summary>

<p align="center">
  <a href="https://github.com/hjanju1/CORA-Cloud-HPC-Orchestrator-for-Resource-Adaptation-/releases/download/v0.1.0/CORA_P0C_Artifact_Translation_Explainer_SILENT_1080p.mp4">
    <img src="docs/webinar/media/CORA_P0C_Artifact_Translation_Thumbnail.jpg" alt="Watch the CORA artifact translation explainer" width="900">
  </a>
</p>

<p align="center"><a href="https://github.com/hjanju1/CORA-Cloud-HPC-Orchestrator-for-Resource-Adaptation-/releases/download/v0.1.0/CORA_P0C_Artifact_Translation_Explainer_SILENT_1080p.mp4"><strong>▶ Watch / Download Video — CORA_P0C_Artifact_Translation_Explainer_SILENT_1080p.mp4</strong></a></p>

Explains OCI container identity, artifact inspection, preparation, OCI-to-SIF
conversion, target staging, and integrity verification before governed HPC
execution.

**Duration:** approximately 2 minutes and 33 seconds (`02:33` in the selected
source).

**Availability:** GitHub `v0.1.0` draft-release asset uploaded as
`CORA_P0C_Artifact_Translation_Explainer_SILENT_1080p.mp4`. Public resolution
could not be verified from the current environment, so this is not yet marked
as publicly available.

</details>

## Getting Started — Installation

The supported installation baseline is Python 3.11 with the committed
hash-pinned dependency lock. Start with the [complete installation and local
validation guide](docs/installation.md), then use the following boundaries:

| Goal | Start here | What it proves |
| --- | --- | --- |
| Prepare Kubernetes | [Kubernetes setup](docs/kubernetes_setup.md) | Workstation tools, kubeconfig/context, TLS/authentication, read-only RBAC, and bounded inspection. |
| Install and test CORA | [Installation guide](docs/installation.md) | Python environment, hash-pinned dependencies, package installation, CLI checks, regression tests, and offline rehearsal. |
| Learn with a small workload | [Deterministic starter workload](examples/starter_deterministic/README.md) | A public-safe Kubernetes Job with synthetic input and independently verifiable output; not P0-C validation. |
| Configure access and targets | [Configuration reference](docs/configuration.md) | Implemented Kubernetes, MN5/Slurm, artifact, runtime, staging, and run-state variables. |
| Supply approved P0-C inputs | [External P0-C bundle boundary](docs/p0c_external_bundle.md) | The minimum hash-checked external source, semantic, model, dataset, OCI, and artifact evidence interface. |

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install --require-hashes -r requirements-py311.lock
python -m pip install --no-deps -e .
python -m pytest -q

# Safe local rehearsal; no Kubernetes, SSH, Slurm, or remote artifact action.
./demo/p0c/run_demo.sh --mode replay
```

Installation, the starter workload, and the offline rehearsal are separate
activities. Infrastructure-connected observation, staging, scheduler
validation, and execution require current site configuration, fresh evidence,
and explicit human authorization; they are not implied by a successful local
install or Kubernetes Job.

## Run CORA — Main Runner

The recovered webinar command index and safe rehearsal entry point is
[`demo/p0c/runbook/run_webinar.sh`](demo/p0c/runbook/run_webinar.sh). Its
current help output supports listing, inspection, dry-run, and Markdown
rendering:

```bash
./demo/p0c/runbook/run_webinar.sh --help
./demo/p0c/runbook/run_webinar.sh list
./demo/p0c/runbook/run_webinar.sh inspect 27
./demo/p0c/runbook/run_webinar.sh dry-run
```

The recovered sequence contains exactly **46 CORA CLI operations**. The
`list` command reports `EXACT_COMMAND_COUNT=46`; `inspect 27` shows the
test-only scheduler validation operation; `dry-run` prints every sanitized
command without executing it.

The runner is a safe index and rehearsal tool, not an unattended live
orchestrator. It does not open Kubernetes or SSH connections, transfer
artifacts, create output directories, submit Slurm jobs, approve actions, or
replace human review. The actual controller is
[`demo/live/cora-live`](demo/live/cora-live), and live use must follow the
runbook's current identities, hashes, readiness gates, and authorization
boundaries. In particular, do not replace CORA's governed submission with a
direct `sbatch` command.

| Runbook resource | Purpose |
| --- | --- |
| [Runbook README](demo/p0c/runbook/README.md) | Provenance, count basis, safety boundary, and runner usage. |
| [Recovered webinar runbook](demo/p0c/runbook/WEBINAR_RUNBOOK.md) | Human operator sequence, prerequisites, evidence, and hard-stop conditions. |
| [Command reference](demo/p0c/runbook/COMMAND_REFERENCE.md) | Plane, risk, approval, parser command, and evidence reference. |
| [Indexed command manifest](demo/p0c/runbook/WEBINAR_COMMANDS.json) | Machine-readable source for all 46 operations. |

## Scientific Validation and Interactive Evidence

### Historically certified P0-C result

The preserved distributed-training demonstration records a Kubernetes
StatefulSet adapted to MN5 Slurm. Its supported scientific summary is:

| Evidence item | Recorded result |
| --- | --- |
| Scheduler state | `COMPLETED` |
| Scheduler exit | `0:0` |
| Communication backend | Gloo |
| Coordinated world size | 2 |
| Training completion | 12 steps |
| Scientific verification | PASS, including synchronization checks |
| Certification | Later append-only CORA report revision `r002` |

The archived artifact-verification record includes per-file hashes, but raw
outputs, private cluster evidence, credentials, and remote artifacts are not
bundled for fresh recomputation. Earlier report revision `r001` remains
preserved because it exposed a scheduler node-field parsing defect; it is not
silently overwritten by the later certification.

### Current public-release validation

The public core release is validated through its regression suite, parser
checks, fixture-based contracts, and offline rehearsal. The offline rehearsal
is explicitly marked as simulated and performs zero Kubernetes mutations and
zero Slurm submissions. It is not a fresh P0-C scientific execution or a
remote reproducibility certificate.

The [P0 support matrix](docs/publication/P0_SUPPORT_MATRIX.md) records the
scope precisely:

| Workload | Public validation boundary |
| --- | --- |
| P0-A — MS MARCO / MiniLM | Offline fixed-independent observation, partitioning, and planning support; no scientific target certificate. |
| P0-B — LLM batch inference | Offline dynamic-independent semantic/planning support; executable application/container environment deferred; no live certificate. |
| P0-C — distributed LLM training | Historically certified reference path plus public offline implementation/rehearsal; no fresh live run of this release. |

Open the [interactive redacted P0-C comparison portal](docs/evidence/p0c/comparison/index.html),
[evidence index](docs/evidence/index.md), [result verification guide](docs/result_verification.md),
and [reproducibility boundary](docs/reproducibility.md). The portal is a
repository-local static artifact; GitHub Pages has not been confirmed or
enabled by this release preparation.

## Technical Documentation

| Resource | Description |
| --- | --- |
| [CORA Technical Reference Manual](docs/manuals/CORA_Technical_Reference_Manual.md) · [PDF](docs/manuals/CORA_Technical_Reference_Manual.pdf) | Architecture, contracts, provider boundaries, verification, and release scope. |
| [CORA User and Operator Guide](docs/manuals/CORA_User_and_Operator_Guide.md) · [PDF](docs/manuals/CORA_User_and_Operator_Guide.pdf) | Practical offline operation, governance, and operator safety. |
| [Cloud–HPC Workload Adaptation Best Practices](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.md) · [Word](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.docx) · [PDF](docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.pdf) | Current best-practices guide; retained unchanged for this README refresh. A more comprehensive independent handbook is planned separately. |
| [Architecture documentation](docs/architecture.md) · [Semantic contracts](docs/architecture/SEMANTIC_CONTRACTS.md) | Detailed six-plane architecture and workload meaning. |
| [Installation](docs/installation.md) · [Kubernetes setup](docs/kubernetes_setup.md) · [Configuration](docs/configuration.md) | Onboarding, infrastructure access, target configuration, and validation boundaries. |
| [External P0-C bundle](docs/p0c_external_bundle.md) | Approved external source/artifact contract without a public shortcut around readiness. |
| [Webinar runner README](demo/p0c/runbook/README.md) · [Command reference](demo/p0c/runbook/COMMAND_REFERENCE.md) | Exact recovered operation sequence and safe rehearsal interface. |
| [Artifact adaptation](docs/artifact_adaptation.md) · [Governance](docs/governance.md) · [Slurm execution](docs/slurm_execution.md) | Target-native adaptation, authorization, and provider execution. |
| [Security](docs/security.md) · [Limitations](docs/limitations.md) · [Third-party notices](THIRD_PARTY_NOTICES.md) | Release safety, claim boundaries, and dependency/licensing context. |

## MINERVA Webinar — 23–24 November 2026

Official event context: [MINERVA — Bridging Cloud and HPC for AI: Intelligent
Workload Placement and Orchestration](https://minerva4ai.eu/event/bridging-cloud-and-hpc-for-ai-intelligent-workload-placement-and-orchestration/).
The repository records the event page and presentation PDFs; public recording
links remain pending. Presenter-access Microsoft Teams URLs are intentionally
not published.

### Day 1 — Cloud–HPC Convergence

The first day introduces cloud and HPC computational environments, workload
portability, resource adaptation, and infrastructure convergence. Read the
[Day 1 presentation](docs/webinar/MINERVA_Day1_Cloud_HPC.pdf).

**Recording:** public attendee-facing link pending official publication.

### Day 2 — CORA in Action

The second day presents CORA's architecture, intelligent resource adaptation,
governed execution, scientific verification, and practical demonstration. Read
the [Day 2 presentation](docs/webinar/MINERVA_Day2_CORA.pdf).

**Recording:** public attendee-facing link pending official publication.

The [webinar index](docs/webinar/index.md) and [media release-assets
catalogue](docs/webinar/RELEASE_ASSETS.md) separate repository-native preview
cards, source recordings held outside Git, review derivatives, and future
approved GitHub Release assets.

## Project, Licensing and Acknowledgments

CORA was developed within the **MINERVA project at Barcelona Supercomputing
Center**, with the Cloud–HPC workload adaptation, governance, and scientific
evidence boundaries documented in this repository. Institutional names, marks,
presentations, recordings, and final attribution wording remain subject to the
appropriate owner approvals.

The repository includes the existing [GNU GPLv3 license](LICENSE). That
license does not silently extend to separately licensed dependencies, models,
datasets, slides, recordings, or logos; review [third-party notices](THIRD_PARTY_NOTICES.md).
For citation, use only the final owner-approved author list, affiliation,
repository URL, DOI, and funding identifiers. This candidate intentionally does
not invent them.

Before publication, review the [security and governance guidance](docs/security.md),
[release limitations](docs/limitations.md), [reproducibility boundary](docs/reproducibility.md),
and [publication support matrix](docs/publication/P0_SUPPORT_MATRIX.md). The
current public tree contains no credentials, private infrastructure details,
remote run directories, or unapproved video assets.

No GitHub push, release creation, ownership transfer, GitHub Pages deployment,
or remote infrastructure operation is implied by this repository snapshot.
