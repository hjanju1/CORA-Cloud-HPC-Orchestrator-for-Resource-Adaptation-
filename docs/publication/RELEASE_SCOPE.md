# Core-first v0.1.0 release scope

This snapshot is a fresh publication tree derived from the validated CORA
release candidate without transferring its Git history. It retains the
workload-agnostic framework, six architectural planes, semantic contracts,
resource planning, governance, artifact adaptation, provider execution,
verification, reporting, tests, manuals, webinar slides, and sanitized
scientific evidence.

The executable P0-B and P0-C application/container environments are excluded
from this release. They were removed as a complete tree, including their
Dockerfiles, requirements and locks, application entry points, model
materialization scripts, Kubernetes manifests, workload fixtures, and example
verifiers. Their third-party ML dependencies require a separate security
remediation and genuine local workload qualification. They are deferred, not
silently reclassified as core capabilities.

The core snapshot retains workload descriptions, semantic contracts, generic
orchestration paths, and the historical P0-C certification summary where
these do not require the deferred stacks. Historical certification and the
offline replay are evidence about the recorded run and local fixture; they are
not a fresh infrastructure-connected execution of this public snapshot.

The populated `.cora-operator.env` is ignored and must never be committed.
`.cora-operator.env.example` contains placeholders only. This preparation did
not publish to GitHub or upload to any remote service.

The populated `.cora-operator.env` is ignored and must never be committed.
`.cora-operator.env.example` contains placeholders only. This preparation did
not publish to GitHub or upload to any remote service.
