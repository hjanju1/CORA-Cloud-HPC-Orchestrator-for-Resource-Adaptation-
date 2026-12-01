# Deployment boundary

Deployment is site-specific and is not performed by this candidate. A real
deployment needs a Kubernetes read-only source context, target Slurm policy,
approved storage and transfer paths, a compatible container runtime, an
operator-supplied artifact, and a human-reviewed execution plan.

The repository's manifests are reference workload inputs. They are not a
request to create a workload. Review namespaces, identities, volumes, image
references, resource requests, and runtime policies before using any manifest
with a real cluster.

The safe publication validation path remains local and offline. No CI or
documentation workflow in this candidate is configured to deploy, upload, or
publish automatically.
