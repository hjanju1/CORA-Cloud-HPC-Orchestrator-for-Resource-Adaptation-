# Workload discovery

The Kubernetes source adapter is read-only. It normalizes an explicitly
selected workload into a `CloudWorkloadSnapshot` without retaining raw client
objects as the core model. The adapter captures controller identity, Pods,
containers, resources, selected environment metadata, volumes, services, and
bounded provenance.

The production adapter requires an explicit Kubernetes client configuration.
Fixture clients are used by offline tests. Discovery alone does not establish
application semantics: controller shape, replica count, and environment hints
can be incomplete or contradictory.

The live CLI separates `connect`, `observe`, and `analyze`. A source read is
not a mutation, but a live connection still requires an operator-selected
context and should be reviewed before use.
