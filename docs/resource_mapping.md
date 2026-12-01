# Resource mapping

Resource mapping is a typed planning step between source semantics and a
target capability passport. It accounts for CPU, memory, task count, topology,
collective support, storage, and runtime constraints. It produces candidate
architectures and a feasibility result; it does not silently select one.

Candidate selection is a separate human decision. The selected candidate is
bound into an `ExecutionBlueprint` whose canonical SHA-256 changes whenever a
material resource, topology, artifact, output, launch, or verification field
changes.

The declared MN5 profile is an example of target policy input. It is not a
live capacity measurement and cannot by itself establish that a target is
ready for a run.
