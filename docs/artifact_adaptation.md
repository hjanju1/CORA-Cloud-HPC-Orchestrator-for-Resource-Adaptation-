# Artifact adaptation

Artifact adaptation is separate from semantic planning. CORA discovers an
artifact manifest, resolves a target plan, and binds the exact artifact
identity into later preparation and staging records.

For the MN5/Slurm boundary, the code models an operator-supplied OCI archive,
local conversion to SIF, digest verification, target staging, and target-side
verification. The candidate does not include the archive, a SIF, private model
weights, or remote staging evidence.

The supported public workflow is therefore a contract and governance path:

1. supply a locally controlled artifact;
2. verify the declared path, size, digest, and inspection evidence;
3. create a new run-bound preparation request;
4. review a separate preparation authorization;
5. perform conversion only where the approved provider boundary permits it;
6. verify the resulting digest before any staging action.

Absent evidence or a mismatched binding is a blocker. Artifact adaptation is
not live Pod migration and does not transfer process state or RAM/register
contents.
