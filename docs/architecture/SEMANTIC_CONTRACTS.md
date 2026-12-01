# CORA Semantic Contracts

P0-D freezes experimentally established workload semantics as
`cora.semantic/v1` machine-readable contracts. These files are ground truth;
they do not perform observation, inference, scheduling, or target mapping.

The semantic core is deliberately orthogonal. A summary class is useful for
review, but CORA decisions must be driven by semantic properties and
capability constraints, not fixture names.

## Cross-workload matrix

| Dimension | P0-A | P0-B | P0-C |
|---|---|---|---|
| Summary class | `FIXED_INDEPENDENT` | `DYNAMIC_INDEPENDENT` | `STATIC_COLLECTIVE` |
| Decomposition | `FIXED_PARTITIONS` | `DYNAMIC_ITEMS` | `RANK_TOPOLOGY` |
| Fixed fixture cardinality | 32 | No intrinsic fixed count | 2 |
| Dependency | `INDEPENDENT` | `INDEPENDENT` | `DEPENDENT` |
| Coordination | `NONE` | `NONE` | `COLLECTIVE` |
| Synchronization | `NONE` | `NONE` | `STEP_SYNCHRONIZED` |
| Independent partitionability | YES | YES | NO |
| Rank topology required | NO | NO | YES |
| Coordinated startup | NO | NO | YES |
| Collective communication | NO | NO | YES |
| Independent scheduler units | `SEMANTICALLY_FEASIBLE` | `SEMANTICALLY_FEASIBLE` | `SEMANTICALLY_INFEASIBLE` |
| Coordinated multi-rank execution | `NOT_REQUIRED` | `NOT_REQUIRED` | `REQUIRED` |

## Semantic facts and fixture metadata

Intrinsic requirements are represented in dimensions such as dependency,
coordination, partitionability, rank topology, and completion/failure
semantics. Experimental values are explicitly kept under decomposition or
`fixture_metadata`.

- P0-A's 32 logical partitions and 3,125 passages per partition describe the
  frozen experiment; independence is the semantic fact. The 32 partitions do
  not require 32 scheduler units.
- P0-B has dynamic runtime cardinality. The observed 137- and 7-prompt runs
  are fixture instances, not an intrinsic fixed count. Batching is an execution
  optimization, not semantic dependence.
- P0-C requires a coherent rank topology and coordinated participation. Its
  world-size-2 value is a fixture value, not a universal CORA constant.

`semantic structure != physical execution architecture`. One semantic
contract may admit multiple target-native execution architectures. The
contracts do not prescribe Kubernetes objects, Slurm directives, array sizes,
or physical memory topology.

## HPC constraints

P0-A and P0-B can be realized with independent scheduler units, and neither
requires coordinated multi-rank execution. P0-C cannot be semantically
realized as an independent scheduler array: it requires coordinated multi-rank
execution and collective communication. The future Slurm realization is not
implemented here.

## Provenance and boundary

P0-B and P0-C point to their frozen local handovers and evidence packages.
P0-A is a historical/frozen reference-only semantic fixture. No historical
repository is an input dependency. Platform-specific execution details remain
provenance or fixture evidence, never semantic-core requirements.

There is intentionally no production code under `src/`, no WorkloadIR, and no
workload-name dispatch. A future CORA implementation must compare inferred
semantic dimensions against these contracts rather than branch on names such
as `msmarco` or `llm`.
