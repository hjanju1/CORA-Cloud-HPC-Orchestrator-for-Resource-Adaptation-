"""Generic orchestration contracts for independently indexed workloads.

This package is deliberately separate from the P0-C coordinated-rank path.  It
contains no Kubernetes or Slurm side effects; it produces validated plans and
evidence that a provider and the existing governance layer can consume.
"""

from .indexed import (
    INDEXED_ORCHESTRATION_SCHEMA,
    IndexedCompletionRecord,
    IndexedCompletionStatus,
    IndexedExecutionOrigin,
    IndexedScientificVerification,
    IndexedTaskPlan,
    IndexedTaskSpec,
    IndexedWorkloadContract,
    build_indexed_contract_from_snapshot,
    build_indexed_task_plan,
    indexed_contract_hash,
    indexed_task_plan_hash,
    verify_indexed_results,
)
from .dynamic import (
    DynamicAssignmentManifest,
    DynamicInputItem,
    DynamicInputManifest,
    DynamicWorkerAssignment,
    build_dynamic_assignment_manifest,
    dynamic_assignment_manifest_hash,
    dynamic_input_manifest_hash,
    materialize_dynamic_partition,
    materialize_jsonl_input,
    validate_dynamic_assignment_manifest,
    verify_dynamic_worker_results,
)

__all__ = [
    "INDEXED_ORCHESTRATION_SCHEMA",
    "IndexedCompletionRecord",
    "IndexedCompletionStatus",
    "IndexedExecutionOrigin",
    "IndexedScientificVerification",
    "IndexedTaskPlan",
    "IndexedTaskSpec",
    "IndexedWorkloadContract",
    "build_indexed_contract_from_snapshot",
    "build_indexed_task_plan",
    "indexed_contract_hash",
    "indexed_task_plan_hash",
    "verify_indexed_results",
    "DynamicAssignmentManifest",
    "DynamicInputItem",
    "DynamicInputManifest",
    "DynamicWorkerAssignment",
    "build_dynamic_assignment_manifest",
    "dynamic_assignment_manifest_hash",
    "dynamic_input_manifest_hash",
    "materialize_dynamic_partition",
    "materialize_jsonl_input",
    "validate_dynamic_assignment_manifest",
    "verify_dynamic_worker_results",
]
