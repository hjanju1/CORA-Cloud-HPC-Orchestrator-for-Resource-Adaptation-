"""Platform-neutral verification evidence and replay contracts."""

from .portable import (
    RankTopologyEvidence,
    build_rank_topology_evidence,
    compare_distributed_semantics,
    portable_scientific_verification,
    portable_topology_check,
)
from .recertification import (
    CORA05BRecertificationRecord,
    VerificationContractApprovalRecord,
    assert_recertification_hash,
    recertification_hash,
)

__all__ = [
    "RankTopologyEvidence",
    "build_rank_topology_evidence",
    "compare_distributed_semantics",
    "portable_scientific_verification",
    "portable_topology_check",
    "CORA05BRecertificationRecord",
    "VerificationContractApprovalRecord",
    "assert_recertification_hash",
    "recertification_hash",
]
