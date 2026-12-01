"""Generic, append-only CORA evidence reporting and certification."""

from .certification import certify_collected_run
from .artifact_verification import (
    ExecutionArtifactVerification,
    VerifiedRemoteArtifact,
    assert_artifact_verification_hash,
    artifact_verification_hash,
    verify_remote_execution_artifacts,
)
from .collector import CollectedRunEvidence, collect_run_evidence
from .mapping_analysis import analyze_mapping, analyze_mapping_fixture
from .models import (
    CertificationManifest,
    CertificationStatus,
    CORAReport,
    EvidenceIndex,
    ReportVisibility,
    assert_report_hash,
    report_hash,
)
from .report_generator import (
    ReportBundle,
    generate_report_bundle,
    inspect_latest_report,
)

__all__ = [
    "CORAReport",
    "ExecutionArtifactVerification",
    "CertificationManifest",
    "CertificationStatus",
    "CollectedRunEvidence",
    "EvidenceIndex",
    "ReportBundle",
    "ReportVisibility",
    "VerifiedRemoteArtifact",
    "analyze_mapping",
    "analyze_mapping_fixture",
    "assert_artifact_verification_hash",
    "assert_report_hash",
    "certify_collected_run",
    "collect_run_evidence",
    "generate_report_bundle",
    "inspect_latest_report",
    "report_hash",
    "artifact_verification_hash",
    "verify_remote_execution_artifacts",
]
