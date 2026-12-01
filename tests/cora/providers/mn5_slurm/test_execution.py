from __future__ import annotations

import pytest

from cora.core import ApprovalDecision
from cora.core.models import ApprovalRecord
from cora.providers.mn5_slurm.commands import (
    CommandPolicyError,
    build_mkdir_command,
    build_runtime_build_help_command,
    build_sbatch_submit_command,
    build_squeue_command,
    validate_mutating_command,
)
from cora.providers.mn5_slurm.execution import parse_job_id, parse_sha256sum
from cora.providers.mn5_slurm.models import ProviderValidationReport, ValidationStatus
from cora.providers.mn5_slurm.validation import (
    ActionAuthorizationStatus,
    ProviderAction,
    authorize_execution_action,
)

def test_mutation_commands_are_structured_and_path_bounded():
    assert build_mkdir_command(("/gpfs/scratch/project/cora",)) == (
        "mkdir", "-p", "/gpfs/scratch/project/cora"
    )
    assert build_sbatch_submit_command("/gpfs/scratch/project/cora/job.sbatch") == (
        "sbatch", "/gpfs/scratch/project/cora/job.sbatch"
    )
    assert build_runtime_build_help_command("/apps/GPP/SINGULARITY/4.1.5/bin/singularity")[-2:] == (
        "build", "--help"
    )
    with pytest.raises(CommandPolicyError):
        validate_mutating_command(("sh", "-c", "mkdir -p /tmp"))
    with pytest.raises(CommandPolicyError):
        build_mkdir_command(("/gpfs/scratch/../escape",))


def test_job_and_remote_digest_parsers_fail_closed():
    assert parse_job_id("Submitted batch job 123456\n") == "123456"
    digest = "a" * 64
    assert parse_sha256sum(f"{digest}  /gpfs/file\n", "/gpfs/file") == digest
    with pytest.raises(ValueError):
        parse_job_id("submission rejected\n")
    with pytest.raises(ValueError):
        parse_sha256sum(f"{digest}  /gpfs/other\n", "/gpfs/file")


def test_submit_once_preserves_rejection_result_without_retry():
    from cora.providers.mn5_slurm.execution import MN5ExecutionActions
    from cora.providers.mn5_slurm.models import MN5ProviderConfig

    class RejectingMutation:
        def run(self, argv):
            from cora.providers.mn5_slurm.models import RemoteCommandResult
            return RemoteCommandResult(
                argv=tuple(argv),
                return_code=1,
                stderr="submission rejected",
            )

    actions = MN5ExecutionActions(MN5ProviderConfig())
    actions.control_mutation = RejectingMutation()
    result = actions.submit_once("/gpfs/scratch/cora/revised_job.sbatch")
    assert result.status is ValidationStatus.BLOCKED
    assert result.stderr == "submission rejected"


def test_submit_authorization_requires_all_integrity_gates(blueprint, timestamp):
    approval = ApprovalRecord(
        blueprint_id=blueprint.blueprint_id,
        blueprint_hash=blueprint.canonical_hash,
        decision=ApprovalDecision.APPROVED,
        approved_or_rejected_by="human",
        decided_at=timestamp,
        reason="explicit test approval",
    )
    report = ProviderValidationReport(
        target_id="mn5",
        status=ValidationStatus.PASS,
        connection_status="CONNECTED_READ_ONLY",
        scheduler_status="VERIFIED",
        container_runtime_status="VERIFIED",
        storage_status="VERIFIED",
        coordinated_rank_status="VERIFIED",
        dry_validation_status="UNAVAILABLE",
        validated_at=timestamp,
    )
    blocked = authorize_execution_action(
        ProviderAction.SUBMIT_JOB,
        blueprint=blueprint,
        approval=approval,
        provider_validation=report,
        source_oci_hash_verified=True,
        staging_root_verified=True,
        target_paths_verified=True,
        remote_oci_hash_verified=True,
        sif_verified=False,
        rendered_script_valid=True,
        remote_script_hash_equal=False,
    )
    assert blocked.status is ActionAuthorizationStatus.BLOCKED
    assert {"SIF_HASH_NOT_VERIFIED", "REMOTE_SCRIPT_HASH_MISMATCH"} <= set(blocked.reasons)
