from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.core import ExecutionMode
from cora.core.models import ExecutionBlueprint
from cora.interfaces.hpc import HPCProvider
from cora.core import ArtifactAction
from cora.providers.mn5_slurm.artifacts import (
    build_unresolved_artifact_plan,
    plan_artifact_materialization,
)
from cora.providers.mn5_slurm.commands import (
    CommandPolicyError,
    build_association_command,
    build_container_import_diagnostic_command,
    build_home_metadata_commands,
    build_runtime_exec_help_command,
    validate_read_only_command,
)
from cora.providers.mn5_slurm.discovery import discover_live_capabilities
from cora.providers.mn5_slurm.models import (
    MN5ProviderConfig,
    ArtifactMaterializationRequest,
    ContainerLaunchContract,
    ProviderExecutionPlan,
    RemoteCommandResult,
    ValidationStatus,
)
from cora.providers.mn5_slurm.provider import MN5SlurmProvider, ProviderActionBlocked
from cora.providers.mn5_slurm.renderer import render_slurm_script
from cora.providers.mn5_slurm.validation import validate_rendered_script
from cora.providers.mn5_slurm.validation import (
    ActionAuthorizationStatus,
    ProviderAction,
    authorize_provider_action,
)


NOW = datetime(2026, 10, 26, 15, 0, tzinfo=timezone.utc)
ROOT = Path(__file__).parents[4]


class FakeTransport:
    def __init__(self, *, runtime: str = "singularity") -> None:
        self.calls: list[tuple[str, ...]] = []
        self.runtime = runtime

    def run(self, argv, *, allow_test_only=False, input_text=None):
        command = tuple(argv)
        self.calls.append(command)
        if command == ("hostname",):
            return RemoteCommandResult(argv=command, return_code=0, stdout="mn5-login\n")
        if command == ("id", "-un"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="operator\n")
        if command == ("pwd",):
            return RemoteCommandResult(argv=command, return_code=0, stdout="/<HPC_OPERATOR_HOME>\n")
        if command == ("sinfo", "--version"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="slurm 24.05\n")
        if command == ("sinfo",):
            return RemoteCommandResult(argv=command, return_code=0, stdout="gpp* up\n")
        if command == ("scontrol", "show", "partition"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="PartitionName=gpp Default=YES State=UP\n")
        if command == ("scontrol", "show", "config"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="MaxTasksPerNode=512\n")
        if command == ("sbatch", "--version"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="slurm 24.05\n")
        if command == ("srun", "--version"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="slurm 24.05\n")
        if command == ("singularity", "--version"):
            return RemoteCommandResult(
                argv=command,
                return_code=0 if self.runtime == "singularity" else 1,
                stdout="singularity-ce version 4.1\n" if self.runtime == "singularity" else "",
            )
        if command == ("apptainer", "--version"):
            return RemoteCommandResult(
                argv=command,
                return_code=0 if self.runtime == "apptainer" else 1,
                stdout="apptainer version 1.3\n" if self.runtime == "apptainer" else "",
            )
        if command == ("df", "-P", "-h"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="Filesystem Size Used Avail Use% Mounted on\n")
        if command[:3] == ("df", "-P", "-h"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="gpfs_home 100T 10T 90T 10% /gpfs/home\n")
        if command[0] == "test":
            return RemoteCommandResult(argv=command, return_code=0)
        if command[:2] == ("stat", "-c"):
            value = {"%F": "directory\n", "%a": "700\n", "%U:%G": "operator:users\n"}[command[2]]
            return RemoteCommandResult(argv=command, return_code=0, stdout=value)
        if command[0] == "sacctmgr":
            return RemoteCommandResult(argv=command, return_code=0, stdout="operator|account||default_qos|qos_a,qos_b\n")
        raise AssertionError(f"unexpected command: {command}")


def declared_passport():
    profile = load_declared_target_profile(ROOT / "config" / "targets" / "mn5_declared.yaml")
    return normalize_target_capability(profile, captured_at=NOW).passport


def ready_plan(*, rank_count: int = 2, image: str = "/target/cora.sif", port: int = 29500) -> ProviderExecutionPlan:
    return ProviderExecutionPlan(
        target_id="generic-target",
        candidate_id="candidate-generic",
        execution_mode=ExecutionMode.EXECUTION,
        scheduler_shape="coordinated allocation",
        nodes=rank_count,
        tasks=rank_count,
        tasks_per_node=1,
        cpus_per_task=4,
        memory="6Gi",
        rank_count=rank_count,
        application_launcher="COORDINATED_RANK_LAUNCHER",
        container_runtime="singularity",
        container_runtime_version="4.1",
        container_reference=image,
        input_references=("/target/data/train.jsonl",),
        output_reference="/target/results",
        account="acct",
        partition="cpu",
        environment_mapping={"MASTER_PORT": str(port)},
        application_command=("python", "-m", "app.train"),
        artifact_plan_id="artifacts-generic",
        validation_status=ValidationStatus.PASS,
        master_port=port,
        rendezvous_address_source="first allocated hostname",
        experiment_placement_policy="CROSS_NODE_ONE_RANK_PER_NODE",
    )


def test_provider_satisfies_hpc_provider_protocol():
    provider = MN5SlurmProvider(declared_passport(), config=MN5ProviderConfig())
    assert isinstance(provider, HPCProvider)


def test_missing_endpoint_is_blocked_without_transport_call():
    transport = FakeTransport()
    passport, report = discover_live_capabilities(
        declared_passport(), MN5ProviderConfig(), transport, captured_at=NOW
    )
    assert report.status is ValidationStatus.BLOCKED
    assert report.connection_status == "UNAVAILABLE"
    assert "MN5_ENDPOINT_UNAVAILABLE" in report.unresolved_findings
    assert passport.verification_status == "UNVERIFIED"
    assert transport.calls == []


def test_read_only_capability_discovery_reconciles_live_facts():
    transport = FakeTransport(runtime="apptainer")
    passport, report = discover_live_capabilities(
        declared_passport(),
        MN5ProviderConfig(host="operator-configured.example", target_staging_root="/target/stage"),
        transport,
        captured_at=NOW,
    )
    assert report.status is ValidationStatus.PASS
    assert report.connection_status == "CONNECTED_READ_ONLY"
    assert passport.verification_status == "LIVE_READ_ONLY_VERIFIED"
    assert passport.scheduler == ("SLURM",)
    assert passport.container_runtime == ("APPTAINER",)
    assert report.account == "account"
    assert report.default_qos == "default_qos"
    assert report.default_partition == "gpp"
    assert report.slurm_version == "slurm 24.05"
    assert report.staging_root_status == "OBSERVED_EXISTS_READ_ONLY"
    assert not any(command[:2] == ("sbatch", "--test-only") for command in transport.calls)


def test_command_policy_rejects_mutation_and_shell_text():
    with pytest.raises(CommandPolicyError):
        validate_read_only_command(("rm", "-rf", "/tmp/x"))
    with pytest.raises(CommandPolicyError):
        validate_read_only_command(("hostname; rm",))
    assert validate_read_only_command(("scontrol", "show", "config")) == ("scontrol", "show", "config")


def test_squeue_pipe_format_is_allowlisted_as_literal_data():
    assert validate_read_only_command(
        ("squeue", "-h", "-j", "48097833", "-o", "%T|%R|%N|%M")
    )[-1] == "%T|%R|%N|%M"


def test_container_diagnostic_commands_are_fixed_and_bounded():
    binary = "/apps/GPP/SINGULARITY/4.1.5/bin/singularity"
    image = "/gpfs/scratch/cora/image.sif"
    assert build_runtime_exec_help_command(binary)[1:] == ("exec", "--help")
    diagnostic = build_container_import_diagnostic_command(binary, image, "/opt/cora")
    assert diagnostic[1:5] == ("exec", "--containall", "--pwd", "/opt/cora")
    assert diagnostic[-3] == "python3"
    with pytest.raises(CommandPolicyError):
        build_container_import_diagnostic_command(binary, image, "/opt/../escape")


def test_account_and_home_queries_are_bounded_read_only_commands():
    assert build_association_command("operator")[0] == "sacctmgr"
    commands = build_home_metadata_commands("/<HPC_HOME>")
    assert any(command[:3] == ("df", "-P", "-h") for command in commands)
    assert len(commands) == 8
    with pytest.raises(CommandPolicyError):
        build_association_command("user;touch")


def test_renderer_is_deterministic_and_rank_generic():
    first = render_slurm_script(ready_plan(rank_count=2))
    second = render_slurm_script(ready_plan(rank_count=2))
    four = render_slurm_script(ready_plan(rank_count=4))
    assert first.status is ValidationStatus.PASS
    assert first.script == second.script
    assert first.script_sha256 == second.script_sha256
    assert first.script_sha256 != four.script_sha256
    assert 'WORLD_SIZE="${SLURM_NTASKS}"' in first.script
    assert 'RANK="${SLURM_PROCID}"' in first.script
    assert 'LOCAL_RANK="${SLURM_LOCALID}"' in first.script
    assert "RANK=0" not in first.script
    assert "RANK=1" not in first.script


def test_p0c_single_node_two_rank_renderer_preserves_dynamic_rank_contract():
    plan = ready_plan(rank_count=2).model_copy(update={
        "nodes": 1,
        "tasks_per_node": 2,
        "experiment_placement_policy": "SINGLE_NODE_TWO_RANKS",
        "semantic_cross_node_requirement": False,
    })
    rendered = render_slurm_script(plan)
    assert rendered.status is ValidationStatus.PASS
    assert "#SBATCH --nodes=1" in rendered.script
    assert "#SBATCH --ntasks=2" in rendered.script
    assert "#SBATCH --ntasks-per-node=2" in rendered.script
    assert 'WORLD_SIZE="${SLURM_NTASKS}"' in rendered.script
    assert 'RANK="${SLURM_PROCID}"' in rendered.script
    assert 'LOCAL_RANK="${SLURM_LOCALID}"' in rendered.script


def test_renderer_reproduces_container_working_directory_without_shell_cd():
    plan = ready_plan().model_copy(update={
        "container_launch_contract": ContainerLaunchContract(
            working_directory="/opt/cora",
            executable="python",
            arguments=("-m", "app.train"),
            provenance=("OCI_CONFIG:WorkingDir=/opt/cora",),
        )
    })
    rendered = render_slurm_script(plan)
    assert rendered.status is ValidationStatus.PASS
    assert "exec --containall --pwd /opt/cora" in (rendered.script or "")
    assert "sh -c" not in (rendered.script or "")


def test_renderer_validation_rejects_source_path_leakage():
    plan = ready_plan()
    script = (render_slurm_script(plan).script or "") + "\n# /var/lib/cloud-hpc/source-only\n"
    findings = validate_rendered_script(script, plan)
    assert any(item.startswith("SOURCE_OR_SECRET_LEAK") for item in findings)


def test_unresolved_artifact_plan_is_non_mutating_and_blocked():
    plan = build_unresolved_artifact_plan(target_id="mn5", created_at=NOW)
    assert plan.status.value == "BLOCKED"
    assert plan.items == ()
    assert "SOURCE_CONTAINER_MATERIALIZATION_UNRESOLVED" in plan.unresolved_artifacts


def test_generic_artifact_materialization_plan_is_concrete_only_when_prerequisites_hold():
    requests = (
        ArtifactMaterializationRequest(
            artifact_id="dataset",
            logical_name="training data",
            source_reference="repository-relative/data.jsonl",
            digest="a" * 64,
            action=ArtifactAction.STAGE_PRIVATE,
            target_subpath="data/data.jsonl",
            integrity_status="SHA256_KNOWN",
        ),
        ArtifactMaterializationRequest(
            artifact_id="image",
            logical_name="runtime image",
            source_reference="oci://image@sha256:abc",
            digest="sha256:abc",
            action=ArtifactAction.CONVERT_CONTAINER,
            target_subpath="containers/image.sif",
            integrity_status="SOURCE_DIGEST_KNOWN",
        ),
    )
    blocked = plan_artifact_materialization(
        requests,
        target_id="generic-target",
        target_staging_root="/target/stage",
        created_at=NOW,
    )
    assert blocked.status.value == "BLOCKED"
    assert "SOURCE_CONTAINER_MATERIALIZATION_AVAILABLE" in blocked.unresolved_artifacts
    ready = plan_artifact_materialization(
        requests,
        target_id="generic-target",
        target_staging_root="/target/stage",
        source_container_materialization_available=True,
        container_runtime_verified=True,
        created_at=NOW,
    )
    assert ready.status.value == "RESOLVED"
    assert ready.items[0].artifact_id == "dataset"
    assert ready.items[0].target_reference == "/target/stage/data/data.jsonl"


def test_provider_preparation_preserves_blockers_and_does_not_render():
    provider = MN5SlurmProvider(declared_passport(), config=MN5ProviderConfig())
    plan = provider.prepare(_blueprint())
    assert plan.validation_status is ValidationStatus.BLOCKED
    assert "MN5_ENDPOINT_UNAVAILABLE" in plan.unresolved_requirements
    assert provider.render(plan).status is ValidationStatus.BLOCKED


def test_mutating_provider_actions_are_blocked():
    provider = MN5SlurmProvider(declared_passport(), config=MN5ProviderConfig())
    blueprint = _blueprint()
    with pytest.raises(ProviderActionBlocked):
        provider.submit(blueprint)
    with pytest.raises(ProviderActionBlocked):
        provider.cancel("job-id")


def test_action_authorization_is_separate_and_blocked_in_cora_05a():
    provider = MN5SlurmProvider(declared_passport(), config=MN5ProviderConfig())
    report = provider.discover_capabilities(captured_at=NOW)
    result = authorize_provider_action(
        ProviderAction.SUBMIT_JOB,
        execution_mode=ExecutionMode.ADVISORY,
        exact_human_approval=True,
        provider_validation=report,
        artifacts=build_unresolved_artifact_plan(target_id="mn5", created_at=NOW),
    )
    assert result.status is ActionAuthorizationStatus.BLOCKED
    assert "EXECUTION_MODE_NOT_EXECUTION" in result.reasons
    assert "CORA05A_ACTION_NOT_PERMITTED" in result.reasons


def _blueprint() -> ExecutionBlueprint:
    from cora.core import FeasibilityResult, FeasibilityStatus, HPCArchitectureCandidate

    selected = HPCArchitectureCandidate(
        candidate_id="candidate-provider-test",
        scheduler_shape="coordinated allocation",
        scheduler_units=1,
        application_launcher="COORDINATED_RANK_LAUNCHER",
        rank_count=2,
        rationale="Provider boundary test candidate.",
    )
    result = FeasibilityResult(
        status=FeasibilityStatus.FEASIBLE,
        candidate_id=selected.candidate_id,
        validated_at=NOW,
        validator_version="test/v1",
    )
    return ExecutionBlueprint(
        blueprint_id="blueprint-provider-test",
        workload_snapshot_id="snapshot-provider-test",
        source_capability_passport_id="source-provider-test",
        target_capability_passport_id="target-provider-test",
        artifact_manifest_id="artifact-provider-test",
        selected_candidate=selected,
        feasibility_result=result,
        execution_mode=ExecutionMode.EXECUTION,
        created_at=NOW,
        created_by="provider-test",
    )
