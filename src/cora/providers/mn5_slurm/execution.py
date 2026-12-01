"""Bounded CORA-05B target actions for the approved MN5 execution plan."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .commands import (
    build_cat_command,
    build_mkdir_command,
    build_runtime_build_help_command,
    build_runtime_exec_help_command,
    build_runtime_inspect_command,
    build_runtime_inspect_option_command,
    build_sif_list_command,
    build_container_import_diagnostic_command,
    build_container_environment_diagnostic_command,
    build_container_output_bind_diagnostic_command,
    build_container_output_preflight_command,
    build_directory_inventory_command,
    build_remote_stat_command,
    build_sha256_command,
    build_sbatch_submit_command,
    build_sbatch_submit_stdin_command,
    build_sbatch_test_only_command,
    build_exclusive_private_mkdir_command,
    build_private_directory_chmod_command,
    build_scontrol_job_command,
    build_squeue_command,
    build_sacct_command,
    build_historical_sacct_command,
    build_sacct_application_steps_command,
    build_singularity_build_command,
    build_remove_diagnostic_command,
    build_remove_output_preflight_command,
)
from .models import MN5ProviderConfig, RemoteCommandResult, ValidationStatus
from .transport import MN5SSHMutationTransport, MN5SSHTransport, MN5TransferTransport, ProviderAccessUnavailable


class ActionExecutionResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    action: str = Field(min_length=1)
    status: ValidationStatus
    argv: tuple[str, ...] = ()
    return_code: int | None = None
    stdout: str = ""
    stderr: str = ""
    started_at: datetime
    finished_at: datetime
    details: dict[str, str] = Field(default_factory=dict)

    @field_validator("started_at", "finished_at")
    @classmethod
    def _validate_timestamps(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("action timestamps must be timezone-aware")
        return value.astimezone(timezone.utc)


class SchedulerObservation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    job_id: str = Field(min_length=1)
    squeue: ActionExecutionResult
    sacct: ActionExecutionResult
    scontrol: ActionExecutionResult
    observed_at: datetime


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_sha256sum(stdout: str, expected_path: str) -> str:
    line = next((line for line in stdout.splitlines() if line.strip()), "")
    match = re.fullmatch(r"([0-9a-f]{64})\s+[* ](.+)", line.strip())
    if not match or match.group(2) != expected_path:
        raise ValueError(f"unexpected sha256sum output for {expected_path!r}: {stdout!r}")
    return match.group(1)


def parse_job_id(stdout: str) -> str:
    match = re.search(r"Submitted batch job ([0-9]+)", stdout)
    if not match:
        raise ValueError(f"unable to parse Slurm job ID: {stdout!r}")
    return match.group(1)


class MN5ExecutionActions:
    """Exact-file and allowlisted-command actions; no retry policy is embedded."""

    def __init__(self, config: MN5ProviderConfig) -> None:
        self.config = config
        self.control_read = MN5SSHTransport(config)
        self.control_mutation = MN5SSHMutationTransport(config, timeout=3600)
        self.transfer = MN5TransferTransport(config, timeout=3600)

    @staticmethod
    def _result(action: str, started: datetime, result: RemoteCommandResult, *, details: dict[str, str] | None = None) -> ActionExecutionResult:
        return ActionExecutionResult(
            action=action,
            status=ValidationStatus.PASS if result.return_code == 0 else ValidationStatus.BLOCKED,
            argv=result.argv,
            return_code=result.return_code,
            stdout=result.stdout,
            stderr=result.stderr,
            started_at=started,
            finished_at=datetime.now(timezone.utc),
            details=details or {},
        )

    def create_directories(self, paths: tuple[str, ...]) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(build_mkdir_command(paths))
        if result.return_code == 0:
            for path in paths:
                check = self.control_read.run(("test", "-d", path))
                if check.return_code != 0:
                    return self._result("CREATE_TARGET_DIRECTORY", started, check, details={"missing_path": path})
        return self._result("CREATE_TARGET_DIRECTORY", started, result)

    def create_private_output_directory(self, path: str) -> ActionExecutionResult:
        """Create exactly one private output directory; an existing path fails."""

        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(build_exclusive_private_mkdir_command(path))
        if result.return_code == 0:
            check = self.control_read.run(("test", "-d", path))
            if check.return_code != 0:
                return self._result("CREATE_PRIVATE_OUTPUT_DIRECTORY", started, check, details={"path": path})
        return self._result("CREATE_PRIVATE_OUTPUT_DIRECTORY", started, result, details={"path": path, "mode": "700"})

    def normalize_private_output_directory(self, path: str) -> ActionExecutionResult:
        """Normalize one existing approved directory to exactly 0700."""

        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(build_private_directory_chmod_command(path))
        return self._result(
            "NORMALIZE_PRIVATE_OUTPUT_DIRECTORY_MODE",
            started,
            result,
            details={"path": path, "mode": "0700", "operation": "chmod"},
        )

    def remote_sha256(self, path: str) -> tuple[str, ActionExecutionResult]:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_sha256_command(path))
        action = self._result("REMOTE_SHA256", started, result)
        if result.return_code != 0:
            raise RuntimeError(action.stderr or "remote sha256sum failed")
        return parse_sha256sum(result.stdout, path), action

    def remote_test(self, flag: str, path: str) -> ActionExecutionResult:
        """Run one provider-allowlisted read-only filesystem predicate."""

        if flag not in {"-d", "-f", "-L", "-e", "-r", "-w", "-x"}:
            raise ValueError("unsupported remote filesystem predicate")
        started = datetime.now(timezone.utc)
        result = self.control_read.run(("test", flag, path))
        return self._result("REMOTE_TEST", started, result, details={"flag": flag, "path": path})

    def remote_stat(self, path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_remote_stat_command(path))
        return self._result("REMOTE_STAT", started, result, details={"path": path})

    def stage_file(self, local_path: Path, remote_path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.transfer.put(str(local_path), remote_path)
        return self._result("STAGE_ARTIFACT", started, result, details={
            "source_size_bytes": str(local_path.stat().st_size),
            "source_sha256": sha256_file(local_path),
            "remote_path": remote_path,
        })

    def runtime_build_help(self, binary: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_runtime_build_help_command(binary))
        return self._result("CONVERSION_SYNTAX_DISCOVERY", started, result)

    def runtime_exec_help(self, binary: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_runtime_exec_help_command(binary))
        return self._result("EXEC_WORKDIR_SYNTAX_DISCOVERY", started, result)

    def convert_container(self, binary: str, destination: str, source: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(build_singularity_build_command(
            binary, destination, source, source_scheme="oci-archive"
        ))
        return self._result("CONVERT_CONTAINER", started, result, details={
            "destination": destination,
            "source": source,
            "source_scheme": "oci-archive",
        })

    def inspect_sif(self, binary: str, sif_path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_runtime_inspect_command(binary, sif_path))
        return self._result("INSPECT_SIF", started, result)

    def inspect_sif_option(self, binary: str, sif_path: str, option: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_runtime_inspect_option_command(binary, sif_path, option))
        return self._result("INSPECT_SIF" + option.replace("-", "_"), started, result)

    def list_sif(self, binary: str, sif_path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_sif_list_command(binary, sif_path))
        return self._result("SIF_LIST", started, result)

    def container_import_diagnostic(
        self,
        binary: str,
        sif_path: str,
        working_directory: str | None = None,
    ) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_container_import_diagnostic_command(binary, sif_path, working_directory))
        return self._result("CONTAINER_IMPORT_DIAGNOSTIC", started, result)

    def container_environment_diagnostic(
        self,
        binary: str,
        sif_path: str,
        working_directory: str,
        environment: dict[str, str],
    ) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(
            build_container_environment_diagnostic_command(binary, sif_path, working_directory, environment)
        )
        return self._result("CONTAINER_ENVIRONMENT_DIAGNOSTIC", started, result)

    def container_output_bind_diagnostic(
        self,
        binary: str,
        sif_path: str,
        working_directory: str,
        host_output: str,
        environment: dict[str, str],
    ) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(
            build_container_output_bind_diagnostic_command(
                binary, sif_path, working_directory, host_output, environment
            )
        )
        return self._result(
            "CONTAINER_OUTPUT_BIND_DIAGNOSTIC",
            started,
            result,
            details={"host_output": host_output, "container_output": "/outputs"},
        )

    def container_output_preflight(
        self,
        binary: str,
        sif_path: str,
        working_directory: str,
        host_output: str,
        probe_filename: str,
        environment: dict[str, str],
    ) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(
            build_container_output_preflight_command(
                binary, sif_path, working_directory, host_output, probe_filename, environment
            )
        )
        return self._result(
            "CONTAINER_OUTPUT_PREFLIGHT",
            started,
            result,
            details={"host_output": host_output, "container_output": "/outputs", "probe_filename": probe_filename},
        )

    def cleanup_output_bind_diagnostic(self, path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(build_remove_diagnostic_command(path))
        return self._result(
            "CLEANUP_OUTPUT_BIND_DIAGNOSTIC",
            started,
            result,
            details={"diagnostic_path": path},
        )

    def cleanup_output_preflight(self, path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(build_remove_output_preflight_command(path))
        return self._result(
            "CLEANUP_OUTPUT_PREFLIGHT",
            started,
            result,
            details={"probe_path": path},
        )

    def inventory_directory(self, path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_directory_inventory_command(path))
        return self._result("INVENTORY_DIRECTORY", started, result, details={"path": path})

    def stage_script(self, local_path: Path, remote_path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.transfer.put(str(local_path), remote_path)
        return self._result("STAGE_SLURM_SCRIPT", started, result, details={
            "source_sha256": sha256_file(local_path),
            "remote_path": remote_path,
        })

    def submit(self, remote_script_path: str) -> tuple[str, ActionExecutionResult]:
        action = self.submit_once(remote_script_path)
        if action.status is not ValidationStatus.PASS:
            raise RuntimeError(action.stderr or action.stdout or "sbatch rejected the script")
        return parse_job_id(action.stdout), action

    def submit_once(self, remote_script_path: str) -> ActionExecutionResult:
        """Perform exactly one provider-owned sbatch attempt and preserve its result."""
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(build_sbatch_submit_command(remote_script_path))
        return self._result("SUBMIT_JOB", started, result)

    def submit_script(self, script_text: str) -> ActionExecutionResult:
        """Submit exactly one caller-bound script through provider-owned stdin.

        The command has no script pathname or shell payload.  The caller must
        bind and hash ``script_text`` before invoking this mutation.
        """

        if not script_text.startswith("#!") or not script_text.endswith("\n"):
            raise ValueError("Slurm submission script must be a complete shebang-terminated text file")
        started = datetime.now(timezone.utc)
        result = self.control_mutation.run(
            build_sbatch_submit_stdin_command(),
            input_text=script_text,
        )
        return self._result(
            "SUBMIT_JOB",
            started,
            result,
            details={"submission": "YES", "script_transport": "STDIN"},
        )

    def observe_control_identity(self) -> tuple[ActionExecutionResult, ActionExecutionResult]:
        """Read the actual control hostname and authenticated username."""

        started = datetime.now(timezone.utc)
        hostname = self.control_read.run(("hostname",))
        hostname_action = self._result("CONTROL_HOSTNAME", started, hostname)
        started = datetime.now(timezone.utc)
        username = self.control_read.run(("id", "-un"))
        username_action = self._result("CONTROL_USERNAME", started, username)
        return hostname_action, username_action

    def scheduler_test_only(self, script_text: str) -> ActionExecutionResult:
        """Validate a script supplied on stdin; this cannot submit a job."""

        started = datetime.now(timezone.utc)
        result = self.control_read.run(
            build_sbatch_test_only_command(),
            allow_test_only=True,
            input_text=script_text,
        )
        return self._result(
            "SBATCH_TEST_ONLY",
            started,
            result,
            details={"submission": "NO", "script_transport": "STDIN"},
        )

    def observe_job(self, job_id: str) -> SchedulerObservation:
        observed = datetime.now(timezone.utc)
        started = datetime.now(timezone.utc)
        squeue_result = self.control_read.run(build_squeue_command(job_id))
        squeue = self._result("SQUEUE", started, squeue_result)
        started = datetime.now(timezone.utc)
        sacct_result = self.control_read.run(build_sacct_command(job_id))
        sacct = self._result("SACCT", started, sacct_result)
        started = datetime.now(timezone.utc)
        scontrol_result = self.control_read.run(build_scontrol_job_command(job_id))
        scontrol = self._result("SCONTROL_SHOW_JOB", started, scontrol_result)
        return SchedulerObservation(job_id=job_id, squeue=squeue, sacct=sacct, scontrol=scontrol, observed_at=observed)

    def historical_accounting(self, job_id: str) -> tuple[ActionExecutionResult, ActionExecutionResult]:
        """Read authoritative completed-job and application-step accounting.

        This operation is strictly read-only and intentionally returns two
        action records rather than changing ``SchedulerObservation``.  The
        latter is retained for existing live-status and P0-C consumers.
        """

        started = datetime.now(timezone.utc)
        job_result = self.control_read.run(build_historical_sacct_command(job_id))
        job_action = self._result("SACCT_HISTORICAL", started, job_result)
        started = datetime.now(timezone.utc)
        step_result = self.control_read.run(build_sacct_application_steps_command(job_id))
        step_action = self._result("SACCT_APPLICATION_STEPS", started, step_result)
        return job_action, step_action

    def read_remote_file(self, path: str) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        result = self.control_read.run(build_cat_command(path))
        return self._result("READ_REMOTE_FILE", started, result)

    def fetch_file(self, remote_path: str, local_path: Path) -> ActionExecutionResult:
        started = datetime.now(timezone.utc)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        result = self.transfer.get(remote_path, str(local_path))
        return self._result("COLLECT_RESULT", started, result, details={"remote_path": remote_path, "local_path": str(local_path)})
