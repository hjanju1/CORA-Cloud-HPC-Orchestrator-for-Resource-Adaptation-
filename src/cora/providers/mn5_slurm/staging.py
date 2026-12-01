"""Bounded MN5 private-artifact staging actions.

The module intentionally exposes two separate surfaces:

* read-only target probing, and
* an explicit, exact-file transfer followed by remote hash verification.

It does not know anything about CORA execution approval and cannot submit a
Slurm job or execute an application.  The artifact governance layer performs
the authorization checks before calling ``transfer_sif``.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
from cora.core.canonical import sha256_digest

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .commands import (
    build_archive_extract_command,
    build_archive_member_list_command,
    build_exclusive_link_command,
    build_filesystem_device_command,
    build_filesystem_type_command,
    build_private_chmod_command,
    build_private_directory_chmod_command,
    build_exclusive_private_mkdir_command,
    build_quota_command,
    build_remote_stat_command,
    build_remove_staging_temp_command,
    build_runtime_inspect_command,
    build_runtime_version_command,
    build_sif_list_command,
    build_sha256_command,
    build_restricted_mkdir_command,
    build_remove_model_staging_directory,
)
from .execution import parse_sha256sum
from .models import MN5ProviderConfig, RemoteCommandResult
from .transport import (
    MN5SSHMutationTransport,
    MN5SSHTransport,
    MN5TransferTransport,
    ProviderAccessUnavailable,
)


class StagingProviderError(RuntimeError):
    """The bounded provider action could not safely proceed."""


class RemoteStagingPreflight(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    target_host: str = Field(min_length=1)
    target_user: str = Field(min_length=1)
    authenticated_user: str | None = None
    observed_control_hostname: str | None = None
    observed_control_username: str | None = None
    observed_transfer_hostname: str | None = None
    observed_transfer_username: str | None = None
    parent_path: str = Field(min_length=1)
    parent_exists: bool = False
    parent_writable: bool = False
    destination_path: str = Field(min_length=1)
    destination_exists: bool = False
    destination_is_symlink: bool = False
    filesystem_info: str | None = None
    filesystem_type: str | None = None
    hardlink_publication_supported: bool = False
    quota_info: str | None = None
    runtime_version: str | None = None
    failures: tuple[str, ...] = ()
    checked_at: datetime

    @field_validator("checked_at")
    @classmethod
    def _utc_checked_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("checked_at must be timezone-aware")
        return value.astimezone(timezone.utc)


class StagingTransferObservation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str = Field(pattern=r"^(SUCCEEDED|FAILED)$")
    temporary_path: str = Field(min_length=1)
    transfer_method: str = "scp"
    transfer_started_at: datetime
    transfer_finished_at: datetime
    publication_method: str = "same-filesystem-hard-link"
    local_sha256: str | None = None
    remote_temporary_sha256: str | None = None
    remote_temporary_mode_owner: str | None = None
    remote_final_sha256: str | None = None
    remote_mode_owner: str | None = None
    temporary_removed: bool = False
    exclusive_publication: bool = False
    transfer_exit_status: int | None = None
    failures: tuple[str, ...] = ()
    remote_writes_performed: bool = False

    @field_validator("transfer_started_at", "transfer_finished_at")
    @classmethod
    def _utc_transfer_time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("transfer timestamps must be timezone-aware")
        return value.astimezone(timezone.utc)


class TargetArtifactVerification(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str = Field(pattern=r"^(PASS|FAIL)$")
    target_path: str = Field(min_length=1)
    remote_sha256: str | None = None
    remote_mode_owner: str | None = None
    runtime_version: str | None = None
    sif_inspect_status: str = "NOT_RUN"
    sif_list_status: str = "NOT_RUN"
    failures: tuple[str, ...] = ()
    verified_at: datetime

    @field_validator("verified_at")
    @classmethod
    def _utc_verified_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("verified_at must be timezone-aware")
        return value.astimezone(timezone.utc)


class ModelMaterializationObservation(BaseModel):
    """Result of an authorized archive-to-snapshot materialization."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str = Field(pattern=r"^(SUCCEEDED|FAILED)$")
    archive_path: str = Field(min_length=1)
    materialization_directory: str = Field(min_length=1)
    expected_inventory_sha256: str = Field(min_length=64, max_length=64)
    observed_inventory_sha256: str | None = None
    files: tuple[str, ...] = ()
    failures: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    verified_at: datetime

    @field_validator("verified_at")
    @classmethod
    def _utc_verified_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("verified_at must be timezone-aware")
        return value.astimezone(timezone.utc)


class HuggingFaceCachePreflight(BaseModel):
    """Read-only checks for a revision-specific model snapshot publication."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_directory: str = Field(min_length=1)
    snapshot_directory: str = Field(min_length=1)
    source_files: tuple[str, ...] = ()
    source_hashes: dict[str, str] = Field(default_factory=dict)
    same_filesystem: bool = False
    snapshot_exists: bool = False
    snapshot_is_symlink: bool = False
    failures: tuple[str, ...] = ()
    checked_at: datetime

    @field_validator("checked_at")
    @classmethod
    def _utc_checked_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("checked_at must be timezone-aware")
        return value.astimezone(timezone.utc)


class HuggingFaceCachePublicationObservation(BaseModel):
    """Immutable result of one explicitly authorized cache publication."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str = Field(pattern=r"^(SUCCEEDED|FAILED)$")
    source_directory: str = Field(min_length=1)
    snapshot_directory: str = Field(min_length=1)
    expected_inventory_sha256: str = Field(min_length=64, max_length=64)
    observed_inventory_sha256: str | None = None
    files: tuple[str, ...] = ()
    observed_hashes: dict[str, str] = Field(default_factory=dict)
    failures: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    hardlinks_published: int = 0
    published_at: datetime

    @field_validator("published_at")
    @classmethod
    def _utc_published_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("published_at must be timezone-aware")
        return value.astimezone(timezone.utc)


class HuggingFaceCacheVerificationObservation(BaseModel):
    """Independent, read-only verification of a cache snapshot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str = Field(pattern=r"^(PASS|FAIL)$")
    snapshot_directory: str = Field(min_length=1)
    expected_inventory_sha256: str = Field(min_length=64, max_length=64)
    observed_inventory_sha256: str | None = None
    files: tuple[str, ...] = ()
    observed_hashes: dict[str, str] = Field(default_factory=dict)
    failures: tuple[str, ...] = ()
    remote_writes_performed: bool = False
    verified_at: datetime

    @field_validator("verified_at")
    @classmethod
    def _utc_verified_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("verified_at must be timezone-aware")
        return value.astimezone(timezone.utc)


def _safe_remote_path(path: str) -> str:
    if (
        not path.startswith("/")
        or any(char in path for char in (";", "|", "&", "`", "\n", "\r", " "))
        or ".." in path.split("/")
    ):
        raise StagingProviderError("unsafe remote staging path")
    return path


def _host_equivalent(observed: str | None, declared: str | None) -> bool:
    """Accept an exact hostname or the short form of a declared FQDN."""

    if not observed or not declared:
        return False
    observed_value = observed.strip().lower().rstrip(".")
    declared_value = declared.strip().lower().rstrip(".")
    return observed_value == declared_value or (
        "." in declared_value and observed_value == declared_value.split(".", 1)[0]
    )


def _parent(path: str) -> str:
    value = _safe_remote_path(path)
    result = value.rsplit("/", 1)[0] or "/"
    return _safe_remote_path(result)


def _first_line(value: str) -> str | None:
    return next((line.strip() for line in value.splitlines() if line.strip()), None)


def _stat_value(stdout: str) -> str | None:
    line = _first_line(stdout)
    if line is None:
        return None
    parts = line.split("|", 3)
    if len(parts) != 4:
        return line
    return f"mode={parts[1]} owner={parts[2]} type={parts[0]} size={parts[3]}"


def _stat_parts(stdout: str) -> tuple[str, str, str, str] | None:
    line = _first_line(stdout)
    if line is None:
        return None
    parts = line.split("|", 3)
    return tuple(parts) if len(parts) == 4 else None  # type: ignore[return-value]


def _ancestor_paths(root: str, path: str) -> tuple[str, ...]:
    root_value = _safe_remote_path(root).rstrip("/") or "/"
    path_value = _safe_remote_path(path)
    if path_value != root_value and not path_value.startswith(root_value + "/"):
        raise StagingProviderError("path is outside the approved remote root")
    suffix = path_value[len(root_value):].strip("/") if path_value != root_value else ""
    current = root_value
    values = [current]
    for component in filter(None, suffix.split("/")):
        current = (current.rstrip("/") + "/" + component) if current != "/" else "/" + component
        values.append(current)
    return tuple(values)


def _remote_hash(result: RemoteCommandResult, path: str) -> str:
    if result.return_code != 0:
        raise StagingProviderError("REMOTE_SHA256_COMMAND_FAILED")
    try:
        return parse_sha256sum(result.stdout, path)
    except ValueError as exc:
        raise StagingProviderError("REMOTE_SHA256_OUTPUT_INVALID") from exc


class MN5StagingActions:
    """Exact-file private staging using the configured SSH/SCP boundary."""

    def __init__(self, config: MN5ProviderConfig) -> None:
        self.config = config
        self.control_read = MN5SSHTransport(config)
        self.control_mutation = MN5SSHMutationTransport(config, timeout=3600)
        self.transfer = MN5TransferTransport(config, timeout=3600)

    def _read(self, argv: tuple[str, ...]) -> RemoteCommandResult:
        return self.control_read.run(argv)

    def _mutate(self, argv: tuple[str, ...]) -> RemoteCommandResult:
        return self.control_mutation.run(argv)

    def preflight(
        self,
        *,
        destination_path: str,
        runtime_binary: str,
        parent_probe_path: str | None = None,
    ) -> RemoteStagingPreflight:
        destination = _safe_remote_path(destination_path)
        parent = _safe_remote_path(parent_probe_path) if parent_probe_path else _parent(destination)
        if parent != "/" and not destination.startswith(parent.rstrip("/") + "/"):
            raise StagingProviderError("destination is outside the approved remote probe tree")
        failures: list[str] = []

        try:
            control_hostname_result = self._read(("hostname",))
            identity = self._read(("id", "-un"))
        except ProviderAccessUnavailable:
            raise
        observed_control_hostname = (
            _first_line(control_hostname_result.stdout)
            if control_hostname_result.return_code == 0 else None
        )
        observed_control_username = _first_line(identity.stdout) if identity.return_code == 0 else None
        authenticated_user = observed_control_username
        if control_hostname_result.return_code != 0:
            failures.append("CONTROL_HOSTNAME_CHECK_FAILED")
        if identity.return_code != 0:
            failures.append("CONTROL_USERNAME_CHECK_FAILED")
        if not _host_equivalent(observed_control_hostname, self.config.host):
            failures.append("CONTROL_HOSTNAME_MISMATCH")
        if observed_control_username != self.config.user:
            failures.append("CONTROL_USERNAME_MISMATCH")

        observed_transfer_hostname: str | None = None
        observed_transfer_username: str | None = None
        if not self.config.transfer_host or not self.config.transfer_user:
            failures.append("TRANSFER_ENDPOINT_NOT_CONFIGURED")
        else:
            transfer_config = self.config.model_copy(update={
                "host": self.config.transfer_host,
                "user": self.config.transfer_user,
            })
            transfer_read = MN5SSHTransport(transfer_config)
            try:
                transfer_hostname_result = transfer_read.run(("hostname",))
                transfer_identity_result = transfer_read.run(("id", "-un"))
                observed_transfer_hostname = (
                    _first_line(transfer_hostname_result.stdout)
                    if transfer_hostname_result.return_code == 0 else None
                )
                observed_transfer_username = (
                    _first_line(transfer_identity_result.stdout)
                    if transfer_identity_result.return_code == 0 else None
                )
                if transfer_hostname_result.return_code != 0:
                    failures.append("TRANSFER_HOSTNAME_CHECK_FAILED")
                if transfer_identity_result.return_code != 0:
                    failures.append("TRANSFER_USERNAME_CHECK_FAILED")
            except ProviderAccessUnavailable:
                failures.append("TRANSFER_IDENTITY_CHECK_FAILED")
            if not _host_equivalent(observed_transfer_hostname, self.config.transfer_host):
                failures.append("TRANSFER_HOSTNAME_MISMATCH")
            if observed_transfer_username != self.config.transfer_user:
                failures.append("TRANSFER_USERNAME_MISMATCH")

        parent_exists_result = self._read(("test", "-d", parent))
        parent_writable_result = self._read(("test", "-w", parent))
        destination_exists_result = self._read(("test", "-e", destination))
        symlink_result = self._read(("test", "-L", destination))
        ancestor_root = parent_probe_path or parent
        for ancestor in _ancestor_paths(ancestor_root, parent):
            if self._read(("test", "-L", ancestor)).return_code == 0:
                failures.append("SYMLINKED_DESTINATION_ANCESTOR_REJECTED")
                break
        filesystem_result = self._read(("df", "-P", "-h", parent))
        filesystem_type_result = self._read(build_filesystem_type_command(parent))
        filesystem_type = _first_line(filesystem_type_result.stdout) if filesystem_type_result.return_code == 0 else None
        try:
            quota_result = self._read(build_quota_command())
            quota_info = quota_result.stdout.strip() if quota_result.return_code == 0 else None
        except Exception:
            quota_info = None
        try:
            version_result = self._read(build_runtime_version_command(runtime_binary))
            runtime_version = _first_line(version_result.stdout) if version_result.return_code == 0 else None
        except Exception:
            version_result = None
            runtime_version = None

        parent_exists = parent_exists_result.return_code == 0
        parent_writable = parent_writable_result.return_code == 0
        destination_exists = destination_exists_result.return_code == 0
        destination_is_symlink = symlink_result.return_code == 0
        if not parent_exists:
            failures.append("DESTINATION_PARENT_MISSING")
        if not parent_writable:
            failures.append("DESTINATION_PARENT_NOT_WRITABLE")
        if destination_exists:
            failures.append("DESTINATION_ALREADY_EXISTS")
        if destination_is_symlink:
            failures.append("DESTINATION_SYMLINK_REJECTED")
        if filesystem_result.return_code != 0:
            failures.append("FILESYSTEM_CAPACITY_CHECK_FAILED")
        if filesystem_type_result.return_code != 0 or not filesystem_type:
            failures.append("FILESYSTEM_TYPE_CHECK_FAILED")
        elif filesystem_type.lower() != "gpfs":
            failures.append("HARDLINK_FILESYSTEM_NOT_GPFS")
        if version_result is None or version_result.return_code != 0:
            failures.append("TARGET_RUNTIME_VERSION_CHECK_FAILED")

        return RemoteStagingPreflight(
            target_host=self.config.host or "UNCONFIGURED",
            target_user=self.config.user or self.config.transfer_user or "UNCONFIGURED",
            authenticated_user=authenticated_user,
            observed_control_hostname=observed_control_hostname,
            observed_control_username=observed_control_username,
            observed_transfer_hostname=observed_transfer_hostname,
            observed_transfer_username=observed_transfer_username,
            parent_path=parent,
            parent_exists=parent_exists,
            parent_writable=parent_writable,
            destination_path=destination,
            destination_exists=destination_exists,
            destination_is_symlink=destination_is_symlink,
            filesystem_info=filesystem_result.stdout.strip() if filesystem_result.return_code == 0 else None,
            filesystem_type=filesystem_type,
            hardlink_publication_supported=filesystem_type is not None and filesystem_type.lower() == "gpfs",
            quota_info=quota_info,
            runtime_version=runtime_version,
            failures=tuple(sorted(set(failures))),
            checked_at=datetime.now(timezone.utc),
        )

    def transfer_file(
        self,
        *,
        local_path: Path,
        destination_path: str,
        attempt_id: str,
        expected_sha256: str,
        parent_root: str | None = None,
        require_private_source: bool = False,
    ) -> StagingTransferObservation:
        destination = _safe_remote_path(destination_path)
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", attempt_id) is None:
            raise StagingProviderError("unsafe staging attempt ID")
        if local_path.is_symlink() or not local_path.is_file():
            raise StagingProviderError("LOCAL_ARTIFACT_MISSING_OR_SYMLINK")
        try:
            if require_private_source and local_path.stat().st_mode & 0o077:
                raise StagingProviderError("LOCAL_SIF_PERMISSIONS_NOT_PRIVATE")
        except OSError as exc:
            raise StagingProviderError("LOCAL_SIF_STAT_FAILED") from exc
        temporary = f"{destination}.cora-stage-{attempt_id}.tmp"
        _safe_remote_path(temporary)
        started = datetime.now(timezone.utc)
        failures: list[str] = []
        remote_writes = False
        local_sha = None

        try:
            from cora.providers.mn5_slurm.execution import sha256_file

            local_sha = sha256_file(local_path)
            if local_sha != expected_sha256:
                failures.append("LOCAL_ARTIFACT_SHA256_MISMATCH")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    failures=tuple(failures), remote_writes_performed=False,
                )

            parent = _parent(destination)
            root = _safe_remote_path(parent_root) if parent_root else parent
            if root != "/" and not parent.startswith(root.rstrip("/") + "/") and parent != root:
                failures.append("DESTINATION_OUTSIDE_APPROVED_PROJECT_TREE")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    failures=tuple(failures), remote_writes_performed=False,
                )
            for ancestor in _ancestor_paths(root, parent):
                if self._read(("test", "-L", ancestor)).return_code == 0:
                    failures.append("SYMLINKED_DESTINATION_ANCESTOR_REJECTED")
                    return StagingTransferObservation(
                        status="FAILED", temporary_path=temporary, transfer_started_at=started,
                        transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                        failures=tuple(failures), remote_writes_performed=False,
                    )
            relative = parent[len(root):].strip("/") if parent != root else ""
            directories = []
            current = root.rstrip("/") or "/"
            for component in filter(None, relative.split("/")):
                current = (current.rstrip("/") + "/" + component) if current != "/" else "/" + component
                directories.append(current)
            if parent_root is None:
                directories = [parent]
            for directory in directories:
                parent_result = self._mutate(build_restricted_mkdir_command(directory))
                remote_writes = True
                if parent_result.return_code != 0:
                    failures.append("DESTINATION_DIRECTORY_CREATE_FAILED")
                    return StagingTransferObservation(
                        status="FAILED", temporary_path=temporary, transfer_started_at=started,
                        transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                        transfer_exit_status=parent_result.return_code, failures=tuple(failures),
                        remote_writes_performed=remote_writes,
                    )
                if self._read(("test", "-L", directory)).return_code == 0:
                    failures.append("SYMLINKED_DESTINATION_ANCESTOR_REJECTED")
                    return StagingTransferObservation(
                        status="FAILED", temporary_path=temporary, transfer_started_at=started,
                        transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                        failures=tuple(failures), remote_writes_performed=remote_writes,
                    )

            temporary_exists = self._read(("test", "-e", temporary)).return_code == 0
            temporary_link = self._read(("test", "-L", temporary)).return_code == 0
            if temporary_exists or temporary_link:
                failures.append("TEMPORARY_PATH_CONFLICT")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    failures=tuple(failures), remote_writes_performed=remote_writes,
                )

            put_result = self.transfer.put(str(local_path), temporary)
            if put_result.return_code != 0:
                failures.append("SCP_TRANSFER_FAILED")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    transfer_exit_status=put_result.return_code, failures=tuple(failures),
                    remote_writes_performed=remote_writes,
                )

            temporary_hash = _remote_hash(self._read(build_sha256_command(temporary)), temporary)
            if temporary_hash != expected_sha256:
                failures.append("REMOTE_TEMPORARY_SHA256_MISMATCH")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash, failures=tuple(failures),
                    remote_writes_performed=remote_writes,
                )

            temporary_link = self._read(("test", "-L", temporary)).return_code == 0
            temporary_stat = self._read(build_remote_stat_command(temporary))
            temporary_mode_owner = _stat_value(temporary_stat.stdout) if temporary_stat.return_code == 0 else None
            temporary_parts = _stat_parts(temporary_stat.stdout) if temporary_stat.return_code == 0 else None
            if temporary_link:
                failures.append("TEMPORARY_SYMLINK_REJECTED")
            if temporary_stat.return_code != 0 or temporary_parts is None or temporary_parts[0] != "regular file":
                failures.append("TEMPORARY_NOT_REGULAR_FILE")
            if failures:
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash,
                    remote_temporary_mode_owner=temporary_mode_owner,
                    failures=tuple(sorted(set(failures))), remote_writes_performed=remote_writes,
                )

            chmod_result = self._mutate(build_private_chmod_command(temporary))
            if chmod_result.return_code != 0:
                failures.append("TEMPORARY_PERMISSION_HARDENING_FAILED")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash, transfer_exit_status=chmod_result.return_code,
                    failures=tuple(failures), remote_writes_performed=remote_writes,
                )
            hardened_stat = self._read(build_remote_stat_command(temporary))
            temporary_mode_owner = _stat_value(hardened_stat.stdout) if hardened_stat.return_code == 0 else temporary_mode_owner
            hardened_parts = _stat_parts(hardened_stat.stdout) if hardened_stat.return_code == 0 else None
            if hardened_parts is None or hardened_parts[1] != "600":
                failures.append("TEMPORARY_PERMISSIONS_NOT_PRIVATE")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash,
                    remote_temporary_mode_owner=temporary_mode_owner,
                    failures=tuple(sorted(set(failures))), remote_writes_performed=remote_writes,
                )

            final_exists = self._read(("test", "-e", destination)).return_code == 0
            final_link = self._read(("test", "-L", destination)).return_code == 0
            if final_exists or final_link:
                failures.append("DESTINATION_CONFLICT_DURING_TRANSFER")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash, failures=tuple(failures),
                    remote_writes_performed=remote_writes,
                )

            link_result = self._mutate(build_exclusive_link_command(temporary, destination))
            if link_result.return_code != 0:
                failures.append("EXCLUSIVE_PUBLICATION_FAILED")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash,
                    remote_temporary_mode_owner=temporary_mode_owner,
                    transfer_exit_status=link_result.return_code,
                    failures=tuple(failures), remote_writes_performed=remote_writes,
                )

            final_hash = _remote_hash(self._read(build_sha256_command(destination)), destination)
            if final_hash != expected_sha256:
                failures.append("REMOTE_FINAL_SHA256_MISMATCH")
            final_link = self._read(("test", "-L", destination)).return_code == 0
            if final_link:
                failures.append("REMOTE_FINAL_SYMLINK_REJECTED")
            stat_result = self._read(build_remote_stat_command(destination))
            mode_owner = _stat_value(stat_result.stdout) if stat_result.return_code == 0 else None
            if stat_result.return_code != 0:
                failures.append("REMOTE_FINAL_STAT_FAILED")
            else:
                stat_parts = _stat_parts(stat_result.stdout)
                if stat_parts is None or stat_parts[0] != "regular file":
                    failures.append("REMOTE_FINAL_NOT_REGULAR_FILE")
                if stat_parts is None or stat_parts[1] != "600":
                    failures.append("REMOTE_FINAL_PERMISSIONS_NOT_PRIVATE")
                if self.config.user and stat_parts is not None and stat_parts[2].split(":", 1)[0] != self.config.user:
                    failures.append("REMOTE_FINAL_OWNER_MISMATCH")
            if failures:
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash,
                    remote_temporary_mode_owner=temporary_mode_owner,
                    remote_final_sha256=final_hash,
                    remote_mode_owner=mode_owner,
                    exclusive_publication=True,
                    failures=tuple(sorted(set(failures))),
                    remote_writes_performed=remote_writes,
                )
            cleanup_result = self._mutate(build_remove_staging_temp_command(temporary))
            if cleanup_result.return_code != 0:
                failures.append("TEMPORARY_CLEANUP_FAILED")
                return StagingTransferObservation(
                    status="FAILED", temporary_path=temporary, transfer_started_at=started,
                    transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                    remote_temporary_sha256=temporary_hash,
                    remote_temporary_mode_owner=temporary_mode_owner,
                    remote_final_sha256=final_hash,
                    remote_mode_owner=mode_owner,
                    transfer_exit_status=cleanup_result.return_code,
                    exclusive_publication=True,
                    failures=tuple(failures), remote_writes_performed=remote_writes,
                )
            return StagingTransferObservation(
                status="SUCCEEDED",
                temporary_path=temporary,
                transfer_started_at=started,
                transfer_finished_at=datetime.now(timezone.utc),
                local_sha256=local_sha,
                remote_temporary_sha256=temporary_hash,
                remote_temporary_mode_owner=temporary_mode_owner,
                remote_final_sha256=final_hash,
                remote_mode_owner=mode_owner,
                temporary_removed=True,
                exclusive_publication=True,
                failures=(),
                remote_writes_performed=remote_writes,
            )
        except (OSError, ProviderAccessUnavailable, StagingProviderError) as exc:
            failures.append(str(exc) or type(exc).__name__)
            return StagingTransferObservation(
                status="FAILED", temporary_path=temporary, transfer_started_at=started,
                transfer_finished_at=datetime.now(timezone.utc), local_sha256=local_sha,
                failures=tuple(sorted(set(failures))), remote_writes_performed=remote_writes,
            )

    def transfer_sif(
        self,
        *,
        local_path: Path,
        destination_path: str,
        attempt_id: str,
        expected_sha256: str,
        parent_root: str | None = None,
    ) -> StagingTransferObservation:
        """Backward-compatible SIF name for the generic exact-file publisher."""

        return self.transfer_file(
            local_path=local_path,
            destination_path=destination_path,
            attempt_id=attempt_id,
            expected_sha256=expected_sha256,
            parent_root=parent_root,
            require_private_source=True,
        )

    def verify_file(self, *, destination_path: str) -> TargetArtifactVerification:
        """Verify a staged regular private file without invoking a runtime."""

        destination = _safe_remote_path(destination_path)
        failures: list[str] = []
        try:
            remote_hash = _remote_hash(self._read(build_sha256_command(destination)), destination)
        except Exception:
            remote_hash = None
            failures.append("REMOTE_SHA256_VERIFICATION_FAILED")
        stat_result = self._read(build_remote_stat_command(destination))
        mode_owner = _stat_value(stat_result.stdout) if stat_result.return_code == 0 else None
        if stat_result.return_code != 0:
            failures.append("REMOTE_STAT_VERIFICATION_FAILED")
        else:
            stat_parts = _stat_parts(stat_result.stdout)
            if stat_parts is None or stat_parts[0] != "regular file":
                failures.append("TARGET_NOT_REGULAR_FILE")
            if stat_parts is None or stat_parts[1] != "600":
                failures.append("TARGET_PERMISSIONS_NOT_PRIVATE")
            if self.config.user and stat_parts is not None and stat_parts[2].split(":", 1)[0] != self.config.user:
                failures.append("TARGET_OWNER_MISMATCH")
        if self._read(("test", "-L", destination)).return_code == 0:
            failures.append("TARGET_SYMLINK_REJECTED")
        return TargetArtifactVerification(
            status="PASS" if not failures else "FAIL",
            target_path=destination,
            remote_sha256=remote_hash,
            remote_mode_owner=mode_owner,
            sif_inspect_status="NOT_RUN",
            sif_list_status="NOT_RUN",
            failures=tuple(sorted(set(failures))),
            verified_at=datetime.now(timezone.utc),
        )

    def materialize_model_archive(
        self,
        *,
        archive_path: str,
        materialization_directory: str,
        attempt_id: str,
        expected_member_sha256: dict[str, str],
        expected_inventory_sha256: str,
        expected_total_bytes: int | None = None,
    ) -> ModelMaterializationObservation:
        """Extract and exclusively publish a verified model snapshot.

        The archive must already have been transferred and hash-verified by
        ``transfer_file``.  Extraction is confined to a unique provider-owned
        directory.  Only regular files with the exact expected names and
        hashes are hard-linked into the final snapshot directory; existing
        files therefore cannot be overwritten.
        """

        archive = _safe_remote_path(archive_path)
        destination = _safe_remote_path(materialization_directory)
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", attempt_id) is None:
            raise StagingProviderError("unsafe model materialization attempt ID")
        if not expected_member_sha256:
            raise StagingProviderError("MODEL_EXPECTED_INVENTORY_MISSING")
        for name, digest in expected_member_sha256.items():
            if not name or name.startswith("/") or ".." in name.split("/") or "/" in name:
                raise StagingProviderError("MODEL_MEMBER_PATH_UNSAFE")
            if re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                raise StagingProviderError("MODEL_MEMBER_SHA256_INVALID")
        temp_dir = destination.rstrip("/") + "/.cora-model-stage-" + attempt_id
        _safe_remote_path(temp_dir)
        failures: list[str] = []
        writes = False
        try:
            archive_listing = self._read(build_archive_member_list_command(archive))
            if archive_listing.return_code != 0:
                failures.append("MODEL_ARCHIVE_LIST_FAILED")
                raise StagingProviderError("MODEL_ARCHIVE_LIST_FAILED")
            listed = {
                normalized
                for line in archive_listing.stdout.splitlines()
                if line.strip()
                for normalized in (line.strip().lstrip("./"),)
                if normalized
            }
            if listed != set(expected_member_sha256):
                failures.append("MODEL_ARCHIVE_MEMBER_SET_MISMATCH")
                raise StagingProviderError("MODEL_ARCHIVE_MEMBER_SET_MISMATCH")
            mkdir_result = self._mutate(build_restricted_mkdir_command(temp_dir))
            writes = True
            if mkdir_result.return_code != 0:
                failures.append("MODEL_MATERIALIZATION_DIRECTORY_CREATE_FAILED")
                raise StagingProviderError("MODEL_MATERIALIZATION_DIRECTORY_CREATE_FAILED")
            extract_result = self._mutate(build_archive_extract_command(archive, temp_dir))
            if extract_result.return_code != 0:
                failures.append("MODEL_ARCHIVE_EXTRACTION_FAILED")
                raise StagingProviderError("MODEL_ARCHIVE_EXTRACTION_FAILED")
            observed_rows: list[dict[str, object]] = []
            for name, expected_hash in sorted(expected_member_sha256.items()):
                member_path = temp_dir.rstrip("/") + "/" + name
                if self._read(("test", "-L", member_path)).return_code == 0:
                    failures.append("MODEL_MEMBER_SYMLINK_REJECTED")
                    continue
                stat = self._read(build_remote_stat_command(member_path))
                parts = _stat_parts(stat.stdout) if stat.return_code == 0 else None
                if parts is None or parts[0] != "regular file":
                    failures.append("MODEL_MEMBER_NOT_REGULAR_FILE")
                    continue
                observed_hash = _remote_hash(self._read(build_sha256_command(member_path)), member_path)
                if observed_hash != expected_hash:
                    failures.append("MODEL_MEMBER_SHA256_MISMATCH:" + name)
                observed_rows.append({"name": name, "size": int(parts[3]), "sha256": observed_hash})
            observed_inventory = sha256_digest(sorted(observed_rows, key=lambda row: str(row["name"])))
            if expected_total_bytes is not None and sum(int(row["size"]) for row in observed_rows) != expected_total_bytes:
                failures.append("MODEL_INVENTORY_TOTAL_BYTES_MISMATCH")
            if failures:
                raise StagingProviderError("MODEL_INVENTORY_VERIFICATION_FAILED")
            for name in sorted(expected_member_sha256):
                source = temp_dir.rstrip("/") + "/" + name
                final = destination.rstrip("/") + "/" + name
                if self._read(("test", "-e", final)).return_code == 0 or self._read(("test", "-L", final)).return_code == 0:
                    failures.append("MODEL_DESTINATION_CONFLICT:" + name)
                    continue
                link = self._mutate(build_exclusive_link_command(source, final))
                writes = True
                if link.return_code != 0:
                    failures.append("MODEL_EXCLUSIVE_PUBLICATION_FAILED:" + name)
                    continue
                chmod = self._mutate(build_private_chmod_command(final))
                if chmod.return_code != 0:
                    failures.append("MODEL_FINAL_PERMISSION_HARDENING_FAILED:" + name)
                    continue
                if self._read(("test", "-L", final)).return_code == 0:
                    failures.append("MODEL_FINAL_SYMLINK_REJECTED:" + name)
                    continue
                final_hash = _remote_hash(self._read(build_sha256_command(final)), final)
                if final_hash != expected_member_sha256[name]:
                    failures.append("MODEL_FINAL_SHA256_MISMATCH:" + name)
            if failures:
                raise StagingProviderError("MODEL_PUBLICATION_FAILED")
            cleanup = self._mutate(build_remove_model_staging_directory(temp_dir))
            if cleanup.return_code != 0:
                failures.append("MODEL_TEMPORARY_CLEANUP_FAILED")
            return ModelMaterializationObservation(
                status="SUCCEEDED" if not failures else "FAILED",
                archive_path=archive,
                materialization_directory=destination,
                expected_inventory_sha256=expected_inventory_sha256,
                observed_inventory_sha256=observed_inventory,
                files=tuple(sorted(expected_member_sha256)),
                failures=tuple(sorted(set(failures))),
                remote_writes_performed=writes,
                verified_at=datetime.now(timezone.utc),
            )
        except (OSError, ProviderAccessUnavailable, StagingProviderError) as exc:
            failures.append(str(exc) or type(exc).__name__)
            return ModelMaterializationObservation(
                status="FAILED",
                archive_path=archive,
                materialization_directory=destination,
                expected_inventory_sha256=expected_inventory_sha256,
                failures=tuple(sorted(set(failures))),
                remote_writes_performed=writes,
                verified_at=datetime.now(timezone.utc),
            )

    def verify_model_snapshot(
        self,
        *,
        materialization_directory: str,
        expected_member_sha256: dict[str, str],
        expected_inventory_sha256: str,
        expected_total_bytes: int | None = None,
    ) -> TargetArtifactVerification:
        """Read-only verification of every materialized model member."""

        directory = _safe_remote_path(materialization_directory)
        failures: list[str] = []
        rows: list[dict[str, object]] = []
        for name, expected_hash in sorted(expected_member_sha256.items()):
            if not name or name.startswith("/") or ".." in name.split("/") or "/" in name:
                failures.append("MODEL_MEMBER_PATH_UNSAFE")
                continue
            path = directory.rstrip("/") + "/" + name
            if self._read(("test", "-L", path)).return_code == 0:
                failures.append("MODEL_MEMBER_SYMLINK_REJECTED:" + name)
                continue
            stat = self._read(build_remote_stat_command(path))
            parts = _stat_parts(stat.stdout) if stat.return_code == 0 else None
            if parts is None or parts[0] != "regular file":
                failures.append("MODEL_MEMBER_NOT_REGULAR_FILE:" + name)
                continue
            if parts[1] != "600":
                failures.append("MODEL_MEMBER_PERMISSIONS_NOT_PRIVATE:" + name)
            if self.config.user and parts[2].split(":", 1)[0] != self.config.user:
                failures.append("MODEL_MEMBER_OWNER_MISMATCH:" + name)
            observed_hash = _remote_hash(self._read(build_sha256_command(path)), path)
            if observed_hash != expected_hash:
                failures.append("MODEL_MEMBER_SHA256_MISMATCH:" + name)
            rows.append({"name": name, "size": int(parts[3]), "sha256": observed_hash})
        observed_inventory = sha256_digest(sorted(rows, key=lambda row: str(row["name"])))
        if expected_total_bytes is not None and sum(int(row["size"]) for row in rows) != expected_total_bytes:
            failures.append("MODEL_INVENTORY_TOTAL_BYTES_MISMATCH")
        # The original inventory digest remains an immutable source binding;
        # observed_inventory is the explicit CORA v1 target serialization.
        # It is returned as remote_sha256 so callers cannot mistake the
        # archive hash for a snapshot inventory hash.
        return TargetArtifactVerification(
            status="PASS" if not failures else "FAIL",
            target_path=directory,
            remote_sha256=observed_inventory,
            remote_mode_owner="directory-member-verification",
            sif_inspect_status="NOT_RUN",
            sif_list_status="NOT_RUN",
            failures=tuple(sorted(set(failures))),
            verified_at=datetime.now(timezone.utc),
        )

    def preflight_huggingface_cache(
        self,
        *,
        source_directory: str,
        cache_root: str,
        snapshot_directory: str,
        approved_target_root: str,
        expected_member_sha256: dict[str, str],
    ) -> HuggingFaceCachePreflight:
        """Inspect a derived HF snapshot without changing the target.

        The source directory is the already verified flat model materialization.
        The snapshot is a new, revision-specific destination.  No cache
        directories or files are created by this method.
        """

        source = _safe_remote_path(source_directory)
        root = _safe_remote_path(cache_root)
        snapshot = _safe_remote_path(snapshot_directory)
        approved = _safe_remote_path(approved_target_root)
        if not snapshot.startswith(root.rstrip("/") + "/"):
            raise StagingProviderError("HF_CACHE_SNAPSHOT_OUTSIDE_CACHE_ROOT")
        if not root.startswith(approved.rstrip("/") + "/") and root != approved:
            raise StagingProviderError("HF_CACHE_ROOT_OUTSIDE_APPROVED_PROJECT_TREE")
        failures: list[str] = []
        source_hashes: dict[str, str] = {}
        for name, digest in expected_member_sha256.items():
            if not name or "/" in name or name.startswith(".") or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                failures.append("HF_CACHE_MEMBER_BINDING_INVALID")
                continue
            source_path = source.rstrip("/") + "/" + name
            if self._read(("test", "-L", source_path)).return_code == 0:
                failures.append("HF_CACHE_SOURCE_SYMLINK_REJECTED:" + name)
                continue
            stat = self._read(build_remote_stat_command(source_path))
            parts = _stat_parts(stat.stdout) if stat.return_code == 0 else None
            if parts is None or parts[0] != "regular file":
                failures.append("HF_CACHE_SOURCE_NOT_REGULAR_FILE:" + name)
                continue
            if parts[1] != "600":
                failures.append("HF_CACHE_SOURCE_PERMISSIONS_NOT_PRIVATE:" + name)
            if self.config.user and parts[2].split(":", 1)[0] != self.config.user:
                failures.append("HF_CACHE_SOURCE_OWNER_MISMATCH:" + name)
            observed = _remote_hash(self._read(build_sha256_command(source_path)), source_path)
            source_hashes[name] = observed
            if observed != digest:
                failures.append("HF_CACHE_SOURCE_SHA256_MISMATCH:" + name)

        for tree in (approved, root, snapshot):
            try:
                ancestors = _ancestor_paths(approved, tree)
            except StagingProviderError:
                failures.append("HF_CACHE_UNSAFE_PATH")
                continue
            for ancestor in ancestors:
                if self._read(("test", "-L", ancestor)).return_code == 0:
                    failures.append("HF_CACHE_SYMLINKED_ANCESTOR_REJECTED")
                    break
        if self._read(("test", "-d", source)).return_code != 0:
            failures.append("HF_CACHE_SOURCE_DIRECTORY_MISSING")
        if self._read(("test", "-L", source)).return_code == 0:
            failures.append("HF_CACHE_SOURCE_DIRECTORY_SYMLINK_REJECTED")
        if self._read(("test", "-d", root)).return_code != 0:
            failures.append("HF_CACHE_ROOT_MISSING")
        if self._read(("test", "-w", root)).return_code != 0:
            failures.append("HF_CACHE_ROOT_NOT_WRITABLE")

        snapshot_exists = self._read(("test", "-e", snapshot)).return_code == 0
        snapshot_is_symlink = self._read(("test", "-L", snapshot)).return_code == 0
        if snapshot_exists:
            failures.append("HF_CACHE_SNAPSHOT_ALREADY_EXISTS")
        if snapshot_is_symlink:
            failures.append("HF_CACHE_SNAPSHOT_SYMLINK_REJECTED")

        source_device_result = self._read(build_filesystem_device_command(source))
        root_device_result = self._read(build_filesystem_device_command(root))
        source_device = _first_line(source_device_result.stdout) if source_device_result.return_code == 0 else None
        root_device = _first_line(root_device_result.stdout) if root_device_result.return_code == 0 else None
        same_filesystem = source_device is not None and source_device == root_device
        if not same_filesystem:
            failures.append("HF_CACHE_HARDLINK_FILESYSTEM_MISMATCH")

        return HuggingFaceCachePreflight(
            source_directory=source,
            snapshot_directory=snapshot,
            source_files=tuple(sorted(expected_member_sha256)),
            source_hashes=source_hashes,
            same_filesystem=same_filesystem,
            snapshot_exists=snapshot_exists,
            snapshot_is_symlink=snapshot_is_symlink,
            failures=tuple(sorted(set(failures))),
            checked_at=datetime.now(timezone.utc),
        )

    def publish_huggingface_cache(
        self,
        *,
        source_directory: str,
        cache_root: str,
        snapshot_directory: str,
        approved_target_root: str,
        attempt_id: str,
        expected_member_sha256: dict[str, str],
        expected_inventory_sha256: str,
    ) -> HuggingFaceCachePublicationObservation:
        """Publish one revision snapshot with exclusive hard-link creation."""

        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", attempt_id) is None:
            raise StagingProviderError("unsafe HF cache publication attempt ID")
        preflight = self.preflight_huggingface_cache(
            source_directory=source_directory,
            cache_root=cache_root,
            snapshot_directory=snapshot_directory,
            approved_target_root=approved_target_root,
            expected_member_sha256=expected_member_sha256,
        )
        failures = list(preflight.failures)
        writes = False
        published = 0
        observed_hashes: dict[str, str] = {}
        if failures:
            return HuggingFaceCachePublicationObservation(
                status="FAILED", source_directory=preflight.source_directory,
                snapshot_directory=preflight.snapshot_directory,
                expected_inventory_sha256=expected_inventory_sha256,
                files=tuple(sorted(expected_member_sha256)), failures=tuple(failures),
                remote_writes_performed=False, published_at=datetime.now(timezone.utc),
            )
        try:
            snapshot = preflight.snapshot_directory
            for directory in (snapshot.rsplit("/", 1)[0].rsplit("/", 1)[0], snapshot.rsplit("/", 1)[0]):
                result = self._mutate(build_restricted_mkdir_command(directory))
                writes = True
                if result.return_code != 0:
                    failures.append("HF_CACHE_PARENT_DIRECTORY_CREATE_FAILED")
                    raise StagingProviderError("HF_CACHE_PARENT_DIRECTORY_CREATE_FAILED")
                chmod = self._mutate(build_private_directory_chmod_command(directory))
                if chmod.return_code != 0:
                    failures.append("HF_CACHE_PARENT_PERMISSION_HARDENING_FAILED")
                    raise StagingProviderError("HF_CACHE_PARENT_PERMISSION_HARDENING_FAILED")
            exclusive = self._mutate(build_exclusive_private_mkdir_command(snapshot))
            writes = True
            if exclusive.return_code != 0:
                failures.append("HF_CACHE_SNAPSHOT_EXCLUSIVE_CREATE_FAILED")
                raise StagingProviderError("HF_CACHE_SNAPSHOT_EXCLUSIVE_CREATE_FAILED")
            for name, expected_hash in sorted(expected_member_sha256.items()):
                source_path = preflight.source_directory.rstrip("/") + "/" + name
                final_path = snapshot.rstrip("/") + "/" + name
                current = _remote_hash(self._read(build_sha256_command(source_path)), source_path)
                if current != expected_hash:
                    failures.append("HF_CACHE_SOURCE_CHANGED:" + name)
                    continue
                if self._read(("test", "-e", final_path)).return_code == 0 or self._read(("test", "-L", final_path)).return_code == 0:
                    failures.append("HF_CACHE_DESTINATION_CONFLICT:" + name)
                    continue
                link = self._mutate(build_exclusive_link_command(source_path, final_path))
                writes = True
                if link.return_code != 0:
                    failures.append("HF_CACHE_HARDLINK_PUBLICATION_FAILED:" + name)
                    continue
                chmod = self._mutate(build_private_chmod_command(final_path))
                if chmod.return_code != 0:
                    failures.append("HF_CACHE_FILE_PERMISSION_HARDENING_FAILED:" + name)
                    continue
                stat = self._read(build_remote_stat_command(final_path))
                parts = _stat_parts(stat.stdout) if stat.return_code == 0 else None
                if parts is None or parts[0] != "regular file":
                    failures.append("HF_CACHE_FINAL_NOT_REGULAR_FILE:" + name)
                elif parts[1] != "600":
                    failures.append("HF_CACHE_FINAL_PERMISSIONS_NOT_PRIVATE:" + name)
                elif self.config.user and parts[2].split(":", 1)[0] != self.config.user:
                    failures.append("HF_CACHE_FINAL_OWNER_MISMATCH:" + name)
                final_hash = _remote_hash(self._read(build_sha256_command(final_path)), final_path)
                observed_hashes[name] = final_hash
                if final_hash != expected_hash:
                    failures.append("HF_CACHE_FINAL_SHA256_MISMATCH:" + name)
                else:
                    published += 1
            rows = []
            for name in sorted(observed_hashes):
                stat = self._read(build_remote_stat_command(snapshot.rstrip("/") + "/" + name))
                parts = _stat_parts(stat.stdout) if stat.return_code == 0 else None
                if parts is not None:
                    rows.append({"name": name, "size": int(parts[3]), "sha256": observed_hashes[name]})
            observed_inventory = sha256_digest(sorted(rows, key=lambda row: str(row["name"])))
            if failures:
                raise StagingProviderError("HF_CACHE_PUBLICATION_FAILED")
            return HuggingFaceCachePublicationObservation(
                status="SUCCEEDED", source_directory=preflight.source_directory,
                snapshot_directory=snapshot, expected_inventory_sha256=expected_inventory_sha256,
                observed_inventory_sha256=observed_inventory, files=tuple(sorted(expected_member_sha256)),
                observed_hashes=observed_hashes, failures=(), remote_writes_performed=writes,
                hardlinks_published=published, published_at=datetime.now(timezone.utc),
            )
        except (OSError, ProviderAccessUnavailable, StagingProviderError) as exc:
            failures.append(str(exc) or type(exc).__name__)
            return HuggingFaceCachePublicationObservation(
                status="FAILED", source_directory=preflight.source_directory,
                snapshot_directory=preflight.snapshot_directory,
                expected_inventory_sha256=expected_inventory_sha256,
                observed_inventory_sha256=None, files=tuple(sorted(expected_member_sha256)),
                observed_hashes=observed_hashes, failures=tuple(sorted(set(failures))),
                remote_writes_performed=writes, hardlinks_published=published,
                published_at=datetime.now(timezone.utc),
            )

    def verify_huggingface_cache(
        self,
        *,
        snapshot_directory: str,
        expected_member_sha256: dict[str, str],
        expected_inventory_sha256: str,
    ) -> HuggingFaceCacheVerificationObservation:
        """Verify an HF snapshot using only read-only target commands."""

        snapshot = _safe_remote_path(snapshot_directory)
        failures: list[str] = []
        observed_hashes: dict[str, str] = {}
        rows: list[dict[str, object]] = []
        if self._read(("test", "-L", snapshot)).return_code == 0:
            failures.append("HF_CACHE_SNAPSHOT_SYMLINK_REJECTED")
        if self._read(("test", "-d", snapshot)).return_code != 0:
            failures.append("HF_CACHE_SNAPSHOT_MISSING")
        snapshot_stat = self._read(build_remote_stat_command(snapshot))
        snapshot_parts = _stat_parts(snapshot_stat.stdout) if snapshot_stat.return_code == 0 else None
        if snapshot_parts is not None:
            if snapshot_parts[0] != "directory":
                failures.append("HF_CACHE_SNAPSHOT_NOT_DIRECTORY")
            if snapshot_parts[1] != "700":
                failures.append("HF_CACHE_SNAPSHOT_PERMISSIONS_NOT_PRIVATE")
            if self.config.user and snapshot_parts[2].split(":", 1)[0] != self.config.user:
                failures.append("HF_CACHE_SNAPSHOT_OWNER_MISMATCH")
        for name, expected_hash in sorted(expected_member_sha256.items()):
            path = snapshot.rstrip("/") + "/" + name
            if self._read(("test", "-L", path)).return_code == 0:
                failures.append("HF_CACHE_MEMBER_SYMLINK_REJECTED:" + name)
                continue
            stat = self._read(build_remote_stat_command(path))
            parts = _stat_parts(stat.stdout) if stat.return_code == 0 else None
            if parts is None or parts[0] != "regular file":
                failures.append("HF_CACHE_MEMBER_NOT_REGULAR_FILE:" + name)
                continue
            if parts[1] != "600":
                failures.append("HF_CACHE_MEMBER_PERMISSIONS_NOT_PRIVATE:" + name)
            if self.config.user and parts[2].split(":", 1)[0] != self.config.user:
                failures.append("HF_CACHE_MEMBER_OWNER_MISMATCH:" + name)
            observed = _remote_hash(self._read(build_sha256_command(path)), path)
            observed_hashes[name] = observed
            rows.append({"name": name, "size": int(parts[3]), "sha256": observed})
            if observed != expected_hash:
                failures.append("HF_CACHE_MEMBER_SHA256_MISMATCH:" + name)
        observed_inventory = sha256_digest(sorted(rows, key=lambda row: str(row["name"])))
        return HuggingFaceCacheVerificationObservation(
            status="PASS" if not failures else "FAIL", snapshot_directory=snapshot,
            expected_inventory_sha256=expected_inventory_sha256,
            observed_inventory_sha256=observed_inventory if observed_hashes else None,
            files=tuple(sorted(expected_member_sha256)), observed_hashes=observed_hashes,
            failures=tuple(sorted(set(failures))), remote_writes_performed=False,
            verified_at=datetime.now(timezone.utc),
        )

    def verify_sif(self, *, destination_path: str, runtime_binary: str) -> TargetArtifactVerification:
        destination = _safe_remote_path(destination_path)
        failures: list[str] = []
        try:
            remote_hash = _remote_hash(self._read(build_sha256_command(destination)), destination)
        except Exception:
            remote_hash = None
            failures.append("REMOTE_SHA256_VERIFICATION_FAILED")
        stat_result = self._read(build_remote_stat_command(destination))
        mode_owner = _stat_value(stat_result.stdout) if stat_result.return_code == 0 else None
        if stat_result.return_code != 0:
            failures.append("REMOTE_STAT_VERIFICATION_FAILED")
        else:
            stat_parts = _stat_parts(stat_result.stdout)
            if stat_parts is None or stat_parts[0] != "regular file":
                failures.append("TARGET_NOT_REGULAR_FILE")
            if stat_parts is None or stat_parts[1] != "600":
                failures.append("TARGET_PERMISSIONS_NOT_PRIVATE")
            if self.config.user and stat_parts is not None and stat_parts[2].split(":", 1)[0] != self.config.user:
                failures.append("TARGET_OWNER_MISMATCH")
        if self._read(("test", "-L", destination)).return_code == 0:
            failures.append("TARGET_SYMLINK_REJECTED")
        version_result = self._read(build_runtime_version_command(runtime_binary))
        runtime_version = _first_line(version_result.stdout) if version_result.return_code == 0 else None
        if version_result.return_code != 0:
            failures.append("TARGET_RUNTIME_VERSION_CHECK_FAILED")
        inspect_result = self._read(build_runtime_inspect_command(runtime_binary, destination))
        if inspect_result.return_code != 0:
            failures.append("SIF_INSPECT_FAILED")
        list_result = self._read(build_sif_list_command(runtime_binary, destination))
        if list_result.return_code != 0:
            failures.append("SIF_LIST_FAILED")
        return TargetArtifactVerification(
            status="PASS" if not failures else "FAIL",
            target_path=destination,
            remote_sha256=remote_hash,
            remote_mode_owner=mode_owner,
            runtime_version=runtime_version,
            sif_inspect_status="PASS" if inspect_result.return_code == 0 else "FAIL",
            sif_list_status="PASS" if list_result.return_code == 0 else "FAIL",
            failures=tuple(sorted(set(failures))),
            verified_at=datetime.now(timezone.utc),
        )
