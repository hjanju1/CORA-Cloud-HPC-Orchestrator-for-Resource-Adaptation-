"""Bounded SSH transport; no arbitrary shell or mutation authority."""

from __future__ import annotations

import subprocess
import shlex
from typing import Protocol, Sequence

from .commands import validate_mutating_command, validate_read_only_command
from .models import MN5ProviderConfig, RemoteCommandResult


class ProviderAccessUnavailable(RuntimeError):
    pass


class CommandTransport(Protocol):
    def run(self, argv: Sequence[str], *, allow_test_only: bool = False, input_text: str | None = None) -> RemoteCommandResult:
        ...


class MN5SSHTransport:
    def __init__(self, config: MN5ProviderConfig) -> None:
        self.config = config

    def run(
        self,
        argv: Sequence[str],
        *,
        allow_test_only: bool = False,
        input_text: str | None = None,
    ) -> RemoteCommandResult:
        command = validate_read_only_command(argv, allow_test_only=allow_test_only)
        if not self.config.host:
            raise ProviderAccessUnavailable("CORA_MN5_HOST is not configured")
        destination = f"{self.config.user}@{self.config.host}" if self.config.user else self.config.host
        ssh_argv = (
            "ssh", "-T", "-o", "BatchMode=yes", "-p", str(self.config.port), destination,
            shlex.join(command),
        )
        completed = subprocess.run(
            list(ssh_argv),
            input=input_text,
            capture_output=True,
            text=True,
            check=False,
            shell=False,
            timeout=30,
        )
        return RemoteCommandResult(
            argv=command,
            return_code=completed.returncode,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )


class MN5SSHMutationTransport:
    """Provider-owned mutation transport; arbitrary shell text is impossible."""

    def __init__(self, config: MN5ProviderConfig, *, timeout: int = 1800) -> None:
        self.config = config
        self.timeout = timeout

    def run(self, argv: Sequence[str], *, input_text: str | None = None) -> RemoteCommandResult:
        command = validate_mutating_command(argv)
        if not self.config.host:
            raise ProviderAccessUnavailable("CORA_MN5_HOST is not configured")
        destination = f"{self.config.user}@{self.config.host}" if self.config.user else self.config.host
        ssh_argv = (
            "ssh", "-o", "BatchMode=yes", "-p", str(self.config.port), destination,
            shlex.join(command),
        )
        completed = subprocess.run(
            list(ssh_argv), input=input_text, capture_output=True, text=True,
            check=False, shell=False, timeout=self.timeout,
        )
        return RemoteCommandResult(
            argv=command, return_code=completed.returncode,
            stdout=completed.stdout, stderr=completed.stderr,
        )


class MN5TransferTransport:
    """Exact-file SCP transport with no wildcard or remote-command authority."""

    def __init__(self, config: MN5ProviderConfig, *, timeout: int = 1800) -> None:
        self.config = config
        self.timeout = timeout

    def _destination(self) -> str:
        if not self.config.transfer_host:
            raise ProviderAccessUnavailable("CORA_MN5_TRANSFER_HOST is not configured")
        return f"{self.config.transfer_user}@{self.config.transfer_host}" if self.config.transfer_user else self.config.transfer_host

    def put(self, local_path: str, remote_path: str) -> RemoteCommandResult:
        if not local_path.startswith("/") or not remote_path.startswith("/"):
            raise ValueError("transfer paths must be absolute")
        argv = ("scp", "-o", "BatchMode=yes", "-P", str(self.config.port), local_path, f"{self._destination()}:{remote_path}")
        completed = subprocess.run(list(argv), capture_output=True, text=True, check=False, shell=False, timeout=self.timeout)
        return RemoteCommandResult(argv=argv, return_code=completed.returncode, stdout=completed.stdout, stderr=completed.stderr)

    def get(self, remote_path: str, local_path: str) -> RemoteCommandResult:
        if not remote_path.startswith("/") or not local_path.startswith("/"):
            raise ValueError("transfer paths must be absolute")
        argv = ("scp", "-o", "BatchMode=yes", "-P", str(self.config.port), f"{self._destination()}:{remote_path}", local_path)
        completed = subprocess.run(list(argv), capture_output=True, text=True, check=False, shell=False, timeout=self.timeout)
        return RemoteCommandResult(argv=argv, return_code=completed.returncode, stdout=completed.stdout, stderr=completed.stderr)
