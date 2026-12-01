from __future__ import annotations

import hashlib

from cora.providers.mn5_slurm.commands import (
    CommandPolicyError,
    build_filesystem_device_command,
)
from cora.providers.mn5_slurm.models import MN5ProviderConfig, RemoteCommandResult
from cora.providers.mn5_slurm.staging import MN5StagingActions


def test_filesystem_device_probe_is_allowlisted_and_safe():
    assert build_filesystem_device_command("/gpfs/run/model-cache") == (
        "stat", "-c", "%d", "/gpfs/run/model-cache"
    )
    try:
        build_filesystem_device_command("/gpfs/run/../escape")
    except CommandPolicyError:
        pass
    else:
        raise AssertionError("unsafe device-probe path was accepted")


def test_hf_cache_provider_exclusive_hardlink_publication_and_verification(monkeypatch):
    config = MN5ProviderConfig(host="login.example", user="operator")
    actions = MN5StagingActions(config)
    source = "/gpfs/run/model-cache"
    root = source
    snapshot = source + "/models--Qwen--Qwen2.5-0.5B-Instruct/snapshots/" + "a" * 40
    members = {name: hashlib.sha256(name.encode()).hexdigest() for name in ("config.json", "weights.bin")}
    directories = {source}
    files = set()
    calls = []

    def result(command, return_code=0, stdout=""):
        return RemoteCommandResult(argv=tuple(command), return_code=return_code, stdout=stdout)

    def read(command):
        command = tuple(command)
        calls.append(("read", command))
        if command[:1] == ("test",):
            flag, path = command[1], command[2]
            if flag == "-L":
                return result(command, 1)
            if flag == "-e":
                return result(command, 0 if path in files or path in directories else 1)
            if flag == "-d":
                return result(command, 0 if path in directories else 1)
            if flag == "-w":
                return result(command, 0 if path in directories else 1)
        if command[:3] == ("stat", "-c", "%d"):
            return result(command, stdout="99\n")
        if command[:3] == ("stat", "-c", "%F|%a|%U:%G|%s"):
            path = command[-1]
            if path in directories:
                return result(command, stdout="directory|700|operator:project|0\n")
            if path in files or path.startswith(source + "/"):
                return result(command, stdout="regular file|600|operator:project|1\n")
            return result(command, return_code=1)
        if command[:1] == ("sha256sum",):
            path = command[-1]
            name = path.rsplit("/", 1)[-1]
            return result(command, stdout=members.get(name, "0" * 64) + "  " + path + "\n")
        raise AssertionError(f"unexpected read command: {command}")

    def mutate(command):
        command = tuple(command)
        calls.append(("mutate", command))
        if command[:3] == ("mkdir", "-p", "-m"):
            directories.add(command[-1])
            return result(command)
        if command[:2] == ("mkdir", "-m"):
            if command[-1] in directories:
                return result(command, 1)
            directories.add(command[-1])
            return result(command)
        if command[:2] == ("chmod", "600"):
            return result(command)
        if command[:2] == ("chmod", "00700"):
            return result(command)
        if command[:2] == ("ln", "-T"):
            files.add(command[-1])
            return result(command)
        raise AssertionError(f"unexpected mutate command: {command}")

    monkeypatch.setattr(actions, "_read", read)
    monkeypatch.setattr(actions, "_mutate", mutate)

    preflight = actions.preflight_huggingface_cache(
        source_directory=source,
        cache_root=root,
        snapshot_directory=snapshot,
        approved_target_root="/gpfs/run",
        expected_member_sha256=members,
    )
    assert preflight.failures == ()
    assert preflight.same_filesystem is True

    publication = actions.publish_huggingface_cache(
        source_directory=source,
        cache_root=root,
        snapshot_directory=snapshot,
        approved_target_root="/gpfs/run",
        attempt_id="cache-publish-001",
        expected_member_sha256=members,
        expected_inventory_sha256="e" * 64,
    )
    assert publication.status == "SUCCEEDED"
    assert publication.hardlinks_published == 2
    assert publication.remote_writes_performed is True
    assert any(command[0] == "mutate" and command[1][:2] == ("ln", "-T") for command in calls)

    verification = actions.verify_huggingface_cache(
        snapshot_directory=snapshot,
        expected_member_sha256=members,
        expected_inventory_sha256="e" * 64,
    )
    assert verification.status == "PASS"
    assert verification.remote_writes_performed is False
    assert verification.observed_hashes == members


def test_hf_cache_provider_rejects_existing_snapshot_before_mutation(monkeypatch):
    config = MN5ProviderConfig(host="login.example", user="operator")
    actions = MN5StagingActions(config)
    source = "/gpfs/run/model-cache"
    snapshot = source + "/models--org--model/snapshots/" + "a" * 40
    members = {"config.json": hashlib.sha256(b"config.json").hexdigest()}
    calls = []

    def read(command):
        command = tuple(command)
        calls.append(command)
        if command[:2] == ("test", "-e") and command[-1] == snapshot:
            return RemoteCommandResult(argv=command, return_code=0)
        if command[:2] == ("test", "-L"):
            return RemoteCommandResult(argv=command, return_code=1)
        if command[:2] == ("test", "-d") or command[:2] == ("test", "-w"):
            return RemoteCommandResult(argv=command, return_code=0)
        if command[:3] == ("stat", "-c", "%d"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="99\n")
        if command[:3] == ("stat", "-c", "%F|%a|%U:%G|%s"):
            return RemoteCommandResult(argv=command, return_code=0, stdout="regular file|600|operator:project|1\n")
        if command[:1] == ("sha256sum",):
            return RemoteCommandResult(argv=command, return_code=0, stdout=members["config.json"] + "  " + command[-1] + "\n")
        raise AssertionError(f"unexpected command: {command}")

    def mutate(command):
        raise AssertionError(f"no mutation expected: {command}")

    monkeypatch.setattr(actions, "_read", read)
    monkeypatch.setattr(actions, "_mutate", mutate)
    publication = actions.publish_huggingface_cache(
        source_directory=source,
        cache_root=source,
        snapshot_directory=snapshot,
        approved_target_root="/gpfs/run",
        attempt_id="cache-publish-conflict",
        expected_member_sha256=members,
        expected_inventory_sha256="e" * 64,
    )
    assert publication.status == "FAILED"
    assert "HF_CACHE_SNAPSHOT_ALREADY_EXISTS" in publication.failures
