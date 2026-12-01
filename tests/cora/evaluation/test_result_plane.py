from __future__ import annotations

import os
from pathlib import Path
import stat

import pytest

from cora.evaluation.result_plane import (
    ResultDirectoryMetadata,
    ResultPlanePolicyError,
    create_result_directory,
    result_plane_policy,
    verify_result_directory,
)


def _logical_nfs_metadata(path: Path) -> ResultDirectoryMetadata:
    value = path.stat()
    return ResultDirectoryMetadata(
        uid=value.st_uid,
        gid=31415,
        mode=value.st_mode,
    )


def _prepared_parent(tmp_path: Path) -> Path:
    parent = tmp_path / "prepared"
    parent.mkdir()
    os.chmod(parent, 0o2770)
    return parent


def test_canonical_policy_creates_setgid_group_writable_tree(tmp_path: Path) -> None:
    parent = _prepared_parent(tmp_path)
    fixed = parent / "fixed"
    collector = fixed / "collector"
    aggregate = collector / "aggregate"

    create_result_directory(fixed, metadata_provider=_logical_nfs_metadata)
    create_result_directory(collector, metadata_provider=_logical_nfs_metadata)
    create_result_directory(aggregate, metadata_provider=_logical_nfs_metadata)

    for path in (fixed, collector, aggregate):
        observed = path.stat().st_mode
        assert observed & stat.S_ISGID
        assert observed & stat.S_IWGRP
        assert not observed & stat.S_IWOTH
        assert verify_result_directory(
            path, metadata_provider=_logical_nfs_metadata
        )["status"] == "PASS"


def test_default_0022_is_overridden_only_for_creation_and_restored(tmp_path: Path) -> None:
    parent = _prepared_parent(tmp_path)
    previous = os.umask(0o022)
    try:
        path = parent / "aggregate"
        create_result_directory(path, metadata_provider=_logical_nfs_metadata)
        assert os.umask(0) == 0o022
        os.umask(0o022)
        assert (path.stat().st_mode & 0o7777) == 0o2770
    finally:
        os.umask(previous)


def test_policy_fails_closed_without_group_write_or_setgid(tmp_path: Path) -> None:
    path = tmp_path / "bad"
    path.mkdir(mode=0o755)
    with pytest.raises(ResultPlanePolicyError, match="setgid,group_write"):
        verify_result_directory(
            path,
            metadata_provider=lambda value: ResultDirectoryMetadata(
                uid=1000,
                gid=31415,
                mode=stat.S_IFDIR | 0o755,
            ),
        )


def test_policy_is_create_verify_continue_and_has_no_repair_operation() -> None:
    policy = result_plane_policy()
    assert policy["umask"] == "0007"
    assert policy["directory_mode"] == "2770"
    assert policy["post_create_chmod_repair"] is False
    assert policy["ordering"] == "CREATE_VERIFY_CONTINUE"
