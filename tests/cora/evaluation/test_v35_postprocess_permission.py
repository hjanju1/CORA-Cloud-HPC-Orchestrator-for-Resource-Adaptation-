from __future__ import annotations

import os
from pathlib import Path
import stat

from cora.evaluation.result_plane import (
    ResultDirectoryMetadata,
    create_result_directory,
    verify_result_directory,
)


def _logical_nfs_metadata(path: Path) -> ResultDirectoryMetadata:
    value = path.stat()
    return ResultDirectoryMetadata(uid=value.st_uid, gid=31415, mode=value.st_mode)


def test_v34_2755_reproduction_and_corrected_creation_policy(tmp_path: Path) -> None:
    parent = tmp_path / "execution" / "fixed" / "collector"
    parent.mkdir(parents=True)
    parent.chmod(0o2770)

    previous = os.umask(0o022)
    try:
        legacy = parent / "legacy-aggregate"
        legacy.mkdir(mode=0o777)
        legacy_mode = legacy.stat().st_mode & 0o7777

        corrected = parent / "aggregate"
        create_result_directory(corrected, metadata_provider=_logical_nfs_metadata)
        corrected_mode = corrected.stat().st_mode & 0o7777
    finally:
        os.umask(previous)

    assert legacy_mode == 0o2755
    assert corrected_mode == 0o2770
    assert verify_result_directory(
        corrected, metadata_provider=_logical_nfs_metadata
    )["status"] == "PASS"


def test_nested_fixed_dynamic_collective_paths_share_one_policy(tmp_path: Path) -> None:
    root = tmp_path / "execution"
    root.mkdir()
    root.chmod(0o2770)
    paths = [
        root / "fixed" / "collector" / "aggregate",
        root / "dynamic" / "collector" / "aggregate",
        root / "collective" / "collector" / "aggregate",
    ]
    for path in paths:
        current = path
        missing = []
        while not current.exists():
            missing.append(current)
            current = current.parent
        for item in reversed(missing):
            create_result_directory(item, metadata_provider=_logical_nfs_metadata)
        observed = path.stat().st_mode
        assert observed & stat.S_ISGID
        assert observed & stat.S_IWGRP
        assert not observed & stat.S_IWOTH
        assert verify_result_directory(
            path, metadata_provider=_logical_nfs_metadata
        )["gid"] == 31415
