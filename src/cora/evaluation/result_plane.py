"""Canonical shared result-plane directory policy.

The result plane is an NFS-backed shared namespace in live execution.  This
module deliberately owns only creation and validation policy; it never repairs
an invalid directory after creation.  A caller must prepare the parent with
the shared setgid bit, then use :func:`create_result_directory` for each child.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import os
from pathlib import Path
import stat
from typing import Callable, Iterator


SHARED_RESULT_PLANE_GID = int(os.environ.get("SHARED_RESULT_PLANE_GID", "31415"))
RESULT_PLANE_UMASK = 0o007
RESULT_DIRECTORY_CREATE_MODE = 0o770
RESULT_DIRECTORY_MODE = 0o2770


class ResultPlanePolicyError(ValueError):
    """Raised when a shared result-plane directory violates its invariant."""


@dataclass(frozen=True)
class ResultDirectoryMetadata:
    """Numeric metadata used by the validator and offline NFS model."""

    uid: int
    gid: int
    mode: int


MetadataProvider = Callable[[Path], ResultDirectoryMetadata]


@contextmanager
def result_plane_umask() -> Iterator[None]:
    """Set the result-plane umask for one creation operation and restore it."""

    previous = os.umask(RESULT_PLANE_UMASK)
    try:
        yield
    finally:
        os.umask(previous)


def metadata_from_stat(path: Path) -> ResultDirectoryMetadata:
    """Read numeric metadata from the local/NFS filesystem without name lookups."""

    value = path.stat()
    return ResultDirectoryMetadata(uid=value.st_uid, gid=value.st_gid, mode=value.st_mode)


def validate_result_directory_metadata(
    path: Path | str,
    metadata: ResultDirectoryMetadata,
    *,
    expected_gid: int = SHARED_RESULT_PLANE_GID,
) -> dict[str, object]:
    """Validate one directory's complete shared result-plane invariant."""

    path = Path(path)
    mode = metadata.mode & 0o7777
    actual = {
        "path": str(path),
        "uid": metadata.uid,
        "gid": metadata.gid,
        "mode": f"{mode:04o}",
        "setgid": bool(mode & stat.S_ISGID),
        "group_write": bool(mode & stat.S_IWGRP),
        "other_write": bool(mode & stat.S_IWOTH),
    }
    failures: list[str] = []
    if not stat.S_ISDIR(metadata.mode):
        failures.append("directory")
    if metadata.gid != expected_gid:
        failures.append("gid")
    if not actual["setgid"]:
        failures.append("setgid")
    if not actual["group_write"]:
        failures.append("group_write")
    if actual["other_write"]:
        failures.append("other_write")
    if failures:
        raise ResultPlanePolicyError(
            "result-plane directory invariant failed "
            f"path={path} expected_gid={expected_gid} expected_mode=2770 "
            f"actual={actual} failures={','.join(failures)}"
        )
    return actual | {
        "expected_gid": expected_gid,
        "expected_mode": "2770",
        "status": "PASS",
    }


def verify_result_directory(
    path: Path | str,
    *,
    expected_gid: int = SHARED_RESULT_PLANE_GID,
    metadata_provider: MetadataProvider | None = None,
) -> dict[str, object]:
    """Verify an existing directory; never modify it."""

    path = Path(path)
    provider = metadata_provider or metadata_from_stat
    return validate_result_directory_metadata(
        path, provider(path), expected_gid=expected_gid
    )


def create_result_directory(
    path: Path | str,
    *,
    expected_gid: int = SHARED_RESULT_PLANE_GID,
    parents: bool = False,
    exist_ok: bool = False,
    metadata_provider: MetadataProvider | None = None,
) -> dict[str, object]:
    """Create one shared directory under ``umask 0007`` and verify it.

    The helper intentionally does not call ``chmod`` or ``chown``.  Setgid and
    GID must come from the prepared parent/filesystem semantics; a failed
    verification is a hard error rather than an invitation to repair metadata.
    ``parents=True`` is implemented one component at a time so every newly
    created directory is verified before its child is created.
    """

    path = Path(path)
    provider = metadata_provider or metadata_from_stat
    if parents:
        missing: list[Path] = []
        cursor = path
        while not cursor.exists():
            missing.append(cursor)
            if cursor.parent == cursor:
                break
            cursor = cursor.parent
        for item in reversed(missing):
            create_result_directory(
                item,
                expected_gid=expected_gid,
                parents=False,
                exist_ok=False,
                metadata_provider=provider,
            )
        return verify_result_directory(
            path, expected_gid=expected_gid, metadata_provider=provider
        )

    if path.exists():
        if not exist_ok:
            raise ResultPlanePolicyError(f"result-plane directory already exists: {path}")
        return verify_result_directory(
            path, expected_gid=expected_gid, metadata_provider=provider
        )

    with result_plane_umask():
        path.mkdir(mode=RESULT_DIRECTORY_CREATE_MODE, parents=False, exist_ok=exist_ok)
    return verify_result_directory(
        path, expected_gid=expected_gid, metadata_provider=provider
    )


def result_plane_policy() -> dict[str, object]:
    """Return a serializable copy of the canonical policy."""

    return {
        "shared_gid": SHARED_RESULT_PLANE_GID,
        "umask": "0007",
        "directory_mode": "2770",
        "setgid": True,
        "group_write": True,
        "other_write": False,
        "post_create_chmod_repair": False,
        "failure_behavior": "FAIL_CLOSED",
        "ordering": "CREATE_VERIFY_CONTINUE",
    }
