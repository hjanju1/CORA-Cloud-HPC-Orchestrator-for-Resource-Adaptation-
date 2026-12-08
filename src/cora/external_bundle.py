"""Fail-closed loader for an operator-supplied P0-C evidence bundle.

The public core intentionally does not ship the historical P0-C application,
container bytes, model files, or private evidence. A future operator may
provide those inputs outside the repository by setting ``CORA_P0C_BUNDLE_ROOT``.
This module only relocates inputs; it does not approve, convert, stage, submit,
or certify anything.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
from typing import Any


SCHEMA_VERSION = "cora." + "p" + "0" + "c" + ".external-bundle/v1"
REQUIRED_FILES = (
    "source_file",
    "dockerfile",
    "model_manifest",
    "dataset_contract",
    "semantic_contract",
    "semantic_revision",
    "oci_inspection",
    "artifact_binding",
    "oci_artifact",
)


class P0CBundleError(ValueError):
    """The external bundle is missing, unsafe, or internally inconsistent."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_relative_path(value: Any, *, key: str) -> Path:
    if not isinstance(value, str) or not value or "\x00" in value:
        raise P0CBundleError(f"P0C_BUNDLE_INVALID_PATH={key}")
    path = Path(value)
    if path.is_absolute() or ".." in path.parts:
        raise P0CBundleError(f"P0C_BUNDLE_UNSAFE_PATH={key}")
    return path


def _resolve_file(root: Path, relative: Path, *, key: str) -> Path:
    path = root / relative
    if path.is_symlink() or not path.is_file():
        raise P0CBundleError(f"P0C_BUNDLE_FILE_MISSING_OR_SYMLINKED={key}")
    resolved = path.resolve()
    try:
        resolved.relative_to(root.resolve())
    except ValueError as exc:
        raise P0CBundleError(f"P0C_BUNDLE_FILE_OUTSIDE_ROOT={key}") from exc
    return resolved


@dataclass(frozen=True)
class P0CExternalBundle:
    """Validated paths and metadata for one external P0-C bundle."""

    root: Path
    manifest: dict[str, Any]
    files: dict[str, Path]

    @property
    def bundle_id(self) -> str:
        return str(self.manifest["bundle_id"])

    @property
    def source_revision(self) -> str:
        return str(self.manifest["source_revision"])

    def path(self, key: str) -> Path:
        try:
            return self.files[key]
        except KeyError as exc:
            raise P0CBundleError(f"P0C_BUNDLE_FILE_KEY_UNKNOWN={key}") from exc

    def reference(self, key: str) -> str:
        """Return a portable bundle-relative evidence reference."""

        return self.path(key).relative_to(self.root.resolve()).as_posix()


def load_external_bundle(root: Path | str | None = None) -> P0CExternalBundle | None:
    """Load and hash-check the configured external bundle, if any."""

    raw_root = root if root is not None else os.environ.get("CORA_P0C_BUNDLE_ROOT")
    if not raw_root:
        return None
    root_path = Path(raw_root).expanduser()
    if not root_path.is_absolute() or root_path.is_symlink() or not root_path.is_dir():
        raise P0CBundleError("P0C_BUNDLE_ROOT_INVALID")
    root_path = root_path.resolve()
    manifest_path = _resolve_file(root_path, Path("bundle.json"), key="bundle_manifest")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise P0CBundleError("P0C_BUNDLE_MANIFEST_UNREADABLE") from exc
    if not isinstance(manifest, dict) or manifest.get("schema_version") != SCHEMA_VERSION:
        raise P0CBundleError("P0C_BUNDLE_SCHEMA_UNSUPPORTED")
    if manifest.get("workload_family") != "P0-C":
        raise P0CBundleError("P0C_BUNDLE_WORKLOAD_FAMILY_MISMATCH")
    for field in ("bundle_id", "source_revision"):
        if not isinstance(manifest.get(field), str) or not manifest[field].strip():
            raise P0CBundleError(f"P0C_BUNDLE_{field.upper()}_MISSING")

    declared_files = manifest.get("files")
    declared_hashes = manifest.get("sha256")
    if not isinstance(declared_files, dict) or not isinstance(declared_hashes, dict):
        raise P0CBundleError("P0C_BUNDLE_FILE_MANIFEST_MISSING")

    files: dict[str, Path] = {}
    for key in REQUIRED_FILES:
        relative = _safe_relative_path(declared_files.get(key), key=key)
        path = _resolve_file(root_path, relative, key=key)
        expected = declared_hashes.get(key)
        if not isinstance(expected, str) or len(expected) != 64:
            raise P0CBundleError(f"P0C_BUNDLE_SHA256_MISSING={key}")
        observed = _sha256(path)
        if observed != expected.lower():
            raise P0CBundleError(f"P0C_BUNDLE_SHA256_MISMATCH={key}")
        files[key] = path
    return P0CExternalBundle(root=root_path, manifest=manifest, files=files)


__all__ = ["P0CBundleError", "P0CExternalBundle", "REQUIRED_FILES", "SCHEMA_VERSION", "load_external_bundle"]
