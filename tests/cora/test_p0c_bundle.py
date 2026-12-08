from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from cora.external_bundle import P0CBundleError, REQUIRED_FILES, SCHEMA_VERSION, load_external_bundle


def _write_bundle(root: Path) -> None:
    files = {}
    hashes = {}
    for index, key in enumerate(REQUIRED_FILES):
        relative = Path("payload") / f"{key}.dat"
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        content = (f"approved-{key}-{index}\n").encode("utf-8")
        path.write_bytes(content)
        files[key] = relative.as_posix()
        hashes[key] = hashlib.sha256(content).hexdigest()
    (root / "bundle.json").write_text(
        json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "workload_family": "P0-C",
                "bundle_id": "p0c-test-bundle",
                "source_revision": "test-source-revision",
                "files": files,
                "sha256": hashes,
            }
        ),
        encoding="utf-8",
    )


def test_external_bundle_is_hash_checked(tmp_path: Path) -> None:
    _write_bundle(tmp_path)
    bundle = load_external_bundle(tmp_path)

    assert bundle is not None
    assert bundle.bundle_id == "p0c-test-bundle"
    assert bundle.path("source_file").is_file()
    assert bundle.reference("oci_artifact") == "payload/oci_artifact.dat"


def test_external_bundle_rejects_modified_file(tmp_path: Path) -> None:
    _write_bundle(tmp_path)
    (tmp_path / "payload" / "oci_artifact.dat").write_text("changed\n", encoding="utf-8")

    with pytest.raises(P0CBundleError, match="SHA256_MISMATCH=oci_artifact"):
        load_external_bundle(tmp_path)


def test_external_bundle_rejects_traversal_and_symlink(tmp_path: Path) -> None:
    _write_bundle(tmp_path)
    manifest_path = tmp_path / "bundle.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["files"]["source_file"] = "../outside.txt"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(P0CBundleError, match="UNSAFE_PATH=source_file"):
        load_external_bundle(tmp_path)

    _write_bundle(tmp_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    source_path = tmp_path / "payload" / "source_file.dat"
    source_path.unlink()
    source_path.symlink_to(tmp_path / "payload" / "model_manifest.dat")
    with pytest.raises(P0CBundleError, match="MISSING_OR_SYMLINKED=source_file"):
        load_external_bundle(tmp_path)
