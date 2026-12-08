#!/usr/bin/env python3

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import shlex
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
RUN_ROOT = Path(os.environ.get("CORA_RUN_ROOT", str(ROOT / "demo" / "live" / "runs"))).expanduser()
ACTIVE_RUN = Path(os.environ.get("CORA_ACTIVE_RUN", str(ROOT / "demo" / "live" / ".active-run"))).expanduser()

OPERATOR_ENV = ROOT / ".cora-operator.env"
MN5_PROFILE = ROOT / "config" / "targets" / "mn5_declared.yaml"

SEMANTIC_REVISION = (
    ROOT
    / "evidence"
    / "cora06"
    / "20261027T164731Z"
    / "semantic_evidence_gate"
    / "revision"
    / "semantic_evidence_revision.json"
)

EXPECTED_SEMANTIC_REVISION_ID = "semantic-evidence-application-contract-v1"
EXPECTED_SEMANTIC_REVISION_HASH = (
    "913b76eaac944e776405949a38917cd0ead7139dc6d25493c876f923428bf7c8"
)

OCI_INSPECTION_EVIDENCE = (
    ROOT
    / "evidence"
    / "cora05"
    / "20261026T184040Z"
    / "artifacts"
    / "oci_inspection.json"
)
P0C_ARTIFACT_LOCATION_EVIDENCE = (
    ROOT
    / "evidence"
    / "artifact-binding"
    / "p0c-webinar-oci-relocation.json"
)
P0C_ARTIFACT_BINDING_NAME = "00-p0c-artifact-binding.json"
EXPECTED_OCI_ARCHIVE_SHA256 = (
    "814381279d5c502f6959fbd2d25d5c0fa79ba7b67f21fb487d596f92e674e8af"
)
PLANNING_ARTIFACT_NAMES = (
    "05-artifact-manifest.json",
    "05-artifact-resolution-plan.json",
    "06-target-validation.json",
    "06-target-capability-passport.json",
    "07-work-partition-plan.json",
    "08-architecture-candidates.json",
    "09-candidate-evaluations.json",
    "10-candidate-review-packet.json",
    "11-candidate-selection.json",
    "11-blueprint-preview.json",
    "11-blueprint-preview.yaml",
    "11-execution-blueprint.json",
    "11-execution-blueprint.yaml",
    "11-human-decision-request.txt",
    "12-approval-request.txt",
    "12-preparation-authorization.json",
    "12-preparation-authorization-result.json",
)

POST_STAGING_READINESS_NAME = "15-post-staging-readiness.json"
EXECUTION_SPECIFICATION_NAME = "15-execution-specification.json"
SLURM_SCRIPT_NAME = "15-slurm-script.sh"
LEGACY_POST_STAGING_READINESS_NAME = "14-post-staging-readiness.json"
LEGACY_EXECUTION_SPECIFICATION_NAME = "14-execution-specification.json"
LEGACY_SLURM_SCRIPT_NAME = "14-slurm-script.sh"
FINAL_EXECUTION_SPECIFICATION_NAME = "16-execution-specification.json"
FINAL_APPROVAL_PACKET_NAME = "16-execution-approval-packet.json"
FINAL_SLURM_SCRIPT_NAME = "16-slurm-script.sh"
HISTORICAL_FINAL_READINESS_NAME = "16-final-execution-readiness.json"
OUTPUT_REQUEST_NAME = "16-output-preparation-request.json"
OUTPUT_AUTHORIZATION_NAME = "16-output-preparation-authorization.json"
OUTPUT_AUTHORIZATION_RESULT_NAME = "16-output-preparation-authorization-result.json"
OUTPUT_PREFLIGHT_NAME = "16-output-preparation-preflight.json"
HISTORICAL_SCHEDULER_VALIDATION_NAME = "16-scheduler-test-only-validation.json"
SCHEDULER_VALIDATION_NAME = "17-scheduler-test-only-validation.json"
OUTPUT_RECOVERY_REQUEST_NAME = "17-output-recovery-request.json"
OUTPUT_RECOVERY_AUTHORIZATION_NAME = "17-output-recovery-authorization.json"
OUTPUT_RECOVERY_AUTHORIZATION_RESULT_NAME = "17-output-recovery-authorization-result.json"
OUTPUT_AUTHORIZATION_CORRECTIONS_DIRNAME = "output-authorization-corrections"
OUTPUT_AUTHORIZATION_CORRECTION_AUTH_NAME = "authorization-correction.json"
OUTPUT_AUTHORIZATION_CORRECTION_RESULT_NAME = "authorization-correction-result.json"
OUTPUT_AUTHORIZATION_CORRECTION_PREFLIGHT_NAME = "preflight.json"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def stamp() -> str:
    return utcnow().strftime("%Y%m%dT%H%M%SZ")


def dump(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    return value


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(dump(value), indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )


def write_json_exclusive(path: Path, value: Any) -> None:
    """Write new governance evidence without replacing an existing record."""

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as handle:
        json.dump(dump(value), handle, indent=2, sort_keys=True, default=str)
        handle.write("\n")


def write_text(path: Path, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _p0c_external_bundle() -> Any | None:
    """Return the validated external P0-C bundle, if configured."""

    from cora.external_bundle import load_external_bundle

    return load_external_bundle()


def _p0c_bundle_root() -> Path | None:
    bundle = _p0c_external_bundle()
    return bundle.root if bundle is not None else None


def preserve_planning_artifacts(path: Path) -> Path | None:
    """Preserve generated planning evidence before a new plan replaces it."""

    existing = [path / name for name in PLANNING_ARTIFACT_NAMES if (path / name).is_file()]
    if not existing:
        return None

    base = utcnow().strftime("%Y%m%dT%H%M%SZ")
    history_root = path / "planning-history"
    destination = history_root / base
    suffix = 1
    while destination.exists():
        destination = history_root / f"{base}-{suffix}"
        suffix += 1
    destination.mkdir(parents=True, exist_ok=False)
    for source in existing:
        shutil.copy2(source, destination / source.name)
    write_json(
        destination / "preservation.json",
        {
            "status": "PRESERVED",
            "source_run": path.name,
            "files": [source.name for source in existing],
        },
    )
    return destination


def _repo_relative_path(value: str, *, label: str) -> Path:
    """Resolve a declared repository-relative path without traversal or links."""

    candidate = Path(value)
    if candidate.is_absolute() or ".." in candidate.parts:
        raise SystemExit(f"{label}_UNSUPPORTED_LOCATION={value}")
    resolved = (ROOT / candidate).resolve()
    try:
        resolved.relative_to(ROOT.resolve())
    except ValueError as exc:
        raise SystemExit(f"{label}_OUTSIDE_REPOSITORY={value}") from exc
    return resolved


def _artifact_binding_declaration(run_path: Path | None) -> tuple[Path, dict[str, Any]]:
    """Load the immutable repo declaration or a copy bound to one fresh run."""

    if run_path is not None and (run_path / P0C_ARTIFACT_BINDING_NAME).is_file():
        declaration_path = run_path / P0C_ARTIFACT_BINDING_NAME
    else:
        bundle = _p0c_external_bundle()
        declaration_path = bundle.path("artifact_binding") if bundle is not None else P0C_ARTIFACT_LOCATION_EVIDENCE
    if declaration_path.is_symlink() or not declaration_path.is_file():
        raise SystemExit(f"P0C_ARTIFACT_BINDING_MISSING={declaration_path}")
    declaration = read_json(declaration_path)
    if not isinstance(declaration, dict):
        raise SystemExit("P0C_ARTIFACT_BINDING_INVALID")
    if declaration.get("schema_version") != "cora.p0c.artifact-location/v1":
        raise SystemExit("P0C_ARTIFACT_BINDING_SCHEMA_UNSUPPORTED")
    return declaration_path, declaration


def _verified_oci_artifact(run_path: Path | None = None) -> tuple[Path, dict[str, Any], str]:
    """Verify relocated OCI bytes against immutable inspection evidence.

    The run-local declaration selects a repository-local byte location.  The
    original inspection record remains the source of truth for source identity,
    size, archive hash, embedded dependencies, and the OCI manifest digest.
    """

    declaration_path, declaration = _artifact_binding_declaration(run_path)
    bundle = _p0c_external_bundle()
    if bundle is not None:
        artifact_path = bundle.path("oci_artifact")
        inspection_path = bundle.path("oci_inspection")
        inspection_reference = bundle.reference("oci_inspection")
    else:
        relative_path = declaration.get("relative_path")
        if not isinstance(relative_path, str) or not relative_path:
            raise SystemExit("P0C_ARTIFACT_BINDING_PATH_MISSING")
        artifact_path = _repo_relative_path(relative_path, label="P0C_ARTIFACT")
        inspection_path = OCI_INSPECTION_EVIDENCE
        inspection_reference = str(OCI_INSPECTION_EVIDENCE.relative_to(ROOT))

    configured = os.environ.get("CORA_P0C_OCI_ARTIFACT")
    if configured:
        configured_path = Path(configured).expanduser()
        if not configured_path.is_absolute():
            configured_path = ROOT / configured_path
        if configured_path.resolve() != artifact_path:
            raise SystemExit("OCI_OPERATOR_ARTIFACT_DECLARATION_MISMATCH")
    if not artifact_path.is_file():
        raise SystemExit(f"OCI_OPERATOR_ARTIFACT_NOT_FOUND={artifact_path}")
    if artifact_path.is_symlink():
        raise SystemExit(f"OCI_OPERATOR_ARTIFACT_SYMLINK_UNSUPPORTED={artifact_path}")
    if not inspection_path.is_file() or inspection_path.is_symlink():
        raise SystemExit(f"OCI_INSPECTION_EVIDENCE_MISSING={inspection_path}")

    evidence = read_json(inspection_path)
    source_reference = evidence.get("source_reference")
    if not isinstance(source_reference, str):
        raise SystemExit("OCI_OPERATOR_ARTIFACT_EVIDENCE_REFERENCE_MISMATCH")
    for key in ("source_reference", "source_sha256", "source_size_bytes"):
        if declaration.get(key) != evidence.get(key):
            raise SystemExit(f"P0C_ARTIFACT_BINDING_EVIDENCE_MISMATCH={key}")
    if declaration.get("inspection_evidence") != inspection_reference:
        raise SystemExit("P0C_ARTIFACT_BINDING_INSPECTION_REFERENCE_MISMATCH")
    expected_archive_sha256 = declaration.get("source_sha256")
    if not isinstance(expected_archive_sha256, str) or len(expected_archive_sha256) != 64:
        raise SystemExit("P0C_ARTIFACT_BINDING_SHA256_EXPECTATION_MISSING")
    if bundle is None and expected_archive_sha256 != EXPECTED_OCI_ARCHIVE_SHA256:
        raise SystemExit("P0C_ARTIFACT_BINDING_SHA256_EXPECTATION_MISMATCH")
    if not all(declaration.get(key) is True for key in ("application_embedded", "dataset_embedded", "model_embedded")):
        raise SystemExit("P0C_ARTIFACT_BINDING_EMBEDDED_EVIDENCE_INCOMPLETE")

    archive_sha256 = sha256_file(artifact_path)
    evidence_sha256 = evidence.get("source_sha256")
    if archive_sha256 != expected_archive_sha256 or archive_sha256 != evidence_sha256:
        raise SystemExit(
            "OCI_OPERATOR_ARTIFACT_SHA256_MISMATCH="
            + archive_sha256
        )
    if evidence.get("source_size_bytes") != artifact_path.stat().st_size:
        raise SystemExit("OCI_OPERATOR_ARTIFACT_SIZE_MISMATCH")
    if not all(evidence.get(key) is True for key in ("application_embedded", "dataset_embedded", "model_embedded")):
        raise SystemExit("OCI_EMBEDDED_DEPENDENCY_EVIDENCE_INCOMPLETE")

    manifests = evidence.get("index", {}).get("manifests", [])
    manifest_digest = evidence.get("containerd_image_digest")
    if not isinstance(manifests, list) or not manifests or manifests[0].get("digest") != manifest_digest:
        raise SystemExit("OCI_CONTAINERD_MANIFEST_EVIDENCE_MISMATCH")
    if declaration.get("containerd_image_manifest_digest") != manifest_digest:
        raise SystemExit("P0C_ARTIFACT_BINDING_MANIFEST_DIGEST_MISMATCH")
    return artifact_path, evidence, archive_sha256


def bind_p0c_artifact_evidence(
    manifest: Any,
    snapshot: Any,
    *,
    run_path: Path | None = None,
) -> Any:
    """Bind verified operator evidence without staging or converting artifacts."""

    from cora.core import ArtifactClass
    from cora.core.canonical import sha256_digest

    declaration_path, declaration = _artifact_binding_declaration(run_path)
    artifact_path, evidence, archive_sha256 = _verified_oci_artifact(run_path=run_path)
    bundle = _p0c_external_bundle()
    operator_evidence_reference = (
        bundle.reference("oci_inspection")
        if bundle is not None
        else str(OCI_INSPECTION_EVIDENCE.relative_to(ROOT))
    )
    dataset_contract_reference = (
        bundle.reference("dataset_contract")
        if bundle is not None
        else "examples/distributed_llm/kubernetes/dataset-configmap.yaml"
    )
    source_file_reference = (
        bundle.reference("source_file")
        if bundle is not None
        else "examples/distributed_llm/app/train.py"
    )
    container_items = [item for item in manifest.artifacts if item.artifact_type == "container_image"]
    if len(container_items) != 1:
        raise SystemExit("EXPECTED_ONE_CONTAINER_IMAGE_ARTIFACT")

    container = container_items[0]
    if tuple(snapshot.container_images) != (container.logical_name,):
        raise SystemExit("CONTAINER_BINDING_SOURCE_SNAPSHOT_MISMATCH")
    container_metadata = {
        **container.metadata,
        "classification.private_source_only": "true",
        "classification_evidence": "verified operator OCI archive with exact archive SHA-256",
        "source_image_reference": container.uri_or_reference,
        "operator_artifact_path": str(artifact_path),
        "artifact_binding_declaration": str(
            declaration_path.relative_to(ROOT)
            if declaration_path.is_relative_to(ROOT)
            else declaration_path
        ),
        "artifact_binding_status": "VERIFIED",
        "operator_evidence": operator_evidence_reference,
        "digest_kind": "oci_archive_sha256",
        "oci_archive_sha256": archive_sha256,
        "containerd_image_manifest_digest": str(evidence["containerd_image_digest"]),
        "application_embedded": "true",
        "dataset_embedded": "true",
        "model_embedded": "true",
        "embedded_application_path": "container:///opt/cora/app/train.py",
        "embedded_dataset_path": "container:///opt/cora/data/sample_train_257.jsonl",
        "embedded_model_path": "container:///opt/models/SmolLM2-135M",
        "embedded_dependency_evidence": operator_evidence_reference,
        "declared_source_reference": str(declaration["source_reference"]),
    }
    bound_container = container.model_copy(
        update={
            "artifact_class": ArtifactClass.PRIVATE_SOURCE_ONLY,
            "uri_or_reference": str(artifact_path),
            "digest": archive_sha256,
            "size": artifact_path.stat().st_size,
            "media_type": "application/vnd.oci.image.layout.v1+tar",
            "metadata": container_metadata,
        }
    )

    bound_artifacts = []
    for item in manifest.artifacts:
        if item.artifact_id == container.artifact_id:
            bound_artifacts.append(bound_container)
            continue
        if item.artifact_type == "configuration":
            metadata = {
                **item.metadata,
                "runtime_dependency": "false",
                "scientific_contract": "true",
                "runtime_dependency_evidence": (
                    f"{source_file_reference} reads /opt/cora/data and "
                    "/opt/models; no /opt/cora/config read"
                ),
                "scientific_contract_evidence": dataset_contract_reference,
            }
            bound_artifacts.append(
                item.model_copy(
                    update={
                        "artifact_class": ArtifactClass.PRIVATE_SOURCE_ONLY,
                        "metadata": metadata,
                    }
                )
            )
            continue
        bound_artifacts.append(item)

    bound_artifacts = tuple(sorted(bound_artifacts, key=lambda item: item.artifact_id))
    manifest_id = "artifact-manifest-" + sha256_digest(
        {
            "workload_snapshot_id": manifest.workload_snapshot_id,
            "artifacts": [item.model_dump(mode="python") for item in bound_artifacts],
            "credential_references": [item.model_dump(mode="python") for item in manifest.credential_references],
        }
    )[:24]
    return manifest.model_copy(update={"manifest_id": manifest_id, "artifacts": bound_artifacts})


# Compatibility for existing P0-C evidence tests and historical tooling.  New
# non-P0-C callers must use cora.artifacts.bind_artifact_evidence(), which
# requires an explicit run-bound evidence bundle.
bind_artifact_evidence = bind_p0c_artifact_evidence


def load_operator_environment() -> None:
    if not OPERATOR_ENV.exists():
        return

    for raw in OPERATOR_ENV.read_text(encoding="utf-8").splitlines():
        line = raw.strip()

        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)

        key = key.strip()
        value = value.strip().strip('"').strip("'")

        if key and key not in os.environ:
            os.environ[key] = value


def active_run_id() -> str:
    if not ACTIVE_RUN.exists():
        raise SystemExit(
            "NO_ACTIVE_RUN: use `cora-live start ...` first "
            "or provide --run"
        )

    value = ACTIVE_RUN.read_text(encoding="utf-8").strip()

    if not value:
        raise SystemExit("ACTIVE_RUN_FILE_EMPTY")

    return value


def resolve_run(run_id: str | None) -> Path:
    value = run_id or active_run_id()

    if "/" in value or ".." in value:
        raise SystemExit("UNSAFE_RUN_ID")

    path = RUN_ROOT / value

    if not path.is_dir():
        raise SystemExit(f"RUN_NOT_FOUND={value}")

    return path


def _governance_inputs(path: Path) -> dict[str, Any]:
    """Load the immutable run evidence needed by governance commands."""

    from cora.artifacts.resolution import ArtifactResolutionPlan
    from cora.core.models import (
        ArtifactManifest,
        CloudWorkloadSnapshot,
        SourceCapabilityPassport,
        TargetCapabilityPassport,
    )
    from cora.governance.models import CandidateReviewPacket

    names = (
        "01-source-snapshot.json",
        "01-source-capability-passport.json",
        "05-artifact-manifest.json",
        "05-artifact-resolution-plan.json",
        "06-target-capability-passport.json",
        "10-candidate-review-packet.json",
    )
    missing = [name for name in names if not (path / name).is_file()]
    if missing:
        raise SystemExit("GOVERNANCE_EVIDENCE_MISSING=" + ",".join(missing))

    snapshot = CloudWorkloadSnapshot.model_validate(
        read_json(path / "01-source-snapshot.json")
    )
    source = SourceCapabilityPassport.model_validate(
        read_json(path / "01-source-capability-passport.json")
    )
    manifest = ArtifactManifest.model_validate(
        read_json(path / "05-artifact-manifest.json")
    )
    artifact_plan = ArtifactResolutionPlan.model_validate(
        read_json(path / "05-artifact-resolution-plan.json")
    )
    target = TargetCapabilityPassport.model_validate(
        read_json(path / "06-target-capability-passport.json")
    )
    packet = CandidateReviewPacket.model_validate(
        read_json(path / "10-candidate-review-packet.json")
    )

    if manifest.workload_snapshot_id != snapshot.snapshot_id:
        raise SystemExit("GOVERNANCE_MANIFEST_SNAPSHOT_MISMATCH")
    if artifact_plan.manifest_id != manifest.manifest_id:
        raise SystemExit("GOVERNANCE_PLAN_MANIFEST_MISMATCH")
    if artifact_plan.workload_snapshot_id != snapshot.snapshot_id:
        raise SystemExit("GOVERNANCE_PLAN_SNAPSHOT_MISMATCH")
    if not packet.candidate_options:
        raise SystemExit("GOVERNANCE_CANDIDATE_OPTIONS_EMPTY")

    return {
        "snapshot": snapshot,
        "source": source,
        "manifest": manifest,
        "artifact_plan": artifact_plan,
        "target": target,
        "packet": packet,
    }


def _blueprint_context(inputs: dict[str, Any]) -> dict[str, Any]:
    """Return only evidence-backed blueprint references and values."""

    snapshot = inputs["snapshot"]
    source = inputs["source"]
    manifest = inputs["manifest"]
    artifact_plan = inputs["artifact_plan"]
    target = inputs["target"]
    return {
        "workload_snapshot_id": snapshot.snapshot_id,
        "source_capability_passport_id": source.passport_id,
        "target_capability_passport_id": target.passport_id,
        "artifact_manifest_id": manifest.manifest_id,
        "artifact_resolution_plan_id": artifact_plan.plan_id,
    }


def _require_new_governance_artifact(path: Path, name: str) -> None:
    if (path / name).exists():
        raise SystemExit(f"GOVERNANCE_ARTIFACT_ALREADY_EXISTS={name}")


def _load_selection(path: Path, packet: Any) -> Any:
    from cora.core.models import CandidateSelection

    selection_path = path / "11-candidate-selection.json"
    if not selection_path.is_file():
        raise SystemExit("CANDIDATE_SELECTION_MISSING")
    payload = read_json(selection_path)
    if payload.get("run_id") != path.name:
        raise SystemExit("CANDIDATE_SELECTION_RUN_MISMATCH")
    if payload.get("review_id") != packet.review_id:
        raise SystemExit("CANDIDATE_SELECTION_REVIEW_MISMATCH")
    return CandidateSelection.model_validate(payload.get("selection", payload))


def _load_blueprint(path: Path) -> Any:
    from cora.governance import load_blueprint_json

    blueprint_path = path / "11-execution-blueprint.json"
    if not blueprint_path.is_file():
        raise SystemExit("EXECUTION_BLUEPRINT_MISSING")
    return load_blueprint_json(blueprint_path.read_text(encoding="utf-8"))


def command_output(argv: list[str]) -> tuple[int, str, str]:
    completed = subprocess.run(
        argv,
        capture_output=True,
        text=True,
        check=False,
        shell=False,
    )

    return completed.returncode, completed.stdout, completed.stderr


def cmd_preflight(_: argparse.Namespace) -> int:
    load_operator_environment()

    external_bundle = _p0c_external_bundle()
    semantic_revision_path = (
        external_bundle.path("semantic_revision")
        if external_bundle is not None
        else SEMANTIC_REVISION
    )

    print("=" * 72)
    print("CORA LIVE OPERATOR — PREFLIGHT")
    print("=" * 72)

    print(f"REPOSITORY={ROOT}")
    print(f"MN5_PROFILE={MN5_PROFILE}")
    print(f"SEMANTIC_REVISION={semantic_revision_path}")

    required_files = (
        MN5_PROFILE,
        semantic_revision_path,
    )

    missing = [str(path) for path in required_files if not path.exists()]

    if missing:
        print("FILE_PREFLIGHT=FAIL")
        for item in missing:
            print(f"MISSING={item}")
        return 1

    print("FILE_PREFLIGHT=PASS")

    try:
        import kubernetes  # noqa: F401
        from kubernetes import client as kube_client
        from kubernetes import config as kube_config
        print("KUBERNETES_PYTHON_CLIENT=PASS")
    except Exception as exc:
        print("KUBERNETES_PYTHON_CLIENT=FAIL")
        print(f"DETAIL={type(exc).__name__}: {exc}")
        return 1

    kubeconfig = Path(
        os.environ.get(
            "KUBECONFIG",
            str(Path.home() / ".kube" / "config"),
        )
    ).expanduser()

    print(f"KUBECONFIG={kubeconfig}")

    if not kubeconfig.is_file():
        print("KUBECONFIG_STATUS=FAIL")
        print("DETAIL=kubeconfig file not found")
        return 1

    print("KUBECONFIG_STATUS=PASS")

    try:
        contexts, active = kube_config.list_kube_config_contexts(
            config_file=str(kubeconfig)
        )

        active_name = (
            active.get("name", "UNKNOWN")
            if active
            else "UNKNOWN"
        )

        print("KUBERNETES_CONTEXT=PASS")
        print(f"KUBERNETES_CURRENT_CONTEXT={active_name}")
        print(f"KUBERNETES_CONTEXT_COUNT={len(contexts or [])}")

        kube_config.load_kube_config(
            config_file=str(kubeconfig)
        )

        core_api = kube_client.CoreV1Api()

        namespace_probe = core_api.list_namespace(limit=1)
        nodes = core_api.list_node()

        print("KUBERNETES_API=PASS")
        print(f"KUBERNETES_NODE_COUNT={len(nodes.items)}")

    except Exception as exc:
        print("KUBERNETES_CONTEXT=FAIL")
        print(f"DETAIL={type(exc).__name__}: {exc}")
        return 1

    required_env = (
        "CORA_MN5_HOST",
        "CORA_MN5_TRANSFER_HOST",
        "CORA_MN5_STAGING_ROOT",
        "CORA_MN5_ACCOUNT",
        "CORA_MN5_PARTITION",
        "CORA_MN5_QOS",
        "CORA_MN5_SINGULARITY_BIN",
    )

    missing_env = [name for name in required_env if not os.environ.get(name)]

    if missing_env:
        print("MN5_OPERATOR_ENV=FAIL")
        for name in missing_env:
            print(f"MISSING_ENV={name}")
        return 1

    print("MN5_OPERATOR_ENV=PASS")

    artifact = os.environ.get("CORA_P0C_OCI_ARTIFACT")

    if artifact:
        print(
            "P0C_OCI_ARTIFACT="
            + ("PASS" if Path(artifact).is_file() else "NOT_LOCAL_OR_MISSING")
        )

    # Live MN5 discovery is read-only.
    from cora.providers.mn5_slurm import MN5SlurmProvider

    provider = MN5SlurmProvider.from_profile(MN5_PROFILE)
    report = provider.discover_capabilities(captured_at=utcnow())

    print(f"MN5_DISCOVERY_STATUS={report.status.value}")
    print(f"MN5_TARGET_IDENTITY={report.target_identity}")
    print(f"MN5_SLURM_VERSION={report.slurm_version}")
    print(f"MN5_CONTAINER_RUNTIME={report.container_runtime}")
    print(f"MN5_CONTAINER_RUNTIME_VERSION={report.container_runtime_version}")
    print(f"MN5_STAGING_ROOT_STATUS={report.staging_root_status}")

    if report.transfer_visibility is not None:
        print(
            "MN5_TRANSFER_VISIBILITY="
            f"{report.transfer_visibility.status.value}"
        )

    return 0


def cmd_doctor(args: argparse.Namespace) -> int:
    """Run bounded run-local and optional live read-only diagnostics."""

    path = resolve_run(args.run)
    config = None
    if args.live:
        load_operator_environment()
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        config = MN5ProviderConfig.from_environment()
    from cora.providers.mn5_slurm.doctor import run_doctor

    report = run_doctor(
        path,
        repo_root=ROOT,
        live=args.live,
        profile_path=MN5_PROFILE,
        config=config,
    )
    print("CORA ENVIRONMENT DOCTOR")
    print(f"RUN_ID={report.run_id}")
    print(f"LIVE={report.live}")
    print(f"STATUS={report.status.value}")
    print(f"REPORT_HASH={report.canonical_hash}")
    print(f"TARGET_IDENTITY={report.target_identity or 'UNVERIFIED'}")
    print(f"TARGET_USER={report.target_user or 'UNVERIFIED'}")
    for finding in report.findings:
        print(
            f"FINDING={finding.code}|STATUS={finding.status}|"
            f"PRE_ALLOCATION={finding.pre_allocation}|"
            f"REQUIRES_COMPUTE_NODE={finding.requires_compute_node}|"
            f"HUMAN_APPROVAL_NEEDED={finding.human_approval_needed}|"
            f"MESSAGE={finding.message}"
        )
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if report.status.value != "BLOCKED" else 1


def cmd_start(args: argparse.Namespace) -> int:
    RUN_ROOT.mkdir(parents=True, exist_ok=True)

    run_id = args.run_id or f"{stamp()}-{args.workload.lower()}"

    if "/" in run_id or ".." in run_id:
        raise SystemExit("UNSAFE_RUN_ID")

    path = RUN_ROOT / run_id

    if path.exists():
        raise SystemExit(f"RUN_ALREADY_EXISTS={run_id}")

    path.mkdir(parents=True)
    (path / "evidence").mkdir()
    evidence_directory = path / "evidence"
    try:
        evidence_directory_value = str(evidence_directory.relative_to(ROOT))
    except ValueError:
        # CORA_RUN_ROOT is intentionally configurable for isolated local
        # fixtures and temporary validation stores.
        evidence_directory_value = str(evidence_directory)

    is_p0c = str(args.workload).upper() == "P0-C"
    metadata = {
        "run_id": run_id,
        "created_at": utcnow().isoformat(),
        "workload": args.workload,
        "source": {
            "platform": "kubernetes",
            "namespace": args.namespace,
            "kind": args.kind,
            "name": args.name,
        },
        "target": "mn5",
        "execution_enabled": False,
        "operator_version": "cora-live/v0.1",
        # These are run-local namespace identities and lifecycle states, not
        # fabricated observations or approvals.  Subsequent commands replace
        # the NOT_CREATED/NOT_REQUESTED states with their own evidence-bound
        # records; no historical run state is consulted here.
        "run_scope": {
            "source_observation_identity": f"{run_id}:source-observation",
            "candidate_set_identity": f"{run_id}:candidate-set",
            "blueprint_identity": f"{run_id}:blueprint",
            "approval_identity": f"{run_id}:approval",
            "execution_identity": f"{run_id}:execution",
            "evidence_directory": evidence_directory_value,
        },
        "lifecycle": {
            "source_observation": "NOT_CREATED",
            "candidate_set": "NOT_CREATED",
            "blueprint": "NOT_CREATED",
            "approval": "NOT_REQUESTED",
            "staging": "NOT_STARTED",
            "execution": "NOT_STARTED",
            "slurm_job_id": None,
        },
    }
    if is_p0c:
        if P0C_ARTIFACT_LOCATION_EVIDENCE.is_symlink() or not P0C_ARTIFACT_LOCATION_EVIDENCE.is_file():
            raise SystemExit(f"P0C_ARTIFACT_BINDING_MISSING={P0C_ARTIFACT_LOCATION_EVIDENCE}")
        declaration = read_json(P0C_ARTIFACT_LOCATION_EVIDENCE)
        declaration["run_id"] = run_id
        declaration["status"] = "DECLARED_NOT_VERIFIED"
        declaration["verification"] = (
            "cmd plan revalidates the declared bytes against immutable OCI inspection evidence"
        )
        metadata["artifact_binding"] = {
            "declaration": P0C_ARTIFACT_BINDING_NAME,
            "status": "DECLARED_NOT_VERIFIED",
        }
        write_json(path / P0C_ARTIFACT_BINDING_NAME, declaration)
    if getattr(args, "uid", None):
        metadata["source"]["uid"] = args.uid

    write_json(path / "00-run.json", metadata)
    if not getattr(args, "no_activate", False):
        ACTIVE_RUN.write_text(run_id + "\n", encoding="utf-8")

    print("=" * 72)
    print("CORA LIVE RUN CREATED")
    print("=" * 72)
    print(f"RUN_ID={run_id}")
    print(f"RUN_DIR={path}")
    print(f"SOURCE={args.namespace}/{args.kind}/{args.name}")
    print("EXECUTION_ENABLED=NO")
    print("STATE=CREATED")

    return 0


def _safe_local_evidence_file(value: str | Path, *, label: str) -> Path:
    """Resolve one repository-local evidence file without following links."""

    candidate = Path(value).expanduser()
    if not candidate.is_absolute():
        candidate = ROOT / candidate
    if candidate.is_symlink() or not candidate.is_file():
        raise ValueError(f"{label}_MISSING_OR_SYMLINKED={candidate}")
    resolved_root = ROOT.resolve()
    resolved = candidate.resolve()
    try:
        resolved.relative_to(resolved_root)
    except ValueError as exc:
        raise ValueError(f"{label}_OUTSIDE_REPOSITORY={candidate}") from exc
    return resolved


def _application_semantic_evidence_candidates(args: argparse.Namespace) -> tuple[Path, ...]:
    """Return explicitly configured or repository-discovered evidence bundles.

    Discovery is deliberately data-driven.  No workload name, image tag, or
    semantic class is used to select a bundle.  Multiple valid bundles are an
    ambiguity and require an explicit operator path.
    """

    configured = getattr(args, "application_evidence", None) or os.environ.get(
        "CORA_APPLICATION_SEMANTIC_EVIDENCE"
    )
    if configured:
        return (_safe_local_evidence_file(configured, label="APPLICATION_SEMANTIC_EVIDENCE"),)

    evidence_root = ROOT / "evidence"
    if evidence_root.is_symlink() or not evidence_root.is_dir():
        return ()
    values: list[Path] = []
    for path in sorted(evidence_root.rglob("*.json")):
        if path.is_symlink() or not path.is_file():
            continue
        if "application_semantic_evidence" in path.stem:
            values.append(path.resolve())
    return tuple(values)


def _source_binding_validation(bundle: Any) -> tuple[bool, str]:
    """Validate source/contract freshness and application-claim provenance."""

    from cora.semantics import SemanticEvidenceSource, source_binding_is_fresh

    binding = bundle.source_binding
    try:
        for relative in (*binding.source_paths, binding.contract_path):
            _safe_local_evidence_file(relative, label="SEMANTIC_SOURCE")
        fresh = source_binding_is_fresh(
            binding,
            ROOT,
            binding.source_revision,
        )
    except (OSError, ValueError, UnicodeError, json.JSONDecodeError) as exc:
        return False, f"source binding validation failed: {type(exc).__name__}"
    if not fresh:
        return False, "source or application-contract binding is stale"

    application_sources = {
        SemanticEvidenceSource.APPLICATION_CONTRACT,
        SemanticEvidenceSource.STATIC_SOURCE_ANALYSIS,
    }
    for item in bundle.evidence:
        if item.evidence_type in application_sources and (
            item.source_revision != binding.source_revision
            or item.source_hash != binding.source_hash
        ):
            return False, f"application evidence is not bound to source revision/hash: {item.evidence_id}"
    return True, "source revision, source content, and application contract binding are fresh"


def _run_source_binding_validation(path: Path, snapshot: Any) -> tuple[bool, str]:
    """Bind normalized observation evidence to the run's selected controller."""

    metadata = read_json(path / "00-run.json")
    source = metadata.get("source")
    if not isinstance(source, dict):
        return False, "run source identity is missing"
    expected = {
        "namespace": source.get("namespace"),
        "kind": source.get("kind"),
        "name": source.get("name"),
    }
    observed = {
        "namespace": snapshot.namespace_or_scope,
        "kind": snapshot.source_metadata.get("controller_kind"),
        "name": snapshot.workload_identity,
    }
    mismatches = [
        key for key in expected
        if not isinstance(expected[key], str) or not expected[key] or str(expected[key]) != str(observed[key])
    ]
    if mismatches:
        return False, "run/source snapshot mismatch: " + ", ".join(mismatches)

    source_uid = source.get("uid")
    facts_path = path / "01-source-facts.json"
    if source_uid and facts_path.is_file() and not facts_path.is_symlink():
        try:
            facts = read_json(facts_path)
            controller_uid = facts.get("controller", {}).get("provenance", {}).get("uid")
        except (OSError, json.JSONDecodeError, AttributeError):
            return False, "source facts are malformed while validating controller UID"
        if not controller_uid or str(controller_uid) != str(source_uid):
            return False, "source controller UID does not match the run binding"
    return True, "run identity, controller kind/name, namespace, and source UID are bound"


def _semantic_ir_projection(ir: Any) -> dict[str, Any]:
    """Compare contract and resolved IR without treating workload IDs as semantics."""

    payload = ir.model_dump(mode="json")
    payload.pop("workload_id", None)
    # Contract files use the explicit string NONE for a non-coordinated
    # backend, while application evidence leaves that optional field absent.
    if payload.get("coordination_backend") == "NONE":
        payload["coordination_backend"] = None
    return payload


def _matching_frozen_contract(descriptor: Any, workload_id: str) -> tuple[Path, str] | None:
    """Find exactly one frozen semantic contract matching the resolved IR."""

    from cora.semantics import descriptor_to_workload_ir

    resolved_ir = descriptor_to_workload_ir(descriptor, workload_id)
    if resolved_ir is None:
        return None
    contracts_root = ROOT / "contracts" / "semantic" / "v1"
    if contracts_root.is_symlink() or not contracts_root.is_dir():
        return None
    matches: list[tuple[Path, str]] = []
    try:
        import yaml

        for path in sorted(contracts_root.glob("*.yaml")):
            if path.is_symlink() or not path.is_file():
                continue
            payload = yaml.safe_load(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                continue
            from cora.core.models import WorkloadIR

            contract_ir = WorkloadIR.from_semantic_contract(payload)
            if _semantic_ir_projection(contract_ir) != _semantic_ir_projection(resolved_ir):
                continue
            matches.append((path.resolve(), hashlib.sha256(path.read_bytes()).hexdigest()))
    except (OSError, ValueError, TypeError, KeyError, ImportError):
        return None
    return matches[0] if len(matches) == 1 else None


def _runtime_application_conflicts(runtime_analysis: Any, descriptor: Any, workload_ir: Any) -> tuple[str, ...]:
    """Return only explicit, resolvable runtime claims that contradict app evidence."""

    from cora.analysis.evidence import is_resolvable

    runtime_values = {
        "decomposition.kind": descriptor.decomposition,
        "dependency.type": descriptor.dependency,
        "coordination.type": descriptor.coordination,
        "coordination.backend": workload_ir.coordination_backend,
        "synchronization.type": descriptor.synchronization,
        "data_distribution.kind": workload_ir.data_distribution,
        "model_distribution.kind": workload_ir.model_distribution,
        "requirements.independent_partitionability": descriptor.independent_partitionability,
        "requirements.rank_topology": descriptor.rank_requirement == "REQUIRED",
        "requirements.coordinated_startup": descriptor.coordinated_startup_requirement == "REQUIRED",
        "requirements.collective_communication": descriptor.collective_requirement,
    }
    conflicts: list[str] = []
    for record in runtime_analysis.evidence:
        if not is_resolvable(record) or record.inferred_value is None:
            continue
        expected = runtime_values.get(record.property)
        if expected is None:
            continue
        observed = getattr(expected, "value", expected)
        if str(record.inferred_value) != str(observed):
            conflicts.append(record.property)
    return tuple(sorted(set(conflicts)))


def cmd_observe(args: argparse.Namespace) -> int:
    path = resolve_run(args.run)
    metadata = read_json(path / "00-run.json")
    source = metadata["source"]

    from cora.sources.kubernetes.adapter import KubernetesSourceAdapter
    from cora.sources.kubernetes.client import FixtureKubernetesReadClient, OfficialKubernetesReadClient
    from cora.sources.kubernetes.models import (
        KubernetesDiscoveryRequest,
        KubernetesWorkloadKind,
    )

    if args.offline_fixture:
        fixture_path = Path(args.offline_fixture).expanduser().resolve()
        if not fixture_path.is_file() or fixture_path.is_symlink():
            raise SystemExit("OFFLINE_FIXTURE_INVALID: expected a regular local JSON fixture")
        client = FixtureKubernetesReadClient(read_json(fixture_path))
        print("OBSERVATION_MODE=OFFLINE_FIXTURE")
    else:
        load_operator_environment()
        client = OfficialKubernetesReadClient.from_kube_config(in_cluster=False)
        print("OBSERVATION_MODE=LIVE_READ_ONLY")
    adapter = KubernetesSourceAdapter(client)

    request = KubernetesDiscoveryRequest(
        namespace=source["namespace"],
        workload_kind=KubernetesWorkloadKind(source["kind"]),
        workload_name=source["name"],
        include_events=False,
        include_configmaps=True,
    )

    result = adapter.discover_with_evidence(request)
    source_passport = adapter.capabilities()

    write_json(path / "01-source-snapshot.json", result.snapshot)
    write_json(path / "01-source-facts.json", result.facts)
    write_json(path / "01-source-capability-passport.json", source_passport)

    controller = result.facts.controller

    print("=" * 72)
    print("CORA OBSERVE")
    print("=" * 72)

    print("SOURCE_PLATFORM=KUBERNETES")
    print(f"NAMESPACE={controller.namespace}")
    print(f"CONTROLLER_KIND={controller.kind.value}")
    print(f"CONTROLLER_NAME={controller.name}")
    print(f"REPLICAS={controller.replicas}")
    print(f"PODS_OBSERVED={len(result.facts.pods)}")
    print(f"SERVICES_OBSERVED={len(result.facts.services)}")

    for pod in result.facts.pods:
        print(
            f"POD={pod.name} "
            f"NODE={pod.node_name or 'UNASSIGNED'} "
            f"PHASE={pod.phase or 'UNKNOWN'} "
            f"ORDINAL={pod.ordinal}"
        )

    if result.snapshot.parallelism_hints is not None:
        hints = result.snapshot.parallelism_hints

        print("PARALLELISM_HINTS=DETECTED")
        print(f"DECOMPOSITION={hints.decomposition_kind.value}")
        print(
            "OBSERVED_CARDINALITY="
            f"{hints.fixture_or_observed_cardinality}"
        )
        print(f"RANK_TOPOLOGY_REQUIRED={hints.rank_topology_required}")
        print(
            "COORDINATED_STARTUP_REQUIRED="
            f"{hints.coordinated_startup_required}"
        )
        print(
            "COLLECTIVE_COMMUNICATION_REQUIRED="
            f"{hints.collective_communication_required}"
        )
    else:
        print("PARALLELISM_HINTS=NOT_DETECTED")

    print(f"SNAPSHOT_ID={result.snapshot.snapshot_id}")
    print("OBSERVE_STATUS=PASS")
    print("EXECUTION_ATTEMPTS=0")

    return 0


def p0c_live_descriptor(snapshot_id: str):
    from cora.semantics import (
        ApplicationSemanticDescriptor,
        SemanticResolutionStatus,
    )

    return ApplicationSemanticDescriptor(
        decomposition="RANK_TOPOLOGY",
        cardinality_semantics="STATIC_KNOWN",
        observed_cardinalities=(2,),
        dependency="DEPENDENT",
        coordination="COLLECTIVE",
        synchronization="STEP_SYNCHRONIZED",
        independent_partitionability=False,
        rank_requirement="REQUIRED",
        coordinated_startup_requirement="REQUIRED",
        collective_requirement=True,
        coordination_backend="GLOO",
        result_composition="COORDINATED_RESULT",
        input_unit="DISTRIBUTED_RANK",
        shared_mutable_state="COORDINATED_STATE",
        ordering_requirement="SOURCE_CONTRACT_ORDER",
        evidence_refs=(
            snapshot_id,
            (
                "semantic-revision:"
                + EXPECTED_SEMANTIC_REVISION_HASH
            ),
        ),
        limitations=(
            "application semantic contract is approved separately "
            "from the live Kubernetes runtime observation",
        ),
        semantic_class="STATIC_COLLECTIVE",
        resolution_status=SemanticResolutionStatus.RESOLVED,
    )


def cmd_analyze(args: argparse.Namespace) -> int:
    path = resolve_run(args.run)

    snapshot_path = path / "01-source-snapshot.json"

    if not snapshot_path.exists():
        raise SystemExit("SOURCE_SNAPSHOT_MISSING: run observe first")

    from cora.analysis.semantic import analyze_snapshot
    from cora.core.models import CloudWorkloadSnapshot
    from cora.semantics import (
        SemanticEvidenceRevision,
        descriptor_to_analysis_result,
        semantic_evidence_revision_hash,
    )

    snapshot = CloudWorkloadSnapshot.model_validate(
        read_json(snapshot_path)
    )

    runtime_analysis = analyze_snapshot(snapshot)

    metadata = read_json(path / "00-run.json")

    if metadata.get("workload") != "P0-C":
        # New workload families are governed by their observed/application
        # evidence.  They do not inherit the certified P0-C contract revision.
        write_json(path / "02-runtime-semantic-analysis.json", runtime_analysis)

        source_ok, source_detail = _run_source_binding_validation(path, snapshot)
        if not source_ok:
            write_json(path / "02-application-semantic-evidence-validation.json", {
                "status": "BLOCKED",
                "reason": "SOURCE_BINDING_MISMATCH",
                "detail": source_detail,
                "snapshot_id": snapshot.snapshot_id,
            })
            raise SystemExit("SOURCE_SEMANTICS_UNRESOLVED: " + source_detail)

        from cora.semantics import (
            ApplicationSemanticEvidenceBundle,
            SemanticResolutionStatus,
            descriptor_to_analysis_result,
            descriptor_to_workload_ir,
            resolve_application_semantics,
        )

        valid_bundles: list[tuple[Path, Any, Any]] = []
        candidate_errors: list[str] = []
        try:
            evidence_candidates = _application_semantic_evidence_candidates(args)
        except (OSError, ValueError, UnicodeError) as exc:
            detail = f"application evidence path is invalid: {exc}"
            write_json(path / "02-application-semantic-evidence-validation.json", {
                "status": "BLOCKED",
                "reason": "APPLICATION_EVIDENCE_INVALID",
                "detail": detail,
                "snapshot_id": snapshot.snapshot_id,
            })
            raise SystemExit("SOURCE_SEMANTICS_UNRESOLVED: " + detail)

        for evidence_path in evidence_candidates:
            try:
                bundle = ApplicationSemanticEvidenceBundle.model_validate(read_json(evidence_path))
                binding_ok, binding_detail = _source_binding_validation(bundle)
                if not binding_ok:
                    candidate_errors.append(f"{evidence_path}:{binding_detail}")
                    continue
                descriptor = resolve_application_semantics(bundle)
                valid_bundles.append((evidence_path, bundle, descriptor))
            except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
                candidate_errors.append(f"{evidence_path}:{type(exc).__name__}")

        if len(valid_bundles) == 0:
            detail = "no fresh, source-bound application semantic evidence was found"
            if candidate_errors:
                detail += "; " + " | ".join(candidate_errors[:4])
            write_json(path / "02-application-semantic-evidence-validation.json", {
                "status": "BLOCKED",
                "reason": "APPLICATION_EVIDENCE_MISSING_OR_STALE",
                "detail": detail,
                "snapshot_id": snapshot.snapshot_id,
            })
            raise SystemExit("SOURCE_SEMANTICS_UNRESOLVED: " + detail)
        if len(valid_bundles) > 1:
            detail = "multiple fresh application semantic evidence bundles matched; explicit evidence selection is required"
            write_json(path / "02-application-semantic-evidence-validation.json", {
                "status": "BLOCKED",
                "reason": "APPLICATION_EVIDENCE_AMBIGUOUS",
                "detail": detail,
                "candidates": [str(item[0]) for item in valid_bundles],
                "snapshot_id": snapshot.snapshot_id,
            })
            raise SystemExit("SOURCE_SEMANTICS_UNRESOLVED: " + detail)

        evidence_path, bundle, descriptor = valid_bundles[0]
        if descriptor.resolution_status is not SemanticResolutionStatus.RESOLVED:
            detail = (
                f"application evidence resolved as {descriptor.resolution_status.value}; "
                f"unresolved={','.join(descriptor.unresolved_fields) or 'NONE'}; "
                f"contradictions={','.join(descriptor.contradictions) or 'NONE'}"
            )
            write_json(path / "03-application-semantic-descriptor.json", descriptor)
            write_json(path / "04-semantic-analysis.json", descriptor_to_analysis_result(descriptor, snapshot.workload_identity))
            write_json(path / "02-application-semantic-evidence-validation.json", {
                "status": "BLOCKED",
                "reason": "APPLICATION_SEMANTICS_NOT_RESOLVED",
                "detail": detail,
                "evidence_path": str(evidence_path.relative_to(ROOT)),
                "snapshot_id": snapshot.snapshot_id,
            })
            raise SystemExit("SOURCE_SEMANTICS_UNRESOLVED: " + detail)

        workload_ir = descriptor_to_workload_ir(descriptor, snapshot.workload_identity)
        frozen_contract = _matching_frozen_contract(descriptor, snapshot.workload_identity)
        if workload_ir is None or frozen_contract is None:
            detail = "resolved application evidence has no unique matching frozen semantic contract"
            write_json(path / "02-application-semantic-evidence-validation.json", {
                "status": "BLOCKED",
                "reason": "FROZEN_CONTRACT_MISMATCH_OR_MISSING",
                "detail": detail,
                "evidence_path": str(evidence_path.relative_to(ROOT)),
                "snapshot_id": snapshot.snapshot_id,
            })
            raise SystemExit("SOURCE_SEMANTICS_UNRESOLVED: " + detail)

        runtime_conflicts = _runtime_application_conflicts(runtime_analysis, descriptor, workload_ir)
        if runtime_analysis.status.value == "CONFLICTING" or runtime_conflicts:
            detail = "runtime observations contradict application evidence: " + ",".join(
                runtime_conflicts or runtime_analysis.conflicting_properties or ("runtime-analysis",)
            )
            write_json(path / "02-semantic-reconciliation.json", {
                "status": "BLOCKED",
                "detail": detail,
                "application_evidence": str(evidence_path.relative_to(ROOT)),
                "runtime_conflicts": list(runtime_conflicts),
            })
            raise SystemExit("SOURCE_SEMANTICS_UNRESOLVED: " + detail)

        limitations = set(descriptor.limitations)
        if runtime_analysis.status.value != "COMPLETE":
            limitations.add("runtime observation was partial; application semantics were resolved only from validated application evidence")
        descriptor = descriptor.model_copy(update={"limitations": tuple(sorted(limitations))})
        analysis = descriptor_to_analysis_result(descriptor, snapshot.workload_identity)
        if analysis.workload_ir is None:
            raise SystemExit("WORKLOAD_IR_UNRESOLVED")

        write_json(path / "03-application-semantic-descriptor.json", descriptor)
        write_json(path / "04-semantic-analysis.json", analysis)
        write_json(path / "05-workload-ir.json", analysis.workload_ir)
        write_json(path / "02-application-semantic-evidence-validation.json", {
            "status": "PASS",
            "evidence_path": str(evidence_path.relative_to(ROOT)),
            "snapshot_id": snapshot.snapshot_id,
            "source_binding": bundle.source_binding,
            "frozen_contract_path": str(frozen_contract[0].relative_to(ROOT)),
            "frozen_contract_sha256": frozen_contract[1],
            "runtime_status": runtime_analysis.status.value,
            "runtime_conflicts": [],
            "source_to_image_build_attestation": "NOT_ESTABLISHED_BY_SEMANTIC_EVIDENCE",
        })
        print("CORA ANALYZE")
        print(f"APPLICATION_SEMANTIC_EVIDENCE={evidence_path.relative_to(ROOT)}")
        print(f"APPLICATION_SEMANTIC_CLASS={descriptor.semantic_class}")
        print(f"ANALYZE_STATUS={analysis.status.value}")
        print(f"RUNTIME_ANALYSIS_STATUS={runtime_analysis.status.value}")
        print("WORKLOAD_IR=RESOLVED")
        print("EXECUTION_ATTEMPTS=0")
        return 0

    write_json(
        path / "02-runtime-semantic-analysis.json",
        runtime_analysis,
    )

    bundle = _p0c_external_bundle()
    semantic_revision_path = bundle.path("semantic_revision") if bundle is not None else SEMANTIC_REVISION
    revision = SemanticEvidenceRevision.model_validate(read_json(semantic_revision_path))

    unsigned = revision.model_copy(update={"canonical_hash": None})
    recomputed_revision_hash = semantic_evidence_revision_hash(unsigned)

    expected_revision_id = revision.revision_id if bundle is not None else EXPECTED_SEMANTIC_REVISION_ID
    expected_revision_hash = revision.canonical_hash if bundle is not None else EXPECTED_SEMANTIC_REVISION_HASH
    revision_ok = (
        revision.revision_id == expected_revision_id
        and revision.canonical_hash == expected_revision_hash
        and recomputed_revision_hash == expected_revision_hash
    )

    revision_check = {
        "status": "PASS" if revision_ok else "FAIL",
        "revision_id": revision.revision_id,
        "stored_hash": revision.canonical_hash,
        "recomputed_hash": recomputed_revision_hash,
        "expected_hash": expected_revision_hash,
        "semantic_evidence_can_authorize_execution": False,
    }

    write_json(
        path / "02-semantic-revision-check.json",
        revision_check,
    )

    if not revision_ok:
        raise SystemExit("SEMANTIC_REVISION_HASH_MISMATCH")

    if runtime_analysis.semantic_class != "STATIC_COLLECTIVE":
        write_json(
            path / "02-semantic-mismatch.json",
            {
                "status": "BLOCKED",
                "runtime_semantic_class": runtime_analysis.semantic_class,
                "required_semantic_class": "STATIC_COLLECTIVE",
            },
        )
        raise SystemExit(
            "LIVE_RUNTIME_SEMANTICS_DO_NOT_MATCH_P0C_CONTRACT"
        )

    descriptor = p0c_live_descriptor(snapshot.snapshot_id)

    analysis = descriptor_to_analysis_result(
        descriptor,
        snapshot.workload_identity,
    )

    if analysis.workload_ir is None:
        raise SystemExit("WORKLOAD_IR_UNRESOLVED")

    write_json(
        path / "03-application-semantic-descriptor.json",
        descriptor,
    )
    write_json(path / "04-semantic-analysis.json", analysis)
    write_json(path / "05-workload-ir.json", analysis.workload_ir)

    print("=" * 72)
    print("CORA ANALYZE")
    print("=" * 72)

    print(
        f"LIVE_RUNTIME_SEMANTIC_CLASS="
        f"{runtime_analysis.semantic_class}"
    )
    print(f"APPLICATION_SEMANTIC_CLASS={descriptor.semantic_class}")
    print(f"DECOMPOSITION={descriptor.decomposition}")
    print(f"DEPENDENCY={descriptor.dependency}")
    print(f"COORDINATION={descriptor.coordination}")
    print(f"SYNCHRONIZATION={descriptor.synchronization}")
    print(f"RANK_REQUIREMENT={descriptor.rank_requirement}")
    print(
        "COORDINATED_STARTUP_REQUIREMENT="
        f"{descriptor.coordinated_startup_requirement}"
    )
    print(
        "COLLECTIVE_REQUIREMENT="
        f"{descriptor.collective_requirement}"
    )
    print(
        f"COORDINATION_BACKEND="
        f"{descriptor.coordination_backend}"
    )
    print(
        "SEMANTIC_REVISION_HASH="
        f"{expected_revision_hash}"
    )
    print("SEMANTIC_REVISION=PASS")
    print("WORKLOAD_IR=RESOLVED")
    print("ANALYZE_STATUS=PASS")
    print("EXECUTION_ATTEMPTS=0")

    return 0


def cmd_plan(args: argparse.Namespace) -> int:
    load_operator_environment()

    path = resolve_run(args.run)

    snapshot_path = path / "01-source-snapshot.json"
    analysis_path = path / "04-semantic-analysis.json"

    if not snapshot_path.exists():
        raise SystemExit("SOURCE_SNAPSHOT_MISSING: run observe first")
    if not analysis_path.exists():
        raise SystemExit("SEMANTIC_ANALYSIS_MISSING: run analyze first")

    run_metadata = read_json(path / "00-run.json")
    if str(run_metadata.get("workload")) != "P0-C":
        semantic_validation = path / "02-application-semantic-evidence-validation.json"
        if not semantic_validation.is_file() or semantic_validation.is_symlink():
            raise SystemExit("APPLICATION_SEMANTICS_VALIDATION_REQUIRED: run analyze with validated application evidence")
        validation = read_json(semantic_validation)
        if validation.get("status") != "PASS":
            raise SystemExit("APPLICATION_SEMANTICS_VALIDATION_BLOCKED: application evidence is not validated")

    from cora.artifacts import (
        bind_artifact_evidence as bind_generic_artifact_evidence,
        discover_artifact_manifest,
        load_artifact_evidence,
        plan_artifact_resolution,
    )
    from cora.artifacts.validation import validate_artifact_resolution_plan
    from cora.analysis.semantic import SemanticAnalysisResult
    from cora.core.models import CloudWorkloadSnapshot
    from cora.feasibility import evaluate_candidate
    from cora.governance import create_candidate_review_packet
    from cora.mapping import generate_candidates
    from cora.planning import plan_work_partitions
    from cora.providers.mn5_slurm import MN5SlurmProvider

    analysis = SemanticAnalysisResult.model_validate(
        read_json(analysis_path)
    )
    snapshot = CloudWorkloadSnapshot.model_validate(read_json(snapshot_path))

    created_at = utcnow()

    preserved_path = preserve_planning_artifacts(path)

    provider = MN5SlurmProvider.from_profile(MN5_PROFILE)

    target_report = provider.discover_capabilities(
        captured_at=created_at
    )
    target = provider.capabilities()

    manifest = discover_artifact_manifest(
        snapshot,
        created_at=created_at,
    )
    if str(run_metadata.get("workload")) == "P0-C":
        manifest = bind_p0c_artifact_evidence(manifest, snapshot, run_path=path)
    else:
        evidence_path = getattr(args, "artifact_evidence", None)
        if evidence_path:
            bundle = load_artifact_evidence(evidence_path)
            manifest = bind_generic_artifact_evidence(
                manifest,
                bundle,
                snapshot,
                run_id=path.name,
                target=target,
            )
            print(f"ARTIFACT_EVIDENCE_BUNDLE={Path(evidence_path).resolve()}")
            print(f"ARTIFACT_EVIDENCE_BUNDLE_ID={bundle.bundle_id}")
        else:
            print("ARTIFACT_BINDING=UNRESOLVED; explicit run-bound artifact evidence was not supplied")
    artifact_plan = plan_artifact_resolution(
        manifest,
        target,
        created_at=created_at,
    )
    validate_artifact_resolution_plan(artifact_plan)

    partition = plan_work_partitions(
        analysis,
        created_at=created_at,
    )

    synthesis = generate_candidates(
        partition,
        target,
        artifact_plan=artifact_plan,
        created_at=created_at,
    )

    evaluations = tuple(
        evaluate_candidate(
            candidate,
            partition,
            target,
            artifact_plan=artifact_plan,
            validated_at=created_at,
        )
        for candidate in synthesis.candidates
    )

    packet = create_candidate_review_packet(
        workload_id=str(run_metadata.get("workload") or snapshot.workload_identity),
        evaluations=evaluations,
        target=target,
        artifact_resolution_status=artifact_plan.status.value,
        created_at=created_at,
    )

    write_json(path / "05-artifact-manifest.json", manifest)
    write_json(path / "05-artifact-resolution-plan.json", artifact_plan)
    write_json(path / "06-target-validation.json", target_report)
    write_json(path / "06-target-capability-passport.json", target)
    write_json(path / "07-work-partition-plan.json", partition)
    write_json(path / "08-architecture-candidates.json", synthesis)
    write_json(
        path / "09-candidate-evaluations.json",
        [dump(item) for item in evaluations],
    )
    write_json(path / "10-candidate-review-packet.json", packet)

    print("=" * 72)
    print("CORA PLAN")
    print("=" * 72)

    print(f"TARGET=MN5")
    print(f"TARGET_VALIDATION={target_report.status.value}")
    print(f"TARGET_IDENTITY={target_report.target_identity}")
    print(f"ARTIFACT_MANIFEST_ID={manifest.manifest_id}")
    print(f"ARTIFACT_COUNT={len(manifest.artifacts)}")
    print(f"ARTIFACT_RESOLUTION_PLAN_ID={artifact_plan.plan_id}")
    print(f"ARTIFACT_RESOLUTION_STATUS={artifact_plan.status.value}")
    if preserved_path is not None:
        print(f"PREVIOUS_PLANNING_EVIDENCE={preserved_path}")
    print(f"PARTITION_MODE={partition.mode.value}")
    print(f"CANDIDATE_COUNT={len(synthesis.candidates)}")

    evaluation_by_id = {
        item.candidate.candidate_id: item
        for item in evaluations
    }

    for index, candidate in enumerate(
        synthesis.candidates,
        start=1,
    ):
        item = evaluation_by_id[candidate.candidate_id]

        print()
        print(f"CANDIDATE_{index}_ID={candidate.candidate_id}")
        print(
            f"CANDIDATE_{index}_FAMILY="
            f"{candidate.candidate_family.value}"
        )
        print(
            f"CANDIDATE_{index}_SCHEDULER_SHAPE="
            f"{candidate.scheduler_shape}"
        )
        print(
            f"CANDIDATE_{index}_RANK_COUNT="
            f"{candidate.rank_count}"
        )
        print(
            f"CANDIDATE_{index}_SEMANTIC_FEASIBILITY="
            f"{item.semantic_feasibility.status.value}"
        )
        print(
            f"CANDIDATE_{index}_EXECUTION_READINESS="
            f"{item.execution_readiness.value}"
        )

        if item.readiness_blockers:
            print(
                f"CANDIDATE_{index}_READINESS_BLOCKERS="
                + ",".join(item.readiness_blockers)
            )

    print()
    print(
        f"HUMAN_SELECTION_STATUS="
        f"{packet.selection_status.value}"
    )
    print("AUTOMATIC_SELECTION=NO")
    print("PLAN_STATUS=PASS")
    print("EXECUTION_ATTEMPTS=0")

    return 0


def cmd_select(args: argparse.Namespace) -> int:
    """Persist an explicitly named human candidate selection only."""

    load_operator_environment()
    path = resolve_run(args.run)
    _require_new_governance_artifact(path, "11-candidate-selection.json")
    inputs = _governance_inputs(path)
    packet = inputs["packet"]

    from cora.governance import create_candidate_selection

    if packet.selection_status.value != "PENDING_HUMAN_SELECTION":
        raise SystemExit("CANDIDATE_SELECTION_NOT_PENDING")
    selection = create_candidate_selection(
        packet,
        selected_candidate_id=args.candidate_id,
        selected_by=args.selected_by,
        selected_at=utcnow(),
        reason=args.reason,
    )

    preserve_planning_artifacts(path)
    write_json(
        path / "11-candidate-selection.json",
        {
            "run_id": path.name,
            "review_id": packet.review_id,
            "artifact_manifest_id": inputs["manifest"].manifest_id,
            "artifact_resolution_plan_id": inputs["artifact_plan"].plan_id,
            "target_capability_passport_id": inputs["target"].passport_id,
            "selection_status": "SELECTED",
            "selection": dump(selection),
        },
    )

    print("CORA CANDIDATE SELECTION")
    print(f"RUN_ID={path.name}")
    print(f"SELECTED_CANDIDATE_ID={selection.selected_candidate_id}")
    print(f"SELECTED_BY={selection.selected_by}")
    print("AUTOMATIC_SELECTION=NO")
    print("APPROVAL_STATUS=UNAPPROVED")
    print("EXECUTION_ATTEMPTS=0")
    return 0


def cmd_preview(args: argparse.Namespace) -> int:
    """Build a non-selecting, non-authorizing blueprint preview."""

    load_operator_environment()
    path = resolve_run(args.run)
    _require_new_governance_artifact(path, "11-blueprint-preview.json")
    inputs = _governance_inputs(path)

    from cora.core.enums import ExecutionMode
    from cora.governance import (
        build_blueprint_preview,
        render_blueprint_preview_yaml,
        render_human_decision_request,
        validate_blueprint_preview,
    )

    preview = build_blueprint_preview(
        inputs["packet"],
        candidate_id=args.candidate_id,
        execution_mode=ExecutionMode(args.execution_mode),
        created_at=utcnow(),
        created_by="cora-live-preview",
        **_blueprint_context(inputs),
    )
    validate_blueprint_preview(preview)

    preserve_planning_artifacts(path)
    write_json(path / "11-blueprint-preview.json", preview)
    write_text(
        path / "11-blueprint-preview.yaml",
        render_blueprint_preview_yaml(preview),
    )
    write_text(
        path / "11-human-decision-request.txt",
        render_human_decision_request(preview),
    )

    blueprint = preview.blueprint
    print("CORA BLUEPRINT PREVIEW")
    print(f"RUN_ID={path.name}")
    print(f"CANDIDATE_ID={preview.candidate_id}")
    print(f"BLUEPRINT_ID={blueprint.blueprint_id}")
    print(f"BLUEPRINT_HASH={blueprint.canonical_hash}")
    print(f"EXECUTION_MODE={blueprint.execution_mode.value}")
    print(f"EXECUTION_READINESS={blueprint.execution_readiness}")
    print(
        "READINESS_BLOCKERS="
        + ",".join(blueprint.readiness_blockers or ("NONE",))
    )
    print("HUMAN_SELECTION_STATUS=PENDING_HUMAN_SELECTION")
    print("APPROVAL_STATUS=UNAPPROVED")
    print("EXECUTION_AUTHORIZED=NO")
    print("EXECUTION_ATTEMPTS=0")
    return 0


def cmd_blueprint(args: argparse.Namespace) -> int:
    """Build a selected blueprint without approval or provider actions."""

    load_operator_environment()
    path = resolve_run(args.run)
    _require_new_governance_artifact(path, "11-execution-blueprint.json")
    inputs = _governance_inputs(path)
    selection = _load_selection(path, inputs["packet"])

    from cora.core.enums import ExecutionMode
    from cora.governance import (
        ExecutionBlueprintPreview,
        build_execution_blueprint,
        render_blueprint_preview_yaml,
    )

    blueprint = build_execution_blueprint(
        inputs["packet"],
        selection,
        execution_mode=ExecutionMode(args.execution_mode),
        created_at=utcnow(),
        created_by="cora-live-blueprint",
        **_blueprint_context(inputs),
    )
    preview = ExecutionBlueprintPreview(
        blueprint=blueprint,
        selection_status="SELECTED",
        approval_status="UNAPPROVED",
        human_selection_required=False,
        execution_authorized=False,
    )

    preserve_planning_artifacts(path)
    write_json(path / "11-execution-blueprint.json", blueprint)
    write_text(
        path / "11-execution-blueprint.yaml",
        render_blueprint_preview_yaml(preview),
    )

    print("CORA EXECUTION BLUEPRINT")
    print(f"RUN_ID={path.name}")
    print(f"CANDIDATE_ID={blueprint.selected_candidate.candidate_id}")
    print(f"BLUEPRINT_ID={blueprint.blueprint_id}")
    print(f"BLUEPRINT_HASH={blueprint.canonical_hash}")
    print(f"EXECUTION_MODE={blueprint.execution_mode.value}")
    print(f"EXECUTION_READINESS={blueprint.execution_readiness}")
    print(
        "READINESS_BLOCKERS="
        + ",".join(blueprint.readiness_blockers or ("NONE",))
    )
    print("HUMAN_SELECTION_STATUS=SELECTED")
    print("APPROVAL_STATUS=UNAPPROVED")
    print("EXECUTION_AUTHORIZED=NO")
    print("EXECUTION_ATTEMPTS=0")
    return 0


def cmd_approval_request(args: argparse.Namespace) -> int:
    """Render an approval request; this command does not approve it."""

    load_operator_environment()
    path = resolve_run(args.run)
    _require_new_governance_artifact(path, "12-approval-request.txt")
    blueprint = _load_blueprint(path)

    from cora.core.canonical import assert_blueprint_hash
    from cora.governance import render_approval_request

    assert_blueprint_hash(blueprint)
    if blueprint.selection_status != "SELECTED":
        raise SystemExit("APPROVAL_REQUEST_REQUIRES_SELECTED_BLUEPRINT")
    if blueprint.approval_status != "UNAPPROVED":
        raise SystemExit("APPROVAL_REQUEST_NOT_UNAPPROVED")

    preserve_planning_artifacts(path)
    write_text(path / "12-approval-request.txt", render_approval_request(blueprint))

    print("CORA APPROVAL REQUEST")
    print(f"RUN_ID={path.name}")
    print(f"BLUEPRINT_ID={blueprint.blueprint_id}")
    print(f"BLUEPRINT_HASH={blueprint.canonical_hash}")
    print("HUMAN_ACTION_REQUIRED=APPROVE_OR_REJECT")
    print("APPROVAL_STATUS=UNAPPROVED")
    print(f"EXECUTION_READINESS={blueprint.execution_readiness}")
    print("EXECUTION_AUTHORIZED=NO")
    print("EXECUTION_ATTEMPTS=0")
    return 0


def cmd_authorize_preparation(args: argparse.Namespace) -> int:
    """Record action-scoped preparation authorization without executing it."""

    load_operator_environment()
    path = resolve_run(args.run)
    _require_new_governance_artifact(path, "12-preparation-authorization.json")
    _require_new_governance_artifact(path, "12-preparation-authorization-result.json")
    inputs = _governance_inputs(path)
    blueprint = _load_blueprint(path)

    from cora.core.enums import ApprovalDecision
    from cora.governance import (
        authorize_artifact_preparation,
        create_preparation_authorization,
    )

    authorization = create_preparation_authorization(
        blueprint,
        inputs["artifact_plan"],
        decision=ApprovalDecision(args.decision),
        authorized_by=args.authorized_by,
        authorized_at=utcnow(),
        reason=args.reason,
    )
    result = authorize_artifact_preparation(
        blueprint,
        inputs["artifact_plan"],
        authorization,
    )

    preserve_planning_artifacts(path)
    write_json(
        path / "12-preparation-authorization.json",
        {
            "run_id": path.name,
            "artifact_manifest_id": inputs["manifest"].manifest_id,
            "artifact_resolution_plan_id": inputs["artifact_plan"].plan_id,
            "authorization": dump(authorization),
        },
    )
    write_json(
        path / "12-preparation-authorization-result.json",
        {
            "run_id": path.name,
            "result": dump(result),
        },
    )

    print("CORA PREPARATION AUTHORIZATION")
    print(f"RUN_ID={path.name}")
    print(f"BLUEPRINT_ID={blueprint.blueprint_id}")
    print(f"PREPARATION_STATUS={result.status.value}")
    print(
        "AUTHORIZED_ACTIONS="
        + ",".join(action.value for action in result.authorized_actions)
    )
    print("EXECUTION_AUTHORIZED=NO")
    print("EXECUTION_ATTEMPTS=0")
    return 0


def _preparation_context(path: Path) -> Any:
    from cora.artifacts.preparation import load_preparation_context

    return load_preparation_context(path)


def _preparation_path(value: str | None) -> Path | None:
    return Path(value).expanduser() if value else None


def _preparation_artifact_binding(path: Path) -> tuple[str, Path]:
    """Resolve the selected conversion artifact from run-local evidence."""

    context = _preparation_context(path)
    digest = context.source_artifact.digest
    if not isinstance(digest, str) or len(digest) != 64:
        raise SystemExit("SOURCE_ARTIFACT_SHA256_UNRESOLVED")
    reference = Path(context.source_artifact.uri_or_reference).expanduser()
    return digest, reference


def _print_preflight(preflight: Any) -> None:
    print("CORA ARTIFACT PREPARATION PREFLIGHT")
    print(f"RUN_ID={preflight.run_id}")
    print(f"CANDIDATE_ID={preflight.candidate_id}")
    print(f"BLUEPRINT_ID={preflight.blueprint_id}")
    print(f"BLUEPRINT_HASH={preflight.blueprint_hash}")
    print(f"AUTHORIZED_BY={preflight.authorized_by}")
    print(f"ACTION={preflight.action.value}")
    print(f"SOURCE_ARTIFACT={preflight.source_artifact_reference}")
    print(f"SOURCE_SHA256_EXPECTED={preflight.source_sha256_expected}")
    print(f"SOURCE_SHA256_OBSERVED={preflight.source_sha256_observed or 'UNAVAILABLE'}")
    print(f"SOURCE_SHA256_VERIFIED={'YES' if preflight.source_sha256_verified else 'NO'}")
    print(f"CONVERSION_LOCATION={preflight.conversion_location}")
    print(f"CONVERSION_BINARY={preflight.conversion_binary or 'UNAVAILABLE'}")
    print(f"CONVERSION_TOOL_VERSION={preflight.conversion_tool_version or 'UNAVAILABLE'}")
    print(f"OUTPUT_SIF_PATH={preflight.output_sif_path or 'UNRESOLVED'}")
    print(f"CONVERSION_COMMAND={' '.join(preflight.conversion_command) or 'UNRESOLVED'}")
    print(f"PREPARATION_STATUS={preflight.status.value}")
    print("BLOCKERS=" + ",".join(preflight.blockers or ("NONE",)))
    print(f"REMOTE_WRITES_PERFORMED={'YES' if preflight.remote_writes_performed else 'NO'}")
    print(f"SLURM_SUBMISSION_ATTEMPTS={preflight.slurm_submission_attempts}")
    print(f"KUBERNETES_MUTATIONS={preflight.kubernetes_mutations}")


def cmd_prepare_preflight(args: argparse.Namespace) -> int:
    """Read-only authorization, source, and conversion-facility validation."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        context = _preparation_context(path)
        from cora.artifacts.preparation import preflight_preparation

        source_sha256, source_reference = _preparation_artifact_binding(path)

        preflight = preflight_preparation(
            context,
            expected_source_sha256=source_sha256,
            expected_source_reference=source_reference,
            conversion_binary=args.conversion_binary,
            output_sif=_preparation_path(args.output),
        )
    except Exception as exc:
        print("CORA ARTIFACT PREPARATION PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("PREPARATION_STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1

    _print_preflight(preflight)
    return 0 if preflight.status.value == "READY" else 1


def cmd_prepare_convert(args: argparse.Namespace) -> int:
    """Explicitly invoke only the authorized local OCI-to-SIF conversion."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        context = _preparation_context(path)
        from cora.artifacts.preparation import execute_container_conversion

        source_sha256, source_reference = _preparation_artifact_binding(path)

        evidence = execute_container_conversion(
            context,
            expected_source_sha256=source_sha256,
            expected_source_reference=source_reference,
            conversion_binary=args.conversion_binary,
            output_sif=_preparation_path(args.output),
            attempt_id=args.attempt_id,
        )
    except Exception as exc:
        print("CORA ARTIFACT PREPARATION CONVERSION")
        print(f"RUN_ID={path.name}")
        print("PREPARATION_STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1

    print("CORA ARTIFACT PREPARATION CONVERSION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"BLUEPRINT_ID={evidence.blueprint_id}")
    print(f"BLUEPRINT_HASH={evidence.blueprint_hash}")
    print(f"AUTHORIZED_BY={evidence.preparation_authorized_by}")
    print(f"ACTION={evidence.authorized_action.value}")
    print(f"CONVERSION_STATUS={evidence.status.value}")
    print(f"OUTPUT_SIF_PATH={evidence.output_sif_path}")
    print(f"OUTPUT_SIF_SHA256={evidence.output_sif_sha256 or 'UNAVAILABLE'}")
    print(f"SIF_VERIFICATION={evidence.sif_verification.value}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    print(f"SLURM_SUBMISSION_ATTEMPTS={evidence.slurm_submission_attempts}")
    print(f"KUBERNETES_MUTATIONS={evidence.kubernetes_mutations}")
    return 0 if evidence.status.value == "SUCCEEDED" else 1


def cmd_prepare_verify(args: argparse.Namespace) -> int:
    """Read-only verification of a recorded SIF output."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        context = _preparation_context(path)
        from cora.artifacts.preparation import load_preparation_evidence, verify_recorded_sif

        evidence = load_preparation_evidence(path, args.attempt_id)
        if evidence.blueprint_id != context.blueprint.blueprint_id or evidence.blueprint_hash != context.blueprint.canonical_hash:
            raise ValueError("preparation evidence blueprint binding mismatch")
        digest, status, failures = verify_recorded_sif(evidence)
    except Exception as exc:
        print("CORA ARTIFACT PREPARATION VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("VERIFICATION_STATUS=FAIL")
        print(f"FAILURES={type(exc).__name__}:{exc}")
        return 1

    print("CORA ARTIFACT PREPARATION VERIFICATION")
    print(f"RUN_ID={path.name}")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"SIF_PATH={evidence.output_sif_path}")
    print(f"SIF_SHA256_RECORDED={evidence.output_sif_sha256 or 'UNAVAILABLE'}")
    print(f"SIF_SHA256_OBSERVED={digest or 'UNAVAILABLE'}")
    print(f"VERIFICATION_STATUS={status.value}")
    print("FAILURES=" + ",".join(failures or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if status.value == "PASS" else 1


def cmd_prepare_inspect(args: argparse.Namespace) -> int:
    """Read-only listing of immutable preparation attempt evidence."""

    load_operator_environment()
    path = resolve_run(args.run)
    root = path / "artifact-preparation"
    print("CORA ARTIFACT PREPARATION EVIDENCE")
    print(f"RUN_ID={path.name}")
    if not root.is_dir():
        print("ATTEMPT_COUNT=0")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 0

    attempts = []
    from cora.artifacts.preparation import load_preparation_evidence

    for candidate in sorted(root.iterdir()):
        if not candidate.is_dir() or not (candidate / "preparation-evidence.json").is_file():
            continue
        try:
            attempts.append(load_preparation_evidence(path, candidate.name))
        except Exception as exc:
            print(f"ATTEMPT={candidate.name} STATUS=INVALID DETAIL={type(exc).__name__}:{exc}")
    print(f"ATTEMPT_COUNT={len(attempts)}")
    for evidence in attempts:
        print(
            f"ATTEMPT={evidence.attempt_id} STATUS={evidence.status.value} "
            f"SIF_VERIFICATION={evidence.sif_verification.value} "
            f"OUTPUT_SIF_SHA256={evidence.output_sif_sha256 or 'UNAVAILABLE'}"
        )
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def _staging_target_defaults(context: Any) -> tuple[str, str, str, str]:
    metadata = context.preparation.target.provider_metadata
    values = (
        metadata.get("target_id") or "mn5",
        metadata.get("live_target_identity"),
        metadata.get("live_singularity_module"),
        metadata.get("live_singularity_binary"),
    )
    if not all(values):
        raise SystemExit("TARGET_STAGING_IDENTITY_EVIDENCE_INCOMPLETE")
    return values  # type: ignore[return-value]


def _load_staging_context(path: Path, attempt_id: str) -> Any:
    from cora.artifacts.staging import load_staging_context

    return load_staging_context(path, attempt_id)


def _print_staging_preflight(preflight: Any) -> None:
    print("CORA PRIVATE SIF STAGING PREFLIGHT")
    print(f"RUN_ID={preflight.run_id}")
    print(f"CANDIDATE_ID={preflight.candidate_id}")
    print(f"BLUEPRINT_ID={preflight.blueprint_id}")
    print(f"BLUEPRINT_HASH={preflight.blueprint_hash}")
    print(f"STAGING_REQUEST_ID={preflight.staging_request_id or 'NOT_CREATED'}")
    print(f"SOURCE_CONVERSION_ATTEMPT_ID={preflight.source_conversion_attempt_id}")
    print(f"SOURCE_SIF={preflight.source_sif_path}")
    print(f"SOURCE_SIF_SHA256_RECORDED={preflight.source_sif_sha256_recorded}")
    print(f"SOURCE_SIF_SHA256_OBSERVED={preflight.source_sif_sha256_observed or 'UNAVAILABLE'}")
    print(f"SOURCE_SIF_PERMISSIONS={preflight.source_sif_permissions or 'UNAVAILABLE'}")
    print(f"TARGET={preflight.ssh_user}@{preflight.ssh_host}")
    print(f"TARGET_IDENTITY_DECLARED={preflight.target_identity_declared}")
    print(f"CONTROL_HOSTNAME_OBSERVED={preflight.observed_control_hostname or 'UNAVAILABLE'}")
    print(f"CONTROL_USERNAME_OBSERVED={preflight.observed_control_username or 'UNAVAILABLE'}")
    print(f"TRANSFER_HOSTNAME_DECLARED={preflight.transfer_host}")
    print(f"TRANSFER_USERNAME_DECLARED={preflight.transfer_user}")
    print(f"TRANSFER_HOSTNAME_OBSERVED={preflight.observed_transfer_hostname or 'UNAVAILABLE'}")
    print(f"TRANSFER_USERNAME_OBSERVED={preflight.observed_transfer_username or 'UNAVAILABLE'}")
    print(f"TARGET_IDENTITY_OBSERVED={preflight.target_identity_observed or 'UNAVAILABLE'}")
    print(f"DESTINATION={preflight.destination_path}")
    print(f"DESTINATION_PARENT_ACCESSIBLE={preflight.destination_parent_accessible}")
    print(f"DESTINATION_EXISTS={preflight.destination_exists}")
    print(f"DESTINATION_IS_SYMLINK={preflight.destination_is_symlink}")
    print(f"FILESYSTEM_INFO={preflight.filesystem_info or 'UNAVAILABLE'}")
    print(f"FILESYSTEM_TYPE={preflight.filesystem_type or 'UNAVAILABLE'}")
    print(f"HARDLINK_PUBLICATION_SUPPORTED={'YES' if preflight.hardlink_publication_supported else 'NO'}")
    print(f"QUOTA_INFO={'AVAILABLE' if preflight.quota_info else 'UNAVAILABLE'}")
    print(f"TARGET_RUNTIME_VERSION={preflight.target_runtime_version or 'UNAVAILABLE'}")
    print(f"AUTHORIZATION_STATUS={preflight.authorization_status}")
    print(f"STAGING_STATUS={preflight.status.value}")
    print("BLOCKERS=" + ",".join(preflight.blockers or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")


def cmd_stage_preflight(args: argparse.Namespace) -> int:
    """Read-only local and MN5 staging validation; no evidence or remote state is written."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        context = _load_staging_context(path, args.conversion_attempt_id)
        from cora.artifacts.staging import (
            load_staging_authorization_result,
            load_staging_request,
            preflight_staging,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.staging import MN5StagingActions

        request = None
        authorization_result = None
        request_path = path / "13-staging-request.json"
        if request_path.is_file():
            request = load_staging_request(path)
            if request.source_conversion_attempt_id != args.conversion_attempt_id:
                raise SystemExit("STAGING_REQUEST_CONVERSION_ATTEMPT_MISMATCH")
            destination = request.destination_path
            approved_root = request.approved_target_root
            ssh_host = request.ssh_host
            ssh_user = request.ssh_user
            transfer_host = request.transfer_host
            transfer_user = request.transfer_user
            target_platform = request.target_platform
            target_identity = request.target_identity
            if (path / "13-staging-authorization-result.json").is_file():
                authorization_result = load_staging_authorization_result(path)
        else:
            required = {
                "destination": args.destination,
                "approved_target_root": args.approved_target_root,
                "ssh_host": args.ssh_host,
                "ssh_user": args.ssh_user,
                "transfer_host": args.transfer_host,
                "transfer_user": args.transfer_user,
                "target_platform": args.target_platform,
                "target_identity": args.target_identity,
            }
            missing = [name for name, value in required.items() if not value]
            if missing:
                raise SystemExit("STAGE_PREFLIGHT_INPUT_MISSING=" + ",".join(missing))
            destination = args.destination
            approved_root = args.approved_target_root
            ssh_host = args.ssh_host
            ssh_user = args.ssh_user
            transfer_host = args.transfer_host
            transfer_user = args.transfer_user
            target_platform = args.target_platform
            target_identity = args.target_identity

        remote = None
        if not args.offline:
            config = MN5ProviderConfig.from_environment().model_copy(update={
                "host": ssh_host,
                "user": ssh_user,
                "transfer_host": transfer_host,
                "transfer_user": transfer_user,
            })
            remote = MN5StagingActions(config).preflight(
                destination_path=destination,
                runtime_binary=_staging_target_defaults(context)[3],
                parent_probe_path=approved_root,
            )
        preflight = preflight_staging(
            context,
            destination_path=destination,
            approved_target_root=approved_root,
            ssh_host=ssh_host,
            ssh_user=ssh_user,
            transfer_host=transfer_host,
            transfer_user=transfer_user,
            target_platform=target_platform,
            target_identity=target_identity,
            request=request,
            authorization_result=authorization_result,
            remote=remote,
        )
    except Exception as exc:
        print("CORA PRIVATE SIF STAGING PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STAGING_STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    _print_staging_preflight(preflight)
    return 0 if preflight.status.value == "READY" else 1


def cmd_stage_request(args: argparse.Namespace) -> int:
    """Create a bound staging request; this is not an authorization."""

    load_operator_environment()
    path = resolve_run(args.run)
    _require_new_governance_artifact(path, "13-staging-request.json")
    _require_new_governance_artifact(path, "13-staging-request.txt")
    try:
        context = _load_staging_context(path, args.conversion_attempt_id)
        target_platform, target_identity, runtime_module, runtime_binary = _staging_target_defaults(context)
        from cora.artifacts.staging import create_staging_request, write_staging_request

        request = create_staging_request(
            context,
            staging_request_id=args.request_id,
            target_platform=target_platform,
            target_identity=target_identity,
            ssh_host=args.ssh_host,
            ssh_user=args.ssh_user,
            transfer_host=args.transfer_host,
            transfer_user=args.transfer_user,
            destination_path=args.destination,
            approved_target_root=args.approved_target_root,
            target_runtime_module=runtime_module,
            target_runtime_binary=runtime_binary,
            created_by=args.created_by,
            created_at=utcnow(),
        )
        write_staging_request(path, request)
    except Exception as exc:
        print("CORA PRIVATE SIF STAGING REQUEST")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        return 1
    print("CORA PRIVATE SIF STAGING REQUEST")
    print(f"RUN_ID={request.run_id}")
    print(f"STAGING_REQUEST_ID={request.staging_request_id}")
    print(f"STAGING_REQUEST_HASH={request.canonical_hash}")
    print(f"SOURCE_SIF_SHA256={request.source_sif_sha256}")
    print(f"DESTINATION={request.destination_path}")
    print("ACTION_SCOPE=STAGE_PRIVATE")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("TRANSFER_PERFORMED=NO")
    return 0


def cmd_stage_authorize(args: argparse.Namespace) -> int:
    """Record an explicit staging approval or rejection bound to one request."""

    load_operator_environment()
    path = resolve_run(args.run)
    _require_new_governance_artifact(path, "13-staging-authorization.json")
    _require_new_governance_artifact(path, "13-staging-authorization-result.json")
    try:
        from cora.artifacts.staging import (
            authorize_staging_request,
            create_staging_authorization,
            load_staging_request,
            write_staging_authorization,
        )
        from cora.core.enums import ApprovalDecision

        context = _load_staging_context(path, args.conversion_attempt_id)
        request = load_staging_request(path)
        authorization = create_staging_authorization(
            request,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            authorized_at=utcnow(),
            reason=args.reason,
        )
        result = authorize_staging_request(context, request, authorization)
        write_staging_authorization(path, request, authorization, result)
    except Exception as exc:
        print("CORA PRIVATE SIF STAGING AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        return 1
    print("CORA PRIVATE SIF STAGING AUTHORIZATION")
    print(f"RUN_ID={request.run_id}")
    print(f"STAGING_REQUEST_ID={request.staging_request_id}")
    print(f"STAGING_REQUEST_HASH={request.canonical_hash}")
    print(f"AUTHORIZED_BY={authorization.authorized_by}")
    print(f"STAGING_STATUS={result.status.value}")
    print("AUTHORIZED_ACTIONS=" + ",".join(a.value for a in result.authorized_actions) or "AUTHORIZED_ACTIONS=")
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("TRANSFER_PERFORMED=NO")
    return 0 if result.status.value == "AUTHORIZED" else 1


def cmd_stage_transfer(args: argparse.Namespace) -> int:
    """Perform one explicitly authorized private SIF transfer."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.staging import (
            StagingAuthorizationStatus,
            config_for_staging_request,
            execute_staging,
            load_staging_authorization,
            load_staging_authorization_result,
            load_staging_request,
        )
        from cora.providers.mn5_slurm.staging import MN5StagingActions

        request = load_staging_request(path)
        context = _load_staging_context(path, request.source_conversion_attempt_id)
        authorization = load_staging_authorization(path)
        stored_result = load_staging_authorization_result(path)
        if stored_result.status is not StagingAuthorizationStatus.AUTHORIZED:
            raise SystemExit("STAGING_AUTHORIZATION_NOT_AUTHORIZED")
        config = config_for_staging_request(request)
        evidence = execute_staging(
            context,
            request,
            authorization,
            MN5StagingActions(config),
            attempt_id=args.attempt_id,
        )
    except Exception as exc:
        print("CORA PRIVATE SIF STAGING TRANSFER")
        print(f"RUN_ID={path.name}")
        print("STAGING_STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA PRIVATE SIF STAGING TRANSFER")
    print(f"RUN_ID={evidence.run_id}")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"STAGING_REQUEST_ID={evidence.staging_request_id}")
    print(f"STAGING_STATUS={evidence.status.value}")
    print(f"LOCAL_SIF_SHA256={evidence.local_sha256_before_transfer or 'UNAVAILABLE'}")
    print(f"REMOTE_FINAL_SHA256={evidence.remote_final_sha256 or 'UNAVAILABLE'}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"REMOTE_WRITES_PERFORMED={'YES' if evidence.remote_writes_performed else 'NO'}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if evidence.status.value == "SUCCEEDED" else 1


def cmd_stage_verify(args: argparse.Namespace) -> int:
    """Independently verify a staged SIF on MN5 without running the application."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.staging import (
            config_for_staging_request,
            load_staging_evidence,
            load_staging_request,
            StagingVerificationStatus,
            verify_staged_artifact,
            write_staging_verification,
        )
        from cora.providers.mn5_slurm.staging import MN5StagingActions

        request = load_staging_request(path)
        context = _load_staging_context(path, request.source_conversion_attempt_id)
        evidence = load_staging_evidence(path, args.attempt_id)
        verification = verify_staged_artifact(
            context,
            request,
            evidence,
            MN5StagingActions(config_for_staging_request(request)),
        )
        write_staging_verification(path, verification)
    except Exception as exc:
        print("CORA PRIVATE SIF TARGET VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("VERIFICATION_STATUS=FAIL")
        print(f"FAILURES={type(exc).__name__}:{exc}")
        return 1
    print("CORA PRIVATE SIF TARGET VERIFICATION")
    print(f"RUN_ID={verification.run_id}")
    print(f"ATTEMPT_ID={verification.attempt_id}")
    print(f"TARGET_SHA256={verification.target_sha256 or 'UNAVAILABLE'}")
    print(f"VERIFICATION_STATUS={verification.status.value}")
    print("FAILURES=" + ",".join(verification.failures or ("NONE",)))
    print("APPLICATION_EXECUTED=NO")
    return 0 if verification.status is StagingVerificationStatus.PASS else 1


def cmd_stage_inspect(args: argparse.Namespace) -> int:
    """Inspect staging governance and immutable attempt evidence only."""

    load_operator_environment()
    path = resolve_run(args.run)
    print("CORA PRIVATE SIF STAGING EVIDENCE")
    print(f"RUN_ID={path.name}")
    for name in (
        "13-staging-request.json",
        "13-staging-authorization.json",
        "13-staging-authorization-result.json",
    ):
        print(f"{name}={'PRESENT' if (path / name).is_file() else 'ABSENT'}")
    root = path / "artifact-staging"
    count = 0
    if root.is_dir():
        from cora.artifacts.staging import load_staging_evidence

        for child in sorted(root.iterdir()):
            if not child.is_dir() or not (child / "staging-evidence.json").is_file():
                continue
            count += 1
            try:
                evidence = load_staging_evidence(path, child.name)
                print(f"ATTEMPT={evidence.attempt_id} STATUS={evidence.status.value} REMOTE_WRITES={'YES' if evidence.remote_writes_performed else 'NO'}")
            except Exception as exc:
                print(f"ATTEMPT={child.name} STATUS=INVALID DETAIL={type(exc).__name__}:{exc}")
    print(f"ATTEMPT_COUNT={count}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def cmd_artifact_stage_request(args: argparse.Namespace) -> int:
    """Create a separate governed request for one private dataset/model artifact."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.private_staging import (
            create_private_artifact_staging_request,
            load_private_artifact_staging_context,
            write_private_staging_request,
        )

        context = load_private_artifact_staging_context(path, args.artifact_id)
        request = create_private_artifact_staging_request(
            context,
            request_id=args.request_id,
            approved_target_root=args.approved_target_root,
            destination_path=args.destination,
            materialization_directory=args.materialization_directory,
            ssh_host=args.ssh_host,
            ssh_user=args.ssh_user,
            transfer_host=args.transfer_host,
            transfer_user=args.transfer_user,
            created_by=args.created_by,
            created_at=utcnow(),
        )
        request_path = write_private_staging_request(path, request)
    except Exception as exc:
        print("CORA PRIVATE ARTIFACT STAGING REQUEST")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA PRIVATE ARTIFACT STAGING REQUEST")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"ARTIFACT_ID={request.artifact_id}")
    print(f"STAGING_KIND={request.staging_kind.value}")
    print(f"SOURCE={request.source_path}")
    print(f"SOURCE_SHA256={request.source_sha256}")
    print(f"DESTINATION={request.destination_path}")
    print(f"MATERIALIZATION_DIRECTORY={request.materialization_directory or 'NOT_APPLICABLE'}")
    print(f"EVIDENCE_PATH={request_path}")
    print("ACTION_SCOPE=STAGE_PRIVATE")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("TRANSFER_PERFORMED=NO")
    return 0


def cmd_artifact_stage_preflight(args: argparse.Namespace) -> int:
    """Run local, read-only validation for a private artifact request."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.private_staging import (
            PrivateStagingStatus,
            load_private_artifact_staging_context,
            load_private_staging_authorization,
            load_private_staging_authorization_result,
            load_private_staging_request,
            private_artifact_preflight,
        )

        request = load_private_staging_request(path, args.request_id)
        context = load_private_artifact_staging_context(path, request.artifact_id)
        # Missing approval evidence is an expected governed-blocked state.
        # Malformed evidence still propagates as an error and fails closed.
        try:
            authorization = load_private_staging_authorization(path, request.request_id)
        except FileNotFoundError:
            authorization = None
        try:
            authorization_result = load_private_staging_authorization_result(path, request.request_id)
        except FileNotFoundError:
            authorization_result = None
        target_preflight = None
        if args.live:
            from cora.providers.mn5_slurm.models import MN5ProviderConfig
            from cora.providers.mn5_slurm.staging import MN5StagingActions

            provider_metadata = context.target.provider_metadata
            runtime_binary = provider_metadata.get("live_singularity_binary")
            if not runtime_binary:
                raise SystemExit("TARGET_RUNTIME_BINARY_MISSING")
            config = MN5ProviderConfig.from_environment().model_copy(update={
                "host": request.ssh_host,
                "user": request.ssh_user,
                "transfer_host": request.transfer_host,
                "transfer_user": request.transfer_user,
            })
            target_preflight = MN5StagingActions(config).preflight(
                destination_path=request.destination_path,
                runtime_binary=runtime_binary,
                parent_probe_path=request.approved_target_root,
            )
        preflight = private_artifact_preflight(
            context,
            request,
            authorization=authorization,
            authorization_result=authorization_result,
            target_preflight=target_preflight,
        )
    except Exception as exc:
        print("CORA PRIVATE ARTIFACT STAGING PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA PRIVATE ARTIFACT STAGING PREFLIGHT")
    print(f"RUN_ID={preflight.run_id}")
    print(f"REQUEST_ID={preflight.request_id}")
    print(f"ARTIFACT_ID={preflight.artifact_id}")
    print(f"SOURCE_SHA256_RECORDED={preflight.source_sha256_recorded}")
    print(f"SOURCE_SHA256_OBSERVED={preflight.source_sha256_observed or 'UNAVAILABLE'}")
    print(f"DESTINATION={preflight.destination_path}")
    print(f"AUTHORIZATION_STATUS={preflight.authorization_status}")
    print(f"STATUS={preflight.status.value}")
    print("BLOCKERS=" + ",".join(preflight.blockers or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if preflight.status is PrivateStagingStatus.READY else 1


def cmd_artifact_stage_authorize(args: argparse.Namespace) -> int:
    """Record a separate human decision for one private artifact request."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.private_staging import (
            authorize_private_artifact_staging,
            create_private_artifact_staging_authorization,
            load_private_artifact_staging_context,
            load_private_staging_request,
            write_private_staging_authorization,
        )
        from cora.core.enums import ApprovalDecision

        request = load_private_staging_request(path, args.request_id)
        context = load_private_artifact_staging_context(path, request.artifact_id)
        authorization = create_private_artifact_staging_authorization(
            request,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            authorized_at=utcnow(),
            reason=args.reason,
        )
        result = authorize_private_artifact_staging(context, request, authorization)
        paths = write_private_staging_authorization(path, request, authorization, result)
    except Exception as exc:
        print("CORA PRIVATE ARTIFACT STAGING AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("TRANSFER_PERFORMED=NO")
        return 1
    print("CORA PRIVATE ARTIFACT STAGING AUTHORIZATION")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"STAGING_STATUS={result.status.value}")
    print(f"AUTHORIZED_BY={authorization.authorized_by}")
    print(f"AUTHORIZATION_PATH={paths[0]}")
    print(f"RESULT_PATH={paths[1]}")
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("TRANSFER_PERFORMED=NO")
    return 0 if result.status.value == "AUTHORIZED" else 1


def cmd_artifact_stage_transfer(args: argparse.Namespace) -> int:
    """Perform one explicitly authorized private dataset/model transfer."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.private_staging import (
            PrivateStagingAuthorizationStatus,
            execute_private_artifact_staging,
            load_private_artifact_staging_context,
            load_private_staging_request,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.staging import MN5StagingActions

        request = load_private_staging_request(path, args.request_id)
        context = load_private_artifact_staging_context(path, request.artifact_id)
        auth_path = path / "private-artifact-staging" / request.request_id / "authorization.json"
        result_path = path / "private-artifact-staging" / request.request_id / "authorization-result.json"
        authorization = __import__("cora.artifacts.private_staging", fromlist=["PrivateArtifactStagingAuthorization"]).PrivateArtifactStagingAuthorization.model_validate(json.loads(auth_path.read_text()))
        stored = __import__("cora.artifacts.private_staging", fromlist=["PrivateArtifactAuthorizationResult"]).PrivateArtifactAuthorizationResult.model_validate(json.loads(result_path.read_text()))
        if stored.status is not PrivateStagingAuthorizationStatus.AUTHORIZED:
            raise SystemExit("PRIVATE_ARTIFACT_STAGING_AUTHORIZATION_NOT_AUTHORIZED")
        config = MN5ProviderConfig.from_environment().model_copy(update={
            "host": request.ssh_host,
            "user": request.ssh_user,
            "transfer_host": request.transfer_host,
            "transfer_user": request.transfer_user,
        })
        observation = execute_private_artifact_staging(
            context,
            request,
            authorization,
            MN5StagingActions(config),
            attempt_id=args.attempt_id,
        )
    except Exception as exc:
        print("CORA PRIVATE ARTIFACT STAGING TRANSFER")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA PRIVATE ARTIFACT STAGING TRANSFER")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"ATTEMPT_ID={args.attempt_id}")
    print(f"STATUS={observation.status}")
    print(f"LOCAL_SHA256={observation.local_sha256 or 'UNAVAILABLE'}")
    print(f"REMOTE_FINAL_SHA256={observation.remote_final_sha256 or 'UNAVAILABLE'}")
    print("FAILURES=" + ",".join(observation.failures or ("NONE",)))
    print(f"REMOTE_WRITES_PERFORMED={'YES' if observation.remote_writes_performed else 'NO'}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if observation.status == "SUCCEEDED" else 1


def cmd_artifact_stage_verify(args: argparse.Namespace) -> int:
    """Independently verify a target private file; never executes the application."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.private_staging import (
            load_private_artifact_staging_context,
            load_private_staging_request,
            write_private_staging_verification,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.staging import MN5StagingActions

        request = load_private_staging_request(path, args.request_id)
        context = load_private_artifact_staging_context(path, request.artifact_id)
        config = MN5ProviderConfig.from_environment().model_copy(update={
            "host": request.ssh_host,
            "user": request.ssh_user,
            "transfer_host": request.transfer_host,
            "transfer_user": request.transfer_user,
        })
        actions = MN5StagingActions(config)
        if request.staging_kind.value == "MODEL_ARCHIVE":
            verification = actions.verify_model_snapshot(
                materialization_directory=request.materialization_directory or request.destination_path,
                expected_member_sha256=request.expected_member_sha256,
                expected_inventory_sha256=request.expected_inventory_sha256 or "0" * 64,
                expected_total_bytes=request.expected_total_bytes,
            )
        else:
            verification = actions.verify_file(destination_path=request.destination_path)
        verification_path = write_private_staging_verification(
            path, request, context, verification, attempt_id=args.attempt_id
        )
    except Exception as exc:
        print("CORA PRIVATE ARTIFACT TARGET VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("VERIFICATION_STATUS=FAIL")
        print(f"FAILURES={type(exc).__name__}:{exc}")
        return 1
    print("CORA PRIVATE ARTIFACT TARGET VERIFICATION")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"TARGET={request.destination_path}")
    print(f"TARGET_SHA256={verification.remote_sha256 or 'UNAVAILABLE'}")
    print(f"VERIFICATION_STATUS={verification.status}")
    print("FAILURES=" + ",".join(verification.failures or ("NONE",)))
    print(f"EVIDENCE_PATH={verification_path}")
    print("APPLICATION_EXECUTED=NO")
    return 0 if verification.status == "PASS" else 1


def cmd_hf_cache_request(args: argparse.Namespace) -> int:
    """Create a separate governed request for HF cache adaptation."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.huggingface_cache import (
            create_huggingface_cache_request,
            load_huggingface_cache_context,
            write_huggingface_cache_request,
        )

        context = load_huggingface_cache_context(
            path,
            model_staging_request_id=args.model_staging_request_id,
            model_staging_attempt_id=args.model_staging_attempt_id,
        )
        request = create_huggingface_cache_request(
            context,
            adaptation_id=args.adaptation_id,
            cache_root=args.cache_root,
            created_by=args.created_by,
            created_at=utcnow(),
        )
        evidence_path = write_huggingface_cache_request(path, request)
    except Exception as exc:
        print("CORA HUGGING FACE CACHE ADAPTATION REQUEST")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA HUGGING FACE CACHE ADAPTATION REQUEST")
    print(f"RUN_ID={request.run_id}")
    print(f"ADAPTATION_ID={request.adaptation_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"MODEL_ID={request.model_id}")
    print(f"MODEL_REVISION={request.model_revision}")
    print(f"SOURCE_MATERIALIZATION={request.source_materialization_directory}")
    print(f"SNAPSHOT_DIRECTORY={request.snapshot_directory}")
    print(f"EVIDENCE_PATH={evidence_path}")
    print("ACTION_SCOPE=ADAPT_HF_CACHE")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("PUBLICATION_PERFORMED=NO")
    return 0


def cmd_hf_cache_preflight(args: argparse.Namespace) -> int:
    """Run local/governed read-only checks for HF cache publication."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.huggingface_cache import (
            HuggingFaceCacheStatus,
            load_huggingface_cache_authorization,
            load_huggingface_cache_authorization_result,
            load_huggingface_cache_context,
            load_huggingface_cache_request,
            preflight_huggingface_cache,
        )

        request = load_huggingface_cache_request(path, args.adaptation_id)
        context = load_huggingface_cache_context(
            path,
            model_staging_request_id=request.model_staging_request_id,
            model_staging_attempt_id=request.model_staging_attempt_id,
        )
        try:
            authorization = load_huggingface_cache_authorization(path, request.adaptation_id)
        except FileNotFoundError:
            authorization = None
        try:
            authorization_result = load_huggingface_cache_authorization_result(path, request.adaptation_id)
        except FileNotFoundError:
            authorization_result = None
        target_preflight = None
        if args.live:
            from cora.providers.mn5_slurm.models import MN5ProviderConfig
            from cora.providers.mn5_slurm.staging import MN5StagingActions

            config = MN5ProviderConfig.from_environment().model_copy(update={
                "host": request.ssh_host,
                "user": request.ssh_user,
                "transfer_host": request.transfer_host,
                "transfer_user": request.transfer_user,
            })
            target_preflight = MN5StagingActions(config).preflight_huggingface_cache(
                source_directory=request.source_materialization_directory,
                cache_root=request.cache_root,
                snapshot_directory=request.snapshot_directory,
                approved_target_root=request.approved_target_root,
                expected_member_sha256=request.expected_member_sha256,
            )
        preflight = preflight_huggingface_cache(
            context,
            request,
            authorization=authorization,
            authorization_result=authorization_result,
            target_preflight=target_preflight,
        )
    except Exception as exc:
        print("CORA HUGGING FACE CACHE PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA HUGGING FACE CACHE PREFLIGHT")
    print(f"RUN_ID={preflight.run_id}")
    print(f"ADAPTATION_ID={preflight.adaptation_id}")
    print(f"MODEL_ID={preflight.model_id}")
    print(f"MODEL_REVISION={preflight.model_revision}")
    print(f"SNAPSHOT_DIRECTORY={preflight.snapshot_directory}")
    print(f"AUTHORIZATION_STATUS={preflight.authorization_status}")
    print(f"STATUS={preflight.status.value}")
    print("BLOCKERS=" + ",".join(preflight.blockers or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if preflight.status is HuggingFaceCacheStatus.READY else 1


def cmd_hf_cache_authorize(args: argparse.Namespace) -> int:
    """Record a separate human decision for HF cache publication."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.huggingface_cache import (
            authorize_huggingface_cache,
            create_huggingface_cache_authorization,
            load_huggingface_cache_context,
            load_huggingface_cache_request,
            write_huggingface_cache_authorization,
        )
        from cora.core.enums import ApprovalDecision

        request = load_huggingface_cache_request(path, args.adaptation_id)
        context = load_huggingface_cache_context(
            path,
            model_staging_request_id=request.model_staging_request_id,
            model_staging_attempt_id=request.model_staging_attempt_id,
        )
        authorization = create_huggingface_cache_authorization(
            request,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            authorized_at=utcnow(),
            reason=args.reason,
        )
        result = authorize_huggingface_cache(context, request, authorization)
        paths = write_huggingface_cache_authorization(path, request, authorization, result)
    except Exception as exc:
        print("CORA HUGGING FACE CACHE AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("PUBLICATION_PERFORMED=NO")
        return 1
    print("CORA HUGGING FACE CACHE AUTHORIZATION")
    print(f"RUN_ID={request.run_id}")
    print(f"ADAPTATION_ID={request.adaptation_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"CACHE_STATUS={result.status.value}")
    print(f"AUTHORIZED_BY={authorization.authorized_by}")
    print("REASONS=" + ",".join(result.reasons or ("NONE",)))
    print(f"AUTHORIZATION_PATH={paths[0]}")
    print(f"RESULT_PATH={paths[1]}")
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("PUBLICATION_PERFORMED=NO")
    return 0 if result.status.value == "AUTHORIZED" else 1


def cmd_hf_cache_publish(args: argparse.Namespace) -> int:
    """Publish the governed HF snapshot after separate approval."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.huggingface_cache import (
            HuggingFaceCacheAuthorizationStatus,
            authorize_huggingface_cache,
            load_huggingface_cache_authorization,
            load_huggingface_cache_authorization_result,
            load_huggingface_cache_context,
            load_huggingface_cache_request,
            publish_huggingface_cache,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.staging import MN5StagingActions

        request = load_huggingface_cache_request(path, args.adaptation_id)
        context = load_huggingface_cache_context(
            path,
            model_staging_request_id=request.model_staging_request_id,
            model_staging_attempt_id=request.model_staging_attempt_id,
        )
        authorization = load_huggingface_cache_authorization(path, request.adaptation_id)
        authorization_result = load_huggingface_cache_authorization_result(path, request.adaptation_id)
        expected = authorize_huggingface_cache(context, request, authorization)
        if expected != authorization_result or expected.status is not HuggingFaceCacheAuthorizationStatus.AUTHORIZED:
            raise SystemExit("HF_CACHE_AUTHORIZATION_NOT_VALID")
        config = MN5ProviderConfig.from_environment().model_copy(update={
            "host": request.ssh_host,
            "user": request.ssh_user,
            "transfer_host": request.transfer_host,
            "transfer_user": request.transfer_user,
        })
        observation = publish_huggingface_cache(
            context,
            request,
            authorization,
            authorization_result,
            MN5StagingActions(config),
            attempt_id=args.attempt_id,
        )
    except Exception as exc:
        print("CORA HUGGING FACE CACHE PUBLICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA HUGGING FACE CACHE PUBLICATION")
    print(f"RUN_ID={request.run_id}")
    print(f"ADAPTATION_ID={request.adaptation_id}")
    print(f"ATTEMPT_ID={args.attempt_id}")
    print(f"SNAPSHOT_DIRECTORY={request.snapshot_directory}")
    print(f"STATUS={observation.status}")
    print("FAILURES=" + ",".join(observation.failures or ("NONE",)))
    print(f"REMOTE_WRITES_PERFORMED={'YES' if observation.remote_writes_performed else 'NO'}")
    return 0 if observation.status == "SUCCEEDED" else 1


def cmd_hf_cache_verify(args: argparse.Namespace) -> int:
    """Independently verify the derived snapshot without executing inference."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.artifacts.huggingface_cache import (
            load_huggingface_cache_context,
            load_huggingface_cache_request,
            validate_huggingface_cache_publication,
            write_huggingface_cache_verification,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.staging import MN5StagingActions

        request = load_huggingface_cache_request(path, args.adaptation_id)
        context = load_huggingface_cache_context(
            path,
            model_staging_request_id=request.model_staging_request_id,
            model_staging_attempt_id=request.model_staging_attempt_id,
        )
        publication = validate_huggingface_cache_publication(
            path, request, args.publication_attempt_id
        )
        if publication.status != "SUCCEEDED" or publication.snapshot_directory != request.snapshot_directory:
            raise SystemExit("HF_CACHE_PUBLICATION_EVIDENCE_NOT_VALID")
        config = MN5ProviderConfig.from_environment().model_copy(update={
            "host": request.ssh_host,
            "user": request.ssh_user,
            "transfer_host": request.transfer_host,
            "transfer_user": request.transfer_user,
        })
        observation = MN5StagingActions(config).verify_huggingface_cache(
            snapshot_directory=request.snapshot_directory,
            expected_member_sha256=request.expected_member_sha256,
            expected_inventory_sha256=request.source_inventory_sha256,
        )
        evidence_path = write_huggingface_cache_verification(
            path, request, observation, attempt_id=args.verification_attempt_id
        )
    except Exception as exc:
        print("CORA HUGGING FACE CACHE VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("VERIFICATION_STATUS=FAIL")
        print(f"FAILURES={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA HUGGING FACE CACHE VERIFICATION")
    print(f"RUN_ID={request.run_id}")
    print(f"ADAPTATION_ID={request.adaptation_id}")
    print(f"SNAPSHOT_DIRECTORY={request.snapshot_directory}")
    print(f"TARGET_INVENTORY_SHA256={observation.observed_inventory_sha256 or 'UNAVAILABLE'}")
    print(f"VERIFICATION_STATUS={observation.status}")
    print("FAILURES=" + ",".join(observation.failures or ("NONE",)))
    print(f"EVIDENCE_PATH={evidence_path}")
    print("APPLICATION_EXECUTED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if observation.status == "PASS" else 1


def cmd_post_staging_readiness(args: argparse.Namespace) -> int:
    """Assess current readiness from completed conversion/staging evidence only."""

    load_operator_environment()
    path = resolve_run(args.run)
    output = path / POST_STAGING_READINESS_NAME
    _require_new_governance_artifact(path, output.name)
    try:
        from cora.providers.mn5_slurm.readiness import compile_post_staging

        readiness, _, _ = compile_post_staging(
            path,
            repo_root=ROOT,
            conversion_attempt_id=args.conversion_attempt_id,
            staging_attempt_id=args.staging_attempt_id,
            walltime=args.walltime,
            bundle_root=_p0c_bundle_root(),
        )
        write_json_exclusive(output, readiness)
    except Exception as exc:
        print("CORA POST-STAGING READINESS")
        print(f"RUN_ID={path.name}")
        print("READINESS_STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA POST-STAGING READINESS")
    print(f"RUN_ID={readiness.run_id}")
    print(f"READINESS_ID={readiness.readiness_id}")
    print(f"READINESS_HASH={readiness.canonical_hash}")
    print(f"HISTORICAL_BLUEPRINT_READINESS={readiness.historical_blueprint_readiness}")
    print(f"CURRENT_ARTIFACT_READINESS={readiness.current_artifact_readiness}")
    print(f"SLURM_PLAN_VALIDATION={readiness.slurm_plan_validation}")
    print(f"SCHEDULER_ELIGIBILITY={readiness.scheduler_eligibility}")
    print(f"EXECUTION_READINESS={readiness.execution_readiness}")
    print(f"PLAN_REVIEW_STATUS={readiness.plan_review_status}")
    print("FINDINGS=" + ",".join(item.code for item in readiness.findings) if readiness.findings else "FINDINGS=NONE")
    print("EXECUTION_AUTHORIZATION=NOT_AUTHORIZED")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def cmd_p0b_execution_readiness(args: argparse.Namespace) -> int:
    """Compile the run-bound P0-B independent-inference readiness evidence.

    This is a local, non-submitting compiler.  It consumes explicit
    run-scoped artifact evidence and emits immutable assignment, plan, script,
    and readiness records.  It does not contact MN5 or execute the rendered
    script.
    """

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.independent_readiness import (
            compile_independent_execution_readiness,
            write_execution_readiness_evidence,
        )

        readiness, input_manifest, assignment, plan, rendered = compile_independent_execution_readiness(
            path,
            repo_root=ROOT,
            conversion_attempt_id=args.conversion_attempt_id,
            sif_staging_attempt_id=args.sif_staging_attempt_id,
            dataset_staging_request_id=args.dataset_staging_request_id,
            dataset_staging_attempt_id=args.dataset_staging_attempt_id,
            model_staging_request_id=args.model_staging_request_id,
            model_staging_attempt_id=args.model_staging_attempt_id,
            hf_adaptation_id=args.hf_adaptation_id,
            hf_publication_attempt_id=args.hf_publication_attempt_id,
            hf_verification_attempt_id=args.hf_verification_attempt_id,
            walltime=args.walltime,
            tasks_per_node=args.tasks_per_node,
            execution_attempt_id=args.execution_attempt_id,
        )
        paths = write_execution_readiness_evidence(
            path, readiness, input_manifest, assignment, plan, rendered
        )
    except Exception as exc:
        print("CORA P0-B EXECUTION READINESS")
        print(f"RUN_ID={path.name}")
        print("P0B_READINESS_STATUS=BLOCKED")
        print(f"P0B_READINESS_ERROR={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1

    print("CORA P0-B EXECUTION READINESS")
    print(f"RUN_ID={readiness.run_id}")
    print(f"READINESS_ID={readiness.readiness_id}")
    print(f"READINESS_HASH={readiness.canonical_hash}")
    print(f"P0B_READINESS_STATUS={readiness.readiness_status}")
    print(f"EXECUTION_READINESS={readiness.execution_readiness}")
    print(f"CANDIDATE_ID={readiness.candidate_id}")
    print(f"CANDIDATE_FAMILY={readiness.candidate_family}")
    print(f"BLUEPRINT_HASH={readiness.blueprint_hash}")
    print(f"INPUT_COUNT={readiness.assignment.input_count}")
    print(f"WORKER_COUNT={readiness.assignment.worker_count}")
    print(f"ASSIGNMENT_STRATEGY={readiness.assignment.assignment_strategy}")
    print(f"ASSIGNMENT_HASH={readiness.assignment.manifest_hash}")
    print(f"PLAN_STATUS={readiness.plan_validation_status}")
    print(f"PLAN_ID={readiness.dynamic_plan_id}")
    print(f"EXECUTION_ATTEMPT_ID={readiness.execution_attempt_id or 'UNSPECIFIED'}")
    print(f"SCRIPT_SHA256={readiness.script_sha256 or 'UNAVAILABLE'}")
    print("FINDINGS=" + ",".join(item.code for item in readiness.findings) if readiness.findings else "FINDINGS=NONE")
    for key, value in sorted(paths.items()):
        print(f"{key.upper()}_EVIDENCE={value}")
    print("EXECUTION_AUTHORIZATION=NOT_AUTHORIZED")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def cmd_p0b_full_execution_readiness(args: argparse.Namespace) -> int:
    """Compose validated P0-B scheduler, output, and runtime evidence."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.independent_readiness import (
            assess_independent_full_execution_readiness,
            write_full_execution_readiness,
        )

        assessment = assess_independent_full_execution_readiness(
            path,
            readiness_revision=args.readiness_revision,
            scheduler_validation_id=args.scheduler_validation_id,
            output_request_id=args.output_request_id,
            output_readiness_id=args.output_readiness_id,
            runtime_request_id=args.runtime_request_id,
            runtime_reconciliation_id=args.runtime_reconciliation_id,
            runtime_status_id=args.runtime_status_id,
            runtime_verification_id=args.runtime_verification_id,
            runtime_readiness_reconciliation_id=args.runtime_readiness_reconciliation_id,
            assessment_id=args.assessment_id,
        )
        evidence_path = write_full_execution_readiness(path, assessment)
    except Exception as exc:
        print("CORA P0-B FULL EXECUTION READINESS")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA P0-B FULL EXECUTION READINESS")
    print(f"RUN_ID={assessment.run_id}")
    print(f"ASSESSMENT_ID={assessment.assessment_id}")
    print(f"ASSESSMENT_HASH={assessment.canonical_hash}")
    print(f"READINESS_STATUS={assessment.readiness_status}")
    print(f"EXECUTION_READINESS={assessment.execution_readiness}")
    print(f"AUTHORIZATION_ELIGIBILITY={assessment.authorization_eligibility}")
    print(f"SCHEDULER_ELIGIBILITY={assessment.scheduler_eligibility}")
    print(f"OUTPUT_DIRECTORY_READINESS={assessment.output_directory_readiness}")
    print(f"RUNTIME_READINESS={assessment.runtime_readiness}")
    print(f"EXECUTION_AUTHORIZATION={assessment.execution_authorization_status}")
    print("CLEARED_FINDINGS=" + ",".join(assessment.cleared_findings or ("NONE",)))
    print("PRESERVED_FINDINGS=" + ",".join(assessment.preserved_findings or ("NONE",)))
    print("WARNINGS=" + ",".join(assessment.warnings or ("NONE",)))
    print("BLOCKERS=" + ",".join(assessment.blockers or ("NONE",)))
    print(f"JOB_ID={assessment.job_id}")
    print(f"EVIDENCE={evidence_path}")
    print("HUMAN_EXECUTION_AUTHORIZATION_ISSUED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def cmd_p0b_execution_approval_request(args: argparse.Namespace) -> int:
    """Create a review-only approval request for an eligible P0-B assessment."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.independent_readiness import (
            P0BFullExecutionReadiness,
            assert_full_execution_readiness_hash,
        )
        from cora.providers.mn5_slurm.independent_execution_governance import (
            build_independent_execution_approval_request,
            write_independent_execution_approval_request,
        )

        assessment_path = path / "p0b-full-execution-readiness" / f"{args.assessment_id}.json"
        assessment = P0BFullExecutionReadiness.model_validate(read_json(assessment_path))
        assert_full_execution_readiness_hash(assessment)
        passport = read_json(path / "06-target-capability-passport.json")
        target = read_json(path / "06-target-validation.json")
        request = build_independent_execution_approval_request(
            path,
            assessment,
            request_id=args.request_id,
            requested_by=args.requested_by,
            reason=args.reason,
            target_passport_id=str(passport.get("passport_id", "")),
            target_id=str(target.get("target_id", "")),
            target_endpoint=str(target.get("control_endpoint", "")),
            target_user=str(target.get("authenticated_user", "")),
            account=str(target.get("account", "")),
            partition=str(target.get("default_partition", "")),
            qos=str(target.get("default_qos", "")),
        )
        request_path = write_independent_execution_approval_request(path, request)
    except Exception as exc:
        print("CORA P0-B EXECUTION APPROVAL REQUEST")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("AUTHORIZATION_ISSUED=NO")
        print("SUBMISSION_PERFORMED=NO")
        return 1
    print("CORA P0-B EXECUTION APPROVAL REQUEST")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"ASSESSMENT_ID={request.assessment_id}")
    print(f"ASSESSMENT_HASH={request.assessment_hash}")
    print(f"CAPACITY_STAGE={request.capacity_stage}")
    print(f"ALLOCATION_CAPACITY_STATUS={request.allocation_capacity_status}")
    print("ACKNOWLEDGEMENT_REQUIRED=" + ",".join(request.acknowledgement_required or ("NONE",)))
    print(f"REQUEST_PATH={request_path}")
    print("HUMAN_DECISION_REQUIRED=YES")
    print("AUTHORIZATION_ISSUED=NO")
    print("SUBMISSION_PERFORMED=NO")
    return 0


def cmd_p0b_execution_authorize(args: argparse.Namespace) -> int:
    """Record an explicit P0-B decision; this command never submits work."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.independent_execution_governance import (
            P0BExecutionApprovalRequest,
            build_independent_execution_authorization,
            write_independent_execution_authorization,
        )

        request_path = path / "p0b-execution-governance" / args.request_id / "request.json"
        request = P0BExecutionApprovalRequest.model_validate(read_json(request_path))
        authorization = build_independent_execution_authorization(
            request,
            authorization_id=args.authorization_id,
            decision=args.decision,
            authorized_by=args.authorized_by,
            reason=args.reason,
            acknowledged_risks=tuple(args.acknowledge_risk or ()),
        )
        auth_path, result_path = write_independent_execution_authorization(path, request, authorization)
        result = read_json(result_path)
    except Exception as exc:
        print("CORA P0-B EXECUTION AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("SUBMISSION_PERFORMED=NO")
        return 1
    print("CORA P0-B EXECUTION AUTHORIZATION")
    print(f"RUN_ID={path.name}")
    print(f"AUTHORIZATION_ID={authorization.authorization_id}")
    print(f"DECISION={authorization.decision}")
    print(f"STATUS={result.get('status', 'UNKNOWN')}")
    print("REASONS=" + ",".join(result.get("reasons") or ("NONE",)))
    print(f"AUTHORIZATION_PATH={auth_path}")
    print(f"AUTHORIZATION_RESULT_PATH={result_path}")
    print("SUBMISSION_PERFORMED=NO")
    return 0 if result.get("status") == "AUTHORIZED" else 1


def cmd_p0b_execution_submit(args: argparse.Namespace) -> int:
    """Submit the independently planned workload after explicit approval."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B EXECUTION SUBMISSION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED:EXPLICIT_--LIVE_REQUIRED")
        print("REMOTE_MUTATION_PERFORMED=NO")
        return 1
    try:
        from cora.providers.mn5_slurm.independent_execution import (
            submit_independent_execution,
            write_independent_submission,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        evidence = submit_independent_execution(
            path,
            request_id=args.request_id,
            attempt_id=args.attempt_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_independent_submission(path, evidence)
    except Exception as exc:
        print("CORA P0-B EXECUTION SUBMISSION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("REMOTE_MUTATION_PERFORMED=NO")
        return 1
    print("CORA P0-B EXECUTION SUBMISSION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"STATUS={evidence.status}")
    print(f"JOB_ID={evidence.job_id or 'UNKNOWN'}")
    print(f"SUBMISSION_ATTEMPTS={evidence.submission_attempts}")
    print("FAILURES=" + ",".join(evidence.failure_reasons or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_MUTATION_PERFORMED=" + ("YES" if evidence.remote_mutation_performed else "NO"))
    return 0 if evidence.status == "SUBMITTED" else 1


def cmd_p0b_execution_status(args: argparse.Namespace) -> int:
    """Observe an approved independent job and verify its allocation contract."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B EXECUTION STATUS")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED:EXPLICIT_--LIVE_REQUIRED")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        from cora.providers.mn5_slurm.independent_execution import (
            observe_independent_execution,
            write_independent_status,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        evidence = observe_independent_execution(
            path,
            request_id=args.request_id,
            status_id=args.status_id,
            capacity_verification_id=args.capacity_verification_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_independent_status(path, evidence)
    except Exception as exc:
        print("CORA P0-B EXECUTION STATUS")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B EXECUTION STATUS")
    print(f"RUN_ID={evidence.run_id}")
    print(f"STATUS_ID={evidence.status_id}")
    print(f"JOB_ID={evidence.job_id}")
    print(f"JOB_STATE={evidence.scheduler_state}")
    print(f"EXIT_CODE={evidence.exit_code or 'UNKNOWN'}")
    print(f"NODE_LIST={evidence.node_list or 'UNKNOWN'}")
    print(f"CAPACITY_STATUS={evidence.capacity.status}")
    print("FINDINGS=" + ",".join(evidence.findings or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if evidence.scheduler_state in {"COMPLETED", "COMPLETED+", "CD"} and not evidence.findings else 1


def cmd_p0b_execution_reconcile(args: argparse.Namespace) -> int:
    """Reconcile an UNKNOWN independent submission with read-only accounting."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B EXECUTION SUBMISSION RECONCILIATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED:EXPLICIT_--LIVE_REQUIRED")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        from cora.providers.mn5_slurm.independent_execution import (
            reconcile_independent_submission,
            write_independent_reconciliation,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        reconciliation, recovered = reconcile_independent_submission(
            path,
            request_id=args.request_id,
            reconciliation_id=args.reconciliation_id,
            recovered_job_id=args.job_id,
            candidate_job_ids=tuple(args.candidate_job_id or ()),
            config=MN5ProviderConfig.from_environment(),
        )
        reconciliation_path, recovered_path = write_independent_reconciliation(path, reconciliation, recovered)
    except Exception as exc:
        print("CORA P0-B EXECUTION SUBMISSION RECONCILIATION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B EXECUTION SUBMISSION RECONCILIATION")
    print(f"RUN_ID={reconciliation.run_id}")
    print(f"RECONCILIATION_ID={reconciliation.reconciliation_id}")
    print(f"STATUS={reconciliation.status}")
    print(f"JOB_ID={reconciliation.recovered_job_id or 'UNKNOWN'}")
    print(f"EVIDENCE={reconciliation_path}")
    print(f"RECOVERED_SUBMISSION={recovered_path or 'NONE'}")
    print("ORIGINAL_SUBMISSION_MODIFIED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if reconciliation.status == "RECONCILED" else 1


def cmd_p0b_execution_verify(args: argparse.Namespace) -> int:
    """Verify all independent worker outputs after a verified allocation."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B SCIENTIFIC VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED:EXPLICIT_--LIVE_REQUIRED")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        from cora.providers.mn5_slurm.independent_execution import (
            verify_independent_execution_results,
            write_independent_result,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        evidence = verify_independent_execution_results(
            path,
            request_id=args.request_id,
            status_id=args.status_id,
            verification_id=args.verification_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_independent_result(path, evidence)
    except Exception as exc:
        print("CORA P0-B SCIENTIFIC VERIFICATION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B SCIENTIFIC VERIFICATION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"VERIFICATION_ID={evidence.verification_id}")
    print(f"JOB_ID={evidence.job_id}")
    print(f"STATUS={evidence.verification_status}")
    print(f"EXPECTED_ITEMS={evidence.expected_item_count}")
    print(f"OBSERVED_ITEMS={evidence.observed_item_count}")
    print(f"SUCCESSFUL_ITEMS={evidence.successful_items}")
    print(f"FAILED_ITEMS={evidence.failed_items}")
    print("FINDINGS=" + ",".join(evidence.findings or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if evidence.verification_status == "PASS" else 1


def cmd_execution_plan(args: argparse.Namespace) -> int:
    """Generate a versioned provider plan and Slurm script without executing it."""

    load_operator_environment()
    path = resolve_run(args.run)
    readiness_path = path / POST_STAGING_READINESS_NAME
    spec_path = path / EXECUTION_SPECIFICATION_NAME
    script_path = path / SLURM_SCRIPT_NAME
    if not readiness_path.is_file():
        raise SystemExit("POST_STAGING_READINESS_MISSING: run post-staging-readiness first")
    _require_new_governance_artifact(path, spec_path.name)
    _require_new_governance_artifact(path, script_path.name)
    try:
        from cora.providers.mn5_slurm.readiness import (
            bind_specification_to_stored_readiness,
            compile_post_staging,
            load_readiness,
        )

        recorded_readiness = load_readiness(readiness_path)
        readiness, specification, script = compile_post_staging(
            path,
            repo_root=ROOT,
            conversion_attempt_id=args.conversion_attempt_id,
            staging_attempt_id=args.staging_attempt_id,
            walltime=args.walltime,
            bundle_root=_p0c_bundle_root(),
            created_at=recorded_readiness.created_at,
        )
        specification = bind_specification_to_stored_readiness(
            specification,
            recorded_readiness,
            readiness,
        )
        write_json_exclusive(spec_path, specification)
        with script_path.open("x", encoding="utf-8") as handle:
            handle.write(script)
    except Exception as exc:
        print("CORA EXECUTION PLAN")
        print(f"RUN_ID={path.name}")
        print("PLAN_STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA EXECUTION PLAN")
    print(f"RUN_ID={specification.run_id}")
    print(f"SPECIFICATION_ID={specification.specification_id}")
    print(f"SPECIFICATION_HASH={specification.canonical_hash}")
    print(f"BLUEPRINT_HASH={specification.original_blueprint_hash}")
    print(f"CANDIDATE_ID={specification.candidate_id}")
    print(f"CANDIDATE_FAMILY={specification.candidate_family}")
    print(f"READINESS_ID={specification.readiness_id}")
    print(f"SCRIPT_SHA256={specification.rendered_script_sha256}")
    print(f"EXECUTION_READINESS={specification.execution_readiness}")
    print(f"PLAN_REVIEW_STATUS={specification.plan_review_status}")
    print(f"SCRIPT={script_path}")
    print("EXECUTION_AUTHORIZATION=NOT_AUTHORIZED")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def cmd_execution_plan_inspect(args: argparse.Namespace) -> int:
    """Inspect the canonical post-staging execution specification."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.readiness import load_specification

        specification_path = path / EXECUTION_SPECIFICATION_NAME
        if not specification_path.is_file():
            specification_path = path / LEGACY_EXECUTION_SPECIFICATION_NAME
        specification = load_specification(specification_path)
    except Exception as exc:
        print("CORA EXECUTION PLAN INSPECTION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=INVALID:{type(exc).__name__}:{exc}")
        return 1
    print("CORA EXECUTION PLAN INSPECTION")
    print(f"RUN_ID={specification.run_id}")
    print(f"SPECIFICATION_ID={specification.specification_id}")
    print(f"SPECIFICATION_HASH={specification.canonical_hash}")
    print(f"BLUEPRINT_HASH={specification.original_blueprint_hash}")
    print(f"TARGET_SIF={specification.artifact_binding.target_sif_path}")
    print(f"TARGET_SIF_SHA256={specification.artifact_binding.target_sif_sha256}")
    print(f"RESOURCE_PLAN={specification.provider_execution_plan.nodes} node(s), {specification.provider_execution_plan.tasks} task(s), {specification.provider_execution_plan.tasks_per_node} task(s)/node, {specification.provider_execution_plan.cpus_per_task} CPU/task")
    print(f"SCRIPT_SHA256={specification.rendered_script_sha256}")
    print(f"EXECUTION_READINESS={specification.execution_readiness}")
    print(f"REMAINING_FINDINGS={','.join(item.code for item in specification.readiness_findings) or 'NONE'}")
    print("EXECUTION_AUTHORIZATION=NOT_AUTHORIZED")
    return 0


def cmd_slurm_script_inspect(args: argparse.Namespace) -> int:
    """Inspect and re-hash the generated Slurm script; never execute it."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.readiness import load_specification

        specification_path = path / FINAL_EXECUTION_SPECIFICATION_NAME
        if specification_path.is_file():
            from cora.providers.mn5_slurm.final_readiness import load_final_specification
            specification = load_final_specification(specification_path)
            script_path = path / FINAL_SLURM_SCRIPT_NAME
        else:
            specification_path = path / EXECUTION_SPECIFICATION_NAME
            if not specification_path.is_file():
                specification_path = path / LEGACY_EXECUTION_SPECIFICATION_NAME
            specification = load_specification(specification_path)
            script_path = path / SLURM_SCRIPT_NAME
        if not script_path.is_file():
            script_path = path / LEGACY_SLURM_SCRIPT_NAME
        observed = sha256_file(script_path)
        if observed != specification.rendered_script_sha256:
            raise SystemExit("SLURM_SCRIPT_SHA256_MISMATCH")
        script = script_path.read_text(encoding="utf-8")
    except Exception as exc:
        print("CORA SLURM SCRIPT INSPECTION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=INVALID:{type(exc).__name__}:{exc}")
        return 1
    print("CORA SLURM SCRIPT INSPECTION")
    print(f"RUN_ID={path.name}")
    print(f"SCRIPT={script_path}")
    print(f"SCRIPT_SHA256={observed}")
    print(f"SCRIPT_LINES={len(script.splitlines())}")
    print(f"SBATCH_PRESENT={'YES' if '#SBATCH' in script else 'NO'}")
    print(f"SRUN_PRESENT={'YES' if 'srun' in script else 'NO'}")
    print("SCRIPT_EXECUTED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def _parse_utc(value: str | None) -> datetime | None:
    if value is None:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def _final_paths(path: Path) -> tuple[Path, Path, Path]:
    return (
        path / FINAL_EXECUTION_SPECIFICATION_NAME,
        path / FINAL_APPROVAL_PACKET_NAME,
        path / FINAL_SLURM_SCRIPT_NAME,
    )


def cmd_final_execution_plan(args: argparse.Namespace) -> int:
    """Compile a fresh, non-submitting final Slurm specification."""

    load_operator_environment()
    path = resolve_run(args.run)
    spec_path, packet_path, script_path = _final_paths(path)
    for target in (spec_path, packet_path, script_path):
        _require_new_governance_artifact(path, target.name)
    try:
        from cora.providers.mn5_slurm.final_readiness import (
            HoldPolicy,
            build_hold_policy,
            build_walltime_review,
            compile_final_execution,
        )
        prior_path = path / EXECUTION_SPECIFICATION_NAME
        from cora.providers.mn5_slurm.readiness import load_specification

        prior = load_specification(prior_path)
        walltime = build_walltime_review(
            args.walltime,
            reviewed_by=args.walltime_reviewed_by,
            source=args.walltime_source,
            reason=args.walltime_reason,
            reviewed_at=_parse_utc(args.walltime_reviewed_at),
        )
        hold = build_hold_policy(
            args.hold_policy,
            observed_hold_seconds=prior.source_contract.hold_seconds,
            selected_by=args.hold_selected_by,
            reason=args.hold_reason,
            approved_by=args.hold_approved_by,
            approved_at=_parse_utc(args.hold_approved_at),
            approval_reason=args.hold_approval_reason,
        )
        specification, packet, script = compile_final_execution(
            path,
            repo_root=ROOT,
            walltime_review=walltime,
            hold_policy=hold,
            conversion_attempt_id=args.conversion_attempt_id,
            staging_attempt_id=args.staging_attempt_id,
            revision=args.revision,
            bundle_root=_p0c_bundle_root(),
        )
        write_json_exclusive(spec_path, specification)
        write_json_exclusive(packet_path, packet)
        with script_path.open("x", encoding="utf-8") as handle:
            handle.write(script)
    except Exception as exc:
        print("CORA FINAL EXECUTION PLAN")
        print(f"RUN_ID={path.name}")
        print("PLAN_STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA FINAL EXECUTION PLAN")
    print(f"RUN_ID={specification.run_id}")
    print(f"SPECIFICATION_ID={specification.specification_id}")
    print(f"SPECIFICATION_HASH={specification.canonical_hash}")
    print(f"SCRIPT_SHA256={specification.rendered_script_sha256}")
    print(f"WALLTIME={specification.walltime_review.walltime}")
    print(f"HOLD_POLICY={specification.hold_policy.policy}")
    print(f"HOLD_SECONDS={specification.hold_policy.execution_hold_seconds}")
    print(f"EXECUTION_READINESS={specification.execution_readiness}")
    print(f"PLAN_REVIEW_STATUS={specification.plan_review_status}")
    print(f"SCRIPT={script_path}")
    print("EXECUTION_AUTHORIZATION=NOT_AUTHORIZED")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0


def cmd_output_request(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    output = path / OUTPUT_REQUEST_NAME
    _require_new_governance_artifact(path, output.name)
    try:
        from cora.providers.mn5_slurm.final_readiness import create_output_request, load_final_specification

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        request = create_output_request(
            specification,
            approved_project_root=args.approved_project_root,
            requested_by=args.requested_by,
            reason=args.reason,
            request_id=args.request_id,
        )
        write_json_exclusive(output, request)
    except Exception as exc:
        print("CORA OUTPUT PREPARATION REQUEST")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        return 1
    print("CORA OUTPUT PREPARATION REQUEST")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"OUTPUT_DIRECTORY={request.output_directory}")
    print(f"ACTION_SCOPE={request.action.value}")
    print(f"MODE_POLICY={request.mode_policy.value}")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_output_authorize(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    auth_path = path / OUTPUT_AUTHORIZATION_NAME
    result_path = path / OUTPUT_AUTHORIZATION_RESULT_NAME
    _require_new_governance_artifact(path, auth_path.name)
    _require_new_governance_artifact(path, result_path.name)
    try:
        from cora.core.enums import ApprovalDecision
        from cora.governance.output import OutputPreparationAuthorization
        from cora.providers.mn5_slurm.final_readiness import load_output_request, validate_output_authorization

        request = load_output_request(path / OUTPUT_REQUEST_NAME)
        authorization = OutputPreparationAuthorization(
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            run_id=request.run_id,
            specification_id=request.specification_id,
            specification_hash=request.specification_hash,
            output_directory=request.output_directory,
            action=request.action,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            authorized_at=_parse_utc(args.authorized_at) or utcnow(),
            mode_policy=request.mode_policy,
            reason=args.reason,
        )
        result = validate_output_authorization(request, authorization)
        write_json_exclusive(auth_path, authorization)
        write_json_exclusive(result_path, result)
    except Exception as exc:
        print("CORA OUTPUT PREPARATION AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        return 1
    print("CORA OUTPUT PREPARATION AUTHORIZATION")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"AUTHORIZATION_STATUS={result.status.value}")
    print("AUTHORIZED_ACTIONS=" + ",".join(action.value for action in result.authorized_actions))
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if result.status.value == "AUTHORIZED" else 1


def _output_authorization_correction_directory(path: Path, correction_id: str) -> Path:
    from cora.providers.mn5_slurm.final_readiness import output_authorization_correction_directory

    return output_authorization_correction_directory(path, correction_id)


def cmd_output_correction_inspect(args: argparse.Namespace) -> int:
    """Display the exact blocked record that a human may correct."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.governance.output import (
            OutputPreparationAuthorizationResult,
            authorization_result_record_hash,
        )
        from cora.providers.mn5_slurm.final_readiness import load_final_specification, load_output_request

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        request = load_output_request(path / OUTPUT_REQUEST_NAME)
        original = OutputPreparationAuthorizationResult.model_validate(
            read_json(path / OUTPUT_AUTHORIZATION_RESULT_NAME)
        )
        print("CORA OUTPUT AUTHORIZATION CORRECTION REVIEW")
        print(f"RUN_ID={path.name}")
        print(f"REQUEST_ID={request.request_id}")
        print(f"REQUEST_HASH={request.canonical_hash}")
        print(f"SPECIFICATION_ID={specification.specification_id}")
        print(f"SPECIFICATION_HASH={specification.canonical_hash}")
        print(f"OUTPUT_DIRECTORY={request.output_directory}")
        print(f"ACTION_SCOPE={request.action.value}")
        print(f"MODE_POLICY={request.mode_policy.value}")
        print(f"ORIGINAL_AUTHORIZATION_STATUS={original.status.value}")
        print(f"ORIGINAL_AUTHORIZATION_RESULT_HASH={authorization_result_record_hash(original)}")
        print("CORRECTION_ELIGIBLE=" + ("YES" if original.status.value == "BLOCKED" else "NO"))
        print("SLURM_EXECUTION_AUTHORIZED=NO")
    except Exception as exc:
        print("CORA OUTPUT AUTHORIZATION CORRECTION REVIEW")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_EXECUTION_AUTHORIZED=NO")
        return 1
    return 0 if original.status.value == "BLOCKED" else 1


def cmd_output_authorize_correction(args: argparse.Namespace) -> int:
    """Record and independently validate one human-approved correction."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.core.enums import ApprovalDecision
        from cora.governance.output import (
            OutputPreparationAuthorizationCorrection,
            OutputPreparationAuthorizationResult,
            authorization_result_record_hash,
            correction_authorization_result,
            correction_hash,
        )
        from cora.providers.mn5_slurm.final_readiness import load_final_specification, load_output_request

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        request = load_output_request(path / OUTPUT_REQUEST_NAME)
        original = OutputPreparationAuthorizationResult.model_validate(
            read_json(path / OUTPUT_AUTHORIZATION_RESULT_NAME)
        )
        correction_directory = _output_authorization_correction_directory(path, args.correction_id)
        if correction_directory.exists():
            raise SystemExit(f"GOVERNANCE_ARTIFACT_ALREADY_EXISTS={correction_directory}")
        correction = OutputPreparationAuthorizationCorrection(
            correction_id=args.correction_id,
            original_authorization_result_hash=authorization_result_record_hash(original),
            request_id=request.request_id,
            request_hash=request.canonical_hash or "0" * 64,
            run_id=request.run_id,
            specification_id=specification.specification_id,
            specification_hash=specification.canonical_hash or "0" * 64,
            output_directory=request.output_directory,
            action=request.action,
            mode_policy=request.mode_policy,
            decision=ApprovalDecision(args.decision),
            reviewed_by=args.reviewed_by,
            reviewed_at=_parse_utc(args.reviewed_at) or utcnow(),
            authorized_by=args.authorized_by,
            authorized_at=_parse_utc(args.authorized_at) or utcnow(),
            reason=args.reason,
        )
        correction = correction.model_copy(update={"canonical_hash": correction_hash(correction)})
        result = correction_authorization_result(
            request,
            correction,
            original,
            specification_id=specification.specification_id,
            specification_hash=specification.canonical_hash or "0" * 64,
        )
        write_json_exclusive(correction_directory / OUTPUT_AUTHORIZATION_CORRECTION_AUTH_NAME, correction)
        write_json_exclusive(correction_directory / OUTPUT_AUTHORIZATION_CORRECTION_RESULT_NAME, result)
    except Exception as exc:
        print("CORA OUTPUT AUTHORIZATION CORRECTION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_EXECUTION_AUTHORIZED=NO")
        return 1
    print("CORA OUTPUT AUTHORIZATION CORRECTION")
    print(f"RUN_ID={path.name}")
    print(f"CORRECTION_ID={correction.correction_id}")
    print(f"CORRECTION_HASH={correction.canonical_hash}")
    print(f"CORRECTION_RESULT_HASH={result.canonical_hash}")
    print(f"AUTHORIZATION_STATUS={result.status.value}")
    print("AUTHORIZED_ACTIONS=" + ",".join(action.value for action in result.authorized_actions))
    print(f"AUTHORIZATION_EVIDENCE={correction_directory / OUTPUT_AUTHORIZATION_CORRECTION_AUTH_NAME}")
    print(f"AUTHORIZATION_RESULT_EVIDENCE={correction_directory / OUTPUT_AUTHORIZATION_CORRECTION_RESULT_NAME}")
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if result.status.value == "AUTHORIZED" else 1


def cmd_output_preflight(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    output = path / OUTPUT_PREFLIGHT_NAME
    try:
        from cora.governance.output import (
            OutputPreparationAuthorizationResult,
            OutputPreparationStatus,
        )
        from cora.providers.mn5_slurm.final_readiness import (
            load_effective_output_authorization,
            load_final_specification,
            load_output_request,
            output_preflight,
        )

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        request = load_output_request(path / OUTPUT_REQUEST_NAME)
        authorization_result, correction_directory = load_effective_output_authorization(
            path,
            request,
            specification_id=specification.specification_id,
            specification_hash=specification.canonical_hash or "0" * 64,
            correction_id=args.correction_id,
        )
        if correction_directory is not None:
            output = correction_directory / OUTPUT_AUTHORIZATION_CORRECTION_PREFLIGHT_NAME
        _require_new_governance_artifact(output.parent, output.name)
        config = None
        if args.live:
            from cora.providers.mn5_slurm.models import MN5ProviderConfig
            config = MN5ProviderConfig.from_environment()
        evidence = output_preflight(request, authorization_result_value=authorization_result, config=config, live=args.live)
        write_json_exclusive(output, evidence)
    except Exception as exc:
        print("CORA OUTPUT PREPARATION PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA OUTPUT PREPARATION PREFLIGHT")
    print(f"REQUEST_ID={evidence.request_id}")
    print(f"STATUS={evidence.status.value}")
    print(f"AUTHORIZATION_STATUS={evidence.authorization_status}")
    print(f"REMOTE_OBSERVATION={evidence.remote_observation}")
    print(f"PARENT_MODE_OBSERVED={evidence.parent_mode_observed or 'UNAVAILABLE'}")
    print(f"PARENT_SETGID_OBSERVED={evidence.parent_setgid_observed}")
    print(f"MODE_POLICY={evidence.mode_policy.value}")
    print(f"PERMISSION_NORMALIZATION_AUTHORIZED={evidence.permission_normalization_authorized}")
    print(f"FILESYSTEM_TYPE={evidence.filesystem_type or 'UNAVAILABLE'}")
    print(f"ACL_STATUS={evidence.acl_status}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={output}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if evidence.status.value == "READY" else 1


def cmd_output_prepare(args: argparse.Namespace) -> int:
    """Create the output directory only after explicit output authorization."""

    load_operator_environment()
    path = resolve_run(args.run)
    attempt_dir = path / "output-preparation" / args.attempt_id
    evidence_path = attempt_dir / "preparation-evidence.json"
    if attempt_dir.exists():
        print("CORA OUTPUT DIRECTORY PREPARATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=DUPLICATE_OUTPUT_PREPARATION_ATTEMPT")
        return 1
    try:
        from cora.governance.output import OutputPreparationAuthorizationResult, OutputPreflightEvidence
        from cora.providers.mn5_slurm.final_readiness import (
            assert_canonical_hash,
            execute_output_preparation,
            load_effective_output_authorization,
            load_final_specification,
            load_output_request,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        request = load_output_request(path / OUTPUT_REQUEST_NAME)
        authorization_result, correction_directory = load_effective_output_authorization(
            path,
            request,
            specification_id=specification.specification_id,
            specification_hash=specification.canonical_hash or "0" * 64,
            correction_id=args.correction_id,
        )
        if authorization_result is None:
            raise SystemExit("OUTPUT_PREPARATION_AUTHORIZATION_MISSING")
        preflight_path = (
            correction_directory / OUTPUT_AUTHORIZATION_CORRECTION_PREFLIGHT_NAME
            if correction_directory is not None
            else path / OUTPUT_PREFLIGHT_NAME
        )
        if not preflight_path.is_file():
            raise SystemExit("OUTPUT_PREPARATION_PREFLIGHT_MISSING")
        preflight = OutputPreflightEvidence.model_validate(read_json(preflight_path))
        assert_canonical_hash(preflight)
        if preflight.run_id != request.run_id or preflight.request_id != request.request_id or preflight.request_hash != request.canonical_hash:
            raise SystemExit("OUTPUT_PREPARATION_PREFLIGHT_BINDING_MISMATCH")
        if preflight.authorization_status != authorization_result.status.value:
            raise SystemExit("OUTPUT_PREPARATION_PREFLIGHT_AUTHORIZATION_BINDING_MISMATCH")
        if preflight.status.value != "READY":
            raise SystemExit("OUTPUT_PREPARATION_PREFLIGHT_NOT_READY")
        if authorization_result.status.value != "AUTHORIZED" or request.action not in authorization_result.authorized_actions:
            raise SystemExit("OUTPUT_PREPARATION_AUTHORIZATION_NOT_AUTHORIZED")
        evidence = execute_output_preparation(
            request,
            authorization_result,
            config=MN5ProviderConfig.from_environment(),
            attempt_id=args.attempt_id,
        )
        write_json_exclusive(evidence_path, evidence)
    except Exception as exc:
        print("CORA OUTPUT DIRECTORY PREPARATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA OUTPUT DIRECTORY PREPARATION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"STATUS={evidence.status.value}")
    print(f"AUTHORIZATION_SOURCE={'correction' if correction_directory is not None else 'original'}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"REMOTE_WRITES_PERFORMED={'YES' if evidence.remote_writes_performed else 'NO'}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if evidence.status.value == "SUCCEEDED" else 1


def _output_attempt_path(path: Path, attempt_id: str) -> Path:
    return path / "output-preparation" / attempt_id / "preparation-evidence.json"


def _latest_output_attempt(path: Path):
    from cora.governance.output import OutputPreparationAttemptEvidence

    values = []
    for evidence_path in sorted((path / "output-preparation").glob("*/preparation-evidence.json")):
        value = OutputPreparationAttemptEvidence.model_validate(read_json(evidence_path))
        from cora.providers.mn5_slurm.final_readiness import assert_canonical_hash
        assert_canonical_hash(value)
        values.append(value)
    return max(values, key=lambda item: item.finished_at) if values else None


def _latest_recovery_evidence(path: Path, attempt_id: str | None = None):
    """Load the newest valid recovery evidence, failing closed on bad records."""

    from cora.governance.output import OutputRecoveryEvidence
    from cora.providers.mn5_slurm.final_readiness import assert_canonical_hash

    if attempt_id:
        evidence_path = path / "output-recovery" / attempt_id / "recovery-evidence.json"
        value = OutputRecoveryEvidence.model_validate(read_json(evidence_path))
        assert_canonical_hash(value)
        return value
    values = []
    for evidence_path in sorted((path / "output-recovery").glob("*/recovery-evidence.json")):
        value = OutputRecoveryEvidence.model_validate(read_json(evidence_path))
        assert_canonical_hash(value)
        values.append(value)
    return max(values, key=lambda item: item.finished_at) if values else None


def cmd_output_recovery_request(args: argparse.Namespace) -> int:
    """Create a separate, permission-only recovery request; no remote action."""

    load_operator_environment()
    path = resolve_run(args.run)
    output = path / OUTPUT_RECOVERY_REQUEST_NAME
    _require_new_governance_artifact(path, output.name)
    try:
        from cora.governance.output import OutputPreparationAttemptEvidence
        from cora.providers.mn5_slurm.final_readiness import (
            create_output_recovery_request,
            load_effective_output_authorization,
            load_final_specification,
            load_output_request,
        )

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        output_request = load_output_request(path / OUTPUT_REQUEST_NAME)
        output_authorization, _correction_directory = load_effective_output_authorization(
            path,
            output_request,
            specification_id=specification.specification_id,
            specification_hash=specification.canonical_hash or "0" * 64,
        )
        if output_authorization is None:
            raise SystemExit("OUTPUT_PREPARATION_AUTHORIZATION_MISSING")
        failed_attempt = OutputPreparationAttemptEvidence.model_validate(
            read_json(_output_attempt_path(path, args.failed_attempt_id))
        )
        from cora.providers.mn5_slurm.final_readiness import assert_canonical_hash
        assert_canonical_hash(failed_attempt)
        request = create_output_recovery_request(
            specification,
            output_request,
            failed_attempt,
            output_authorization=output_authorization,
            recovery_request_id=args.request_id,
            expected_owner=args.expected_owner,
            requested_by=args.requested_by,
            reason=args.reason,
        )
        write_json_exclusive(output, request)
    except Exception as exc:
        print("CORA OUTPUT DIRECTORY RECOVERY REQUEST")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA OUTPUT DIRECTORY RECOVERY REQUEST")
    print(f"RECOVERY_REQUEST_ID={request.recovery_request_id}")
    print(f"RECOVERY_REQUEST_HASH={request.canonical_hash}")
    print(f"FAILED_ATTEMPT_ID={request.failed_attempt_id}")
    print(f"OUTPUT_DIRECTORY={request.output_directory}")
    print(f"MODE_TRANSITION={request.expected_current_mode}->{request.requested_mode}")
    print("ACTION_SCOPE=NORMALIZE_OUTPUT_DIRECTORY_MODE")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_output_recovery_authorize(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    auth_path = path / OUTPUT_RECOVERY_AUTHORIZATION_NAME
    result_path = path / OUTPUT_RECOVERY_AUTHORIZATION_RESULT_NAME
    _require_new_governance_artifact(path, auth_path.name)
    _require_new_governance_artifact(path, result_path.name)
    try:
        from cora.core.enums import ApprovalDecision
        from cora.governance.output import OutputRecoveryAuthorization
        from cora.providers.mn5_slurm.final_readiness import (
            load_output_recovery_request,
            validate_output_recovery_authorization,
        )

        request = load_output_recovery_request(path / OUTPUT_RECOVERY_REQUEST_NAME)
        authorization = OutputRecoveryAuthorization(
            recovery_request_id=request.recovery_request_id,
            recovery_request_hash=request.canonical_hash or "0" * 64,
            run_id=request.run_id,
            specification_id=request.specification_id,
            specification_hash=request.specification_hash,
            output_directory=request.output_directory,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            authorized_at=_parse_utc(args.authorized_at) or utcnow(),
            reason=args.reason,
        )
        result = validate_output_recovery_authorization(request, authorization)
        write_json_exclusive(auth_path, authorization)
        write_json_exclusive(result_path, result)
    except Exception as exc:
        print("CORA OUTPUT DIRECTORY RECOVERY AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA OUTPUT DIRECTORY RECOVERY AUTHORIZATION")
    print(f"RECOVERY_REQUEST_ID={request.recovery_request_id}")
    print(f"RECOVERY_REQUEST_HASH={request.canonical_hash}")
    print(f"AUTHORIZATION_STATUS={result.status.value}")
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if result.status.value == "AUTHORIZED" else 1


def cmd_output_recover(args: argparse.Namespace) -> int:
    """Perform the separately authorized chmod-only recovery operation."""

    load_operator_environment()
    path = resolve_run(args.run)
    attempt_dir = path / "output-recovery" / args.attempt_id
    evidence_path = attempt_dir / "recovery-evidence.json"
    if attempt_dir.exists():
        print("CORA OUTPUT DIRECTORY RECOVERY")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=DUPLICATE_OUTPUT_RECOVERY_ATTEMPT")
        return 1
    try:
        from cora.governance.output import OutputRecoveryAuthorizationResult, OutputPreparationAttemptEvidence
        from cora.providers.mn5_slurm.final_readiness import (
            execute_output_recovery,
            load_output_recovery_request,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        request = load_output_recovery_request(path / OUTPUT_RECOVERY_REQUEST_NAME)
        authorization_result = OutputRecoveryAuthorizationResult.model_validate(
            read_json(path / OUTPUT_RECOVERY_AUTHORIZATION_RESULT_NAME)
        )
        failed_attempt = OutputPreparationAttemptEvidence.model_validate(
            read_json(_output_attempt_path(path, request.failed_attempt_id))
        )
        evidence = execute_output_recovery(
            request,
            authorization_result,
            failed_attempt,
            config=MN5ProviderConfig.from_environment(),
            attempt_id=args.attempt_id,
        )
        write_json_exclusive(evidence_path, evidence)
    except Exception as exc:
        print("CORA OUTPUT DIRECTORY RECOVERY")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("KUBERNETES_MUTATIONS=0")
        return 1
    print("CORA OUTPUT DIRECTORY RECOVERY")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"STATUS={evidence.status.value}")
    print(f"MODE_BEFORE={evidence.mode_before or 'UNAVAILABLE'}")
    print(f"MODE_AFTER={evidence.mode_after or 'UNAVAILABLE'}")
    print(f"PARENT_MODE_OBSERVED={evidence.parent_mode_observed or 'UNAVAILABLE'}")
    print(f"PARENT_SETGID_OBSERVED={evidence.parent_setgid_observed}")
    print(f"MODE_POLICY={evidence.mode_policy.value}")
    print(f"NORMALIZATION_COMMAND={' '.join(evidence.normalization_command) or 'NONE'}")
    print(f"ACL_STATUS={evidence.acl_status}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"REMOTE_WRITES_PERFORMED={'YES' if evidence.remote_writes_performed else 'NO'}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("KUBERNETES_MUTATIONS=0")
    return 0 if evidence.status.value == "SUCCEEDED" else 1


def cmd_scheduler_validate(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    output = path / SCHEDULER_VALIDATION_NAME
    _require_new_governance_artifact(path, output.name)
    try:
        from cora.providers.mn5_slurm.final_readiness import load_final_specification, scheduler_test_only, canonical_hash
        from cora.providers.mn5_slurm.final_readiness import SchedulerValidationEvidence

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        script_path = path / FINAL_SLURM_SCRIPT_NAME
        script = script_path.read_text(encoding="utf-8")
        if args.live:
            from cora.providers.mn5_slurm.models import MN5ProviderConfig
            evidence = scheduler_test_only(
                specification,
                script,
                config=MN5ProviderConfig.from_environment(),
                validation_id=args.validation_id,
            )
        else:
            evidence = SchedulerValidationEvidence(
                validation_id=args.validation_id,
                run_id=specification.run_id,
                specification_id=specification.specification_id,
                specification_hash=specification.canonical_hash or "0" * 64,
                script_reference=specification.script_reference,
                script_sha256=sha256_file(script_path),
                command=("sbatch", "--test-only"),
                status="BLOCKED",
                findings=("LIVE_SCHEDULER_VALIDATION_NOT_RUN",),
                validated_at=utcnow(),
            )
            evidence = evidence.model_copy(update={"canonical_hash": canonical_hash(evidence)})
        write_json_exclusive(output, evidence)
    except Exception as exc:
        print("CORA READ-ONLY SLURM VALIDATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        return 1
    print("CORA READ-ONLY SLURM VALIDATION")
    print(f"VALIDATION_ID={evidence.validation_id}")
    print(f"STATUS={evidence.status}")
    print(f"RETURN_CODE={evidence.return_code}")
    print("COMMAND=" + " ".join(evidence.command))
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if evidence.status == "PASS" else 1


def cmd_p0b_scheduler_validate(args: argparse.Namespace) -> int:
    """Run the independent-worker script through read-only sbatch validation."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B READ-ONLY SLURM VALIDATION")
        print(f"RUN_ID={path.name}")
        print("P0B_SCHEDULER_STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        from cora.providers.mn5_slurm.independent_scheduler import (
            run_independent_scheduler_test_only,
            write_independent_scheduler_validation,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        evidence = run_independent_scheduler_test_only(
            path,
            readiness_revision=args.readiness_revision,
            validation_id=args.validation_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_independent_scheduler_validation(path, evidence)
    except Exception as exc:
        print("CORA P0-B READ-ONLY SLURM VALIDATION")
        print(f"RUN_ID={path.name}")
        print("P0B_SCHEDULER_STATUS=BLOCKED")
        print(f"P0B_SCHEDULER_ERROR={type(exc).__name__}:{exc}")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B READ-ONLY SLURM VALIDATION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"READINESS_REVISION={evidence.readiness_revision}")
    print(f"VALIDATION_ID={evidence.validation_id}")
    print(f"STATUS={evidence.status}")
    print(f"RETURN_CODE={evidence.return_code}")
    print("COMMAND=" + " ".join(evidence.command))
    print(f"TARGET_IDENTITY={evidence.target_control_endpoint}")
    print(f"SCRIPT_SHA256={evidence.script_sha256}")
    print("FINDINGS=" + ",".join(evidence.findings) if evidence.findings else "FINDINGS=NONE")
    print(f"EVIDENCE={evidence_path}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("APPLICATION_EXECUTED=NO")
    return 0 if evidence.status == "PASS" else 1


def cmd_p0b_output_request(args: argparse.Namespace) -> int:
    """Create a P0-B output request without contacting MN5."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.independent_output import (
            create_independent_output_request,
            write_independent_output_request,
        )

        request = create_independent_output_request(
            path,
            repo_root=ROOT,
            readiness_revision=args.readiness_revision,
            scheduler_validation_id=args.scheduler_validation_id,
            request_id=args.request_id,
            approved_project_root=args.approved_project_root,
            requested_by=args.requested_by,
            reason=args.reason,
        )
        evidence_path = write_independent_output_request(path, request)
    except Exception as exc:
        print("CORA P0-B OUTPUT PREPARATION REQUEST")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B OUTPUT PREPARATION REQUEST")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"READINESS_REVISION={request.readiness_revision}")
    print(f"SCHEDULER_VALIDATION_ID={request.scheduler_validation_id}")
    print("TARGET_DIRECTORIES=" + ",".join(request.target_directories))
    print(f"EVIDENCE={evidence_path}")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_p0b_output_authorize(args: argparse.Namespace) -> int:
    """Record the separate human decision for P0-B output preparation."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.core.enums import ApprovalDecision
        from cora.governance.output import OutputPreparationStatus
        from cora.providers.mn5_slurm.independent_output import (
            load_independent_output_request,
            write_independent_output_authorization,
        )

        request = load_independent_output_request(path, args.request_id)
        auth_path, result_path, result = write_independent_output_authorization(
            path,
            request,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            reason=args.reason,
        )
    except Exception as exc:
        print("CORA P0-B OUTPUT PREPARATION AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B OUTPUT PREPARATION AUTHORIZATION")
    print(f"RUN_ID={path.name}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"AUTHORIZATION_STATUS={result.status.value}")
    print("AUTHORIZED_ACTIONS=" + ",".join(action.value for action in result.authorized_actions))
    print(f"AUTHORIZATION={auth_path}")
    print(f"AUTHORIZATION_RESULT={result_path}")
    print("SLURM_EXECUTION_AUTHORIZED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if result.status is OutputPreparationStatus.AUTHORIZED else 1


def cmd_p0b_output_preflight(args: argparse.Namespace) -> int:
    """Perform only the bounded remote read-only output preflight."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B OUTPUT PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        from cora.governance.output import OutputPreparationStatus
        from cora.providers.mn5_slurm.independent_output import (
            independent_output_preflight,
            write_independent_json_exclusive,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        evidence = independent_output_preflight(
            path,
            request_id=args.request_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_independent_json_exclusive(
            path / "p0b-output-preparation" / args.request_id / "preflight.json",
            evidence,
        )
    except Exception as exc:
        print("CORA P0-B OUTPUT PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B OUTPUT PREFLIGHT")
    print(f"RUN_ID={path.name}")
    print(f"REQUEST_ID={evidence.request_id}")
    print(f"STATUS={evidence.status.value}")
    print(f"REMOTE_OBSERVATION={evidence.remote_observation}")
    print("TARGET_DIRECTORIES=" + ",".join(evidence.target_directories))
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if evidence.status is OutputPreparationStatus.READY else 1


def cmd_p0b_output_prepare(args: argparse.Namespace) -> int:
    """Prepare only the authorized P0-B output and log directories."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B OUTPUT PREPARATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        from cora.providers.mn5_slurm.independent_output import (
            independent_output_prepare,
            write_independent_json_exclusive,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        evidence = independent_output_prepare(
            path,
            request_id=args.request_id,
            attempt_id=args.attempt_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_independent_json_exclusive(
            path / "p0b-output-preparation" / args.request_id / "attempts" / args.attempt_id / "preparation-evidence.json",
            evidence,
        )
    except Exception as exc:
        print("CORA P0-B OUTPUT PREPARATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=UNKNOWN")
        return 1
    print("CORA P0-B OUTPUT PREPARATION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"STATUS={evidence.status.value}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print(f"REMOTE_WRITES_PERFORMED={'YES' if evidence.remote_writes_performed else 'NO'}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if evidence.status.value == "SUCCEEDED" else 1


def cmd_p0b_output_verify(args: argparse.Namespace) -> int:
    """Verify prepared P0-B directories with read-only remote probes."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA P0-B OUTPUT VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        from cora.providers.mn5_slurm.independent_output import (
            verify_independent_output_preparation,
            write_independent_json_exclusive,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig

        evidence = verify_independent_output_preparation(
            path,
            request_id=args.request_id,
            attempt_id=args.attempt_id,
            verification_id=args.verification_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_independent_json_exclusive(
            path / "p0b-output-preparation" / args.request_id / "attempts" / args.attempt_id / "verification.json",
            evidence,
        )
    except Exception as exc:
        print("CORA P0-B OUTPUT VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B OUTPUT VERIFICATION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"VERIFICATION_ID={evidence.verification_id}")
    print(f"STATUS={evidence.status}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("APPLICATION_EXECUTED=NO")
    return 0 if evidence.status == "PASS" else 1


def cmd_p0b_output_readiness(args: argparse.Namespace) -> int:
    """Reconcile P0-B output and scheduler evidence without remote access."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.independent_output import (
            P0BOutputVerificationEvidence,
            assess_independent_output_readiness,
            write_independent_json_exclusive,
        )

        verification_path = path / "p0b-output-preparation" / args.request_id / "attempts" / args.attempt_id / "verification.json"
        verification = P0BOutputVerificationEvidence.model_validate(read_json(verification_path))
        evidence = assess_independent_output_readiness(
            path,
            readiness_revision=args.readiness_revision,
            request_id=args.request_id,
            verification_id=args.verification_id,
            verification=verification,
        )
        evidence_path = write_independent_json_exclusive(
            path / "p0b-output-preparation" / args.request_id / "readiness" / f"{args.assessment_id}.json",
            evidence,
        )
    except Exception as exc:
        print("CORA P0-B OUTPUT READINESS")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA P0-B OUTPUT READINESS")
    print(f"RUN_ID={evidence.run_id}")
    print(f"ASSESSMENT_ID={evidence.assessment_id}")
    print(f"OUTPUT_DIRECTORY_READINESS={evidence.output_directory_readiness}")
    print(f"SCHEDULER_ELIGIBILITY={evidence.scheduler_eligibility}")
    print(f"EXECUTION_READINESS={evidence.execution_readiness}")
    print("PRESERVED_FINDINGS=" + ",".join(evidence.preserved_findings or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0


def _load_independent_runtime_context(
    path: Path,
    *,
    readiness_revision: str,
    scheduler_validation_id: str,
    output_readiness_path: str | None = None,
):
    """Adapt validated independent-workload evidence to the generic runtime API."""

    from cora.providers.mn5_slurm.independent_readiness import (
        P0BExecutionReadiness,
        assert_execution_readiness_hash,
    )
    from cora.providers.mn5_slurm.independent_scheduler import (
        P0BSchedulerValidationEvidence,
        assert_independent_scheduler_validation_hash,
    )
    from cora.providers.mn5_slurm.dynamic import DynamicWorkerExecutionPlan, dynamic_worker_plan_hash
    from cora.orchestration.dynamic import DynamicAssignmentManifest, dynamic_assignment_manifest_hash
    from cora.providers.mn5_slurm.independent_output import (
        P0BOutputReadinessEvidence,
        assert_independent_output_readiness_hash,
    )
    from cora.providers.mn5_slurm.runtime_validation import RuntimeValidationContext

    revision = f"{int(readiness_revision):03d}"
    readiness = P0BExecutionReadiness.model_validate(read_json(path / f"independent-execution-readiness-{revision}.json"))
    assert_execution_readiness_hash(readiness)
    plan = DynamicWorkerExecutionPlan.model_validate(read_json(path / f"independent-dynamic-plan-{revision}.json"))
    if plan.canonical_hash != dynamic_worker_plan_hash(plan):
        raise CORAValidationError("independent dynamic plan hash mismatch")
    assignment = DynamicAssignmentManifest.model_validate(read_json(path / f"independent-assignment-manifest-{revision}.json"))
    assignment_hash = assignment.canonical_hash or dynamic_assignment_manifest_hash(assignment)
    if assignment_hash != plan.assignment_manifest_sha256:
        raise CORAValidationError("independent assignment manifest hash mismatch")
    scheduler_path = path / ("p0b-scheduler-validation") / f"{scheduler_validation_id}.json"
    scheduler = P0BSchedulerValidationEvidence.model_validate(read_json(scheduler_path))
    assert_independent_scheduler_validation_hash(scheduler)
    if scheduler.status != "PASS" or scheduler.readiness_hash != readiness.canonical_hash or scheduler.dynamic_plan_hash != plan.canonical_hash or scheduler.script_sha256 != readiness.script_sha256:
        raise CORAValidationError("scheduler validation is not bound to the selected independent plan")
    candidates = []
    if output_readiness_path:
        candidates = [Path(output_readiness_path)]
    else:
        candidates = sorted((path / "p0b-output-preparation").glob("*/readiness/*.json"))
    valid_output_readiness = []
    for candidate in candidates:
        value = P0BOutputReadinessEvidence.model_validate(read_json(candidate))
        assert_independent_output_readiness_hash(value)
        if (
            value.run_id == path.name
            and value.base_readiness_revision == revision
            and value.base_readiness_hash == readiness.canonical_hash
            and value.scheduler_validation_hash == scheduler.canonical_hash
            and value.output_directory_readiness == "VERIFIED"
            and value.scheduler_eligibility == "PASS"
        ):
            valid_output_readiness.append(value)
    if len(valid_output_readiness) != 1:
        raise CORAValidationError("exactly one valid output-readiness assessment is required")
    output_readiness = valid_output_readiness[0]
    passport = read_json(path / "06-target-capability-passport.json")
    target = read_json(path / "06-target-validation.json")
    artifact = readiness.artifact_readiness
    source = readiness.source_contract
    return RuntimeValidationContext(
        run_id=path.name,
        workload_family=readiness.candidate_family,
        candidate_id=readiness.candidate_id,
        blueprint_id=readiness.blueprint_id,
        blueprint_hash=readiness.blueprint_hash,
        readiness_revision=revision,
        readiness_id=readiness.readiness_id,
        readiness_hash=readiness.canonical_hash,
        plan_id=plan.plan_id,
        plan_hash=plan.canonical_hash,
        assignment_manifest_hash=assignment_hash,
        scheduler_validation_id=scheduler.validation_id,
        scheduler_validation_hash=scheduler.canonical_hash,
        output_readiness_id=output_readiness.assessment_id,
        output_readiness_hash=output_readiness.canonical_hash,
        source_snapshot_id=source.source_snapshot_id,
        target_passport_id=str(passport.get("passport_id", "")),
        target_id=str(target.get("target_id", "")),
        target_host=str(target.get("control_endpoint", "")),
        target_user=str(target.get("authenticated_user", "")),
        account=plan.account,
        partition=plan.partition,
        qos=plan.qos or "",
        container_runtime_binary=plan.container_runtime_binary or "",
        container_runtime_module=plan.container_runtime_module or "",
        container_reference=plan.container_reference,
        sif_sha256=artifact.sif_sha256,
        dataset_host_path=artifact.dataset_target_path,
        dataset_sha256=artifact.dataset_sha256,
        model_id=artifact.model_id,
        model_revision=artifact.model_revision,
        model_cache_host_path=artifact.model_cache_root,
        model_cache_inventory_sha256=artifact.model_cache_target_inventory_sha256,
        full_output_directory=plan.output_reference,
        full_log_directory=plan.log_reference,
        application_contract=plan.application_contract.model_dump(mode="python"),
        scientific_configuration={
            "model_id": source.model_id,
            "model_revision": source.model_revision,
            "dataset_sha256": source.dataset_sha256,
            "batch_size": source.batch_size,
            "max_new_tokens": source.max_new_tokens,
            "seed": source.seed,
            "threads": source.threads,
        },
        source_artifact_evidence=tuple(artifact.evidence),
    )


def _runtime_dir(path: Path, request_id: str) -> Path:
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", request_id) is None:
        raise CORAValidationError("unsafe runtime request ID")
    return path / "runtime-validation" / request_id


def cmd_runtime_validation_request(args: argparse.Namespace) -> int:
    """Create a generic, run-bound compute-node validation request and script."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.runtime_validation import (
            create_runtime_validation_request,
            finalize_runtime_validation_request,
            render_runtime_validation_script,
            write_runtime_request,
        )

        context = _load_independent_runtime_context(
            path,
            readiness_revision=args.readiness_revision,
            scheduler_validation_id=args.scheduler_validation_id,
            output_readiness_path=args.output_readiness_path,
        )
        request = create_runtime_validation_request(
            context,
            request_id=args.request_id,
            runtime_output_directory=args.runtime_output_directory,
            runtime_log_directory=args.runtime_log_directory,
            walltime=args.walltime,
            requested_by=args.requested_by,
            reason=args.reason,
        )
        script = render_runtime_validation_script(request)
        request = finalize_runtime_validation_request(request, script)
        request_path, script_path = write_runtime_request(path, request, script)
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION REQUEST")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        return 1
    print("CORA COMPUTE-NODE RUNTIME VALIDATION REQUEST")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"RUNTIME_SCRIPT_SHA256={request.runtime_script_sha256}")
    print(f"RUNTIME_OUTPUT_DIRECTORY={request.runtime_output_directory}")
    print(f"RUNTIME_LOG_DIRECTORY={request.runtime_log_directory}")
    print(f"REQUEST={request_path}")
    print(f"SCRIPT={script_path}")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_runtime_validation_authorize(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.core.enums import ApprovalDecision
        from cora.providers.mn5_slurm.runtime_validation import (
            load_runtime_request,
            write_runtime_authorization,
        )

        request = load_runtime_request(path, args.request_id)
        auth_path, result_path, result = write_runtime_authorization(
            path,
            request,
            authorization_id=args.authorization_id,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            reason=args.reason,
        )
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        return 1
    print("CORA COMPUTE-NODE RUNTIME VALIDATION AUTHORIZATION")
    print(f"REQUEST_ID={request.request_id}")
    print(f"AUTHORIZATION_ID={result.authorization_id}")
    print(f"AUTHORIZATION_STATUS={result.status}")
    print(f"AUTHORIZATION={auth_path}")
    print(f"AUTHORIZATION_RESULT={result_path}")
    print("EXECUTION_AUTHORIZATION=UNCHANGED")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if result.status == "AUTHORIZED" else 1


def _runtime_output_evidence_dir(path: Path, runtime_request_id: str, output_request_id: str) -> Path:
    return _runtime_dir(path, runtime_request_id) / "output-preparation" / output_request_id


def cmd_runtime_output_request(args: argparse.Namespace) -> int:
    """Create generic output governance bound to a runtime-validation request."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.runtime_validation import (
            create_runtime_output_preparation_request,
            load_runtime_request,
            write_runtime_output_preparation_request,
        )

        runtime_request = load_runtime_request(path, args.runtime_request_id)
        output_request = create_runtime_output_preparation_request(
            runtime_request,
            request_id=args.output_request_id,
            approved_project_root=args.approved_project_root,
            requested_by=args.requested_by,
            reason=args.reason,
        )
        evidence_path = write_runtime_output_preparation_request(path, runtime_request, output_request)
    except Exception as exc:
        print("CORA RUNTIME OUTPUT PREPARATION REQUEST")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA RUNTIME OUTPUT PREPARATION REQUEST")
    print(f"RUN_ID={runtime_request.run_id}")
    print(f"RUNTIME_REQUEST_ID={runtime_request.request_id}")
    print(f"RUNTIME_REQUEST_HASH={runtime_request.canonical_hash}")
    print(f"OUTPUT_REQUEST_ID={output_request.request_id}")
    print(f"OUTPUT_REQUEST_HASH={output_request.canonical_hash}")
    print("TARGET_DIRECTORIES=" + ",".join(output_request.target_directories))
    print(f"EVIDENCE={evidence_path}")
    print("AUTHORIZATION_STATUS=NOT_REQUESTED")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_AUTHORIZED=NO")
    return 0


def cmd_runtime_output_authorize(args: argparse.Namespace) -> int:
    """Record a separate human decision for runtime smoke directories only."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.core.enums import ApprovalDecision
        from cora.providers.mn5_slurm.runtime_validation import (
            load_runtime_request,
            load_runtime_output_preparation_request,
            write_runtime_output_authorization,
        )

        runtime_request = load_runtime_request(path, args.runtime_request_id)
        output_request = load_runtime_output_preparation_request(path, runtime_request, args.output_request_id)
        auth_path, result_path, result = write_runtime_output_authorization(
            path,
            runtime_request,
            output_request,
            decision=ApprovalDecision(args.decision),
            authorized_by=args.authorized_by,
            reason=args.reason,
        )
    except Exception as exc:
        print("CORA RUNTIME OUTPUT PREPARATION AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA RUNTIME OUTPUT PREPARATION AUTHORIZATION")
    print(f"RUN_ID={runtime_request.run_id}")
    print(f"RUNTIME_REQUEST_ID={runtime_request.request_id}")
    print(f"OUTPUT_REQUEST_ID={output_request.request_id}")
    print(f"AUTHORIZATION_STATUS={result.status.value}")
    print(f"AUTHORIZATION={auth_path}")
    print(f"AUTHORIZATION_RESULT={result_path}")
    print("RUNTIME_JOB_SUBMISSION_AUTHORIZED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if result.status.value == "AUTHORIZED" else 1


def cmd_runtime_output_preflight(args: argparse.Namespace) -> int:
    """Run read-only preflight for the exact runtime smoke directories."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA RUNTIME OUTPUT PREPARATION PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            load_runtime_request,
            runtime_output_preflight,
            write_runtime_json,
        )

        runtime_request = load_runtime_request(path, args.runtime_request_id)
        evidence = runtime_output_preflight(
            path,
            runtime_request,
            args.output_request_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_runtime_json(
            _runtime_output_evidence_dir(path, runtime_request.request_id, args.output_request_id) / "preflight.json",
            evidence,
        )
    except Exception as exc:
        print("CORA RUNTIME OUTPUT PREPARATION PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA RUNTIME OUTPUT PREPARATION PREFLIGHT")
    print(f"RUN_ID={runtime_request.run_id}")
    print(f"OUTPUT_REQUEST_ID={args.output_request_id}")
    print(f"STATUS={evidence.status.value}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if evidence.status.value == "READY" else 1


def cmd_runtime_output_prepare(args: argparse.Namespace) -> int:
    """Create only the explicitly authorized runtime smoke directories."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA RUNTIME OUTPUT PREPARATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            load_runtime_request,
            runtime_output_prepare,
            write_runtime_json,
        )

        runtime_request = load_runtime_request(path, args.runtime_request_id)
        evidence = runtime_output_prepare(
            path,
            runtime_request,
            args.output_request_id,
            attempt_id=args.attempt_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_runtime_json(
            _runtime_output_evidence_dir(path, runtime_request.request_id, args.output_request_id) / "attempts" / args.attempt_id / "preparation-evidence.json",
            evidence,
        )
    except Exception as exc:
        print("CORA RUNTIME OUTPUT PREPARATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=UNKNOWN")
        return 1
    print("CORA RUNTIME OUTPUT PREPARATION")
    print(f"RUN_ID={runtime_request.run_id}")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"STATUS={evidence.status.value}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print(f"REMOTE_WRITES_PERFORMED={'YES' if evidence.remote_writes_performed else 'NO'}")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if evidence.status.value == "SUCCEEDED" else 1


def cmd_runtime_output_verify(args: argparse.Namespace) -> int:
    """Independently verify prepared runtime directories read-only."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA RUNTIME OUTPUT VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            RuntimeValidationError,
            load_runtime_request,
            runtime_output_verify,
            runtime_output_verification_path,
            write_runtime_json,
        )

        runtime_request = load_runtime_request(path, args.runtime_request_id)
        verification_path = runtime_output_verification_path(
            path,
            runtime_request.request_id,
            args.output_request_id,
            args.verification_id,
        )
        if verification_path.exists() or verification_path.is_symlink():
            if args.verification_id is None:
                raise RuntimeValidationError(
                    "runtime output verification already exists; supply --verification-id for an append-only revision"
                )
            raise RuntimeValidationError("runtime output verification revision already exists")
        evidence = runtime_output_verify(
            path,
            runtime_request,
            args.output_request_id,
            attempt_id=args.attempt_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_runtime_json(
            verification_path,
            evidence,
        )
    except Exception as exc:
        print("CORA RUNTIME OUTPUT VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA RUNTIME OUTPUT VERIFICATION")
    print(f"RUN_ID={runtime_request.run_id}")
    print(f"OUTPUT_REQUEST_ID={args.output_request_id}")
    print(f"STATUS={evidence.status.value}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if evidence.status.value == "READY" else 1


def cmd_runtime_validation_preflight(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            load_runtime_request,
            runtime_preflight,
            write_runtime_json,
        )

        request = load_runtime_request(path, args.request_id)
        evidence = runtime_preflight(
            path,
            request,
            output_request_id=args.output_request_id,
            output_verification_id=args.output_verification_id,
            config=MN5ProviderConfig.from_environment(),
        )
        evidence_path = write_runtime_json(_runtime_dir(path, request.request_id) / "preflight.json", evidence)
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION PREFLIGHT")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA COMPUTE-NODE RUNTIME VALIDATION PREFLIGHT")
    print(f"STATUS={evidence.status}")
    print("FAILURES=" + ",".join(evidence.failures or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if evidence.status == "PASS" else 1


def cmd_runtime_validation_submit(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION SUBMISSION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            RuntimeValidationPreflightEvidence,
            load_runtime_request,
            submit_runtime_validation,
            write_runtime_json,
        )

        request = load_runtime_request(path, args.request_id)
        preflight = RuntimeValidationPreflightEvidence.model_validate(read_json(_runtime_dir(path, request.request_id) / "preflight.json"))
        if preflight.status != "PASS" or preflight.request_hash != request.canonical_hash:
            raise CORAValidationError("runtime preflight is not a valid PASS for this request")
        output_path = _runtime_dir(path, request.request_id) / "submission.json"
        if output_path.exists():
            raise CORAValidationError("duplicate runtime submission is refused")
        evidence = submit_runtime_validation(
            path,
            request,
            config=MN5ProviderConfig.from_environment(),
            attempt_id=args.attempt_id,
        )
        evidence_path = write_runtime_json(output_path, evidence)
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION SUBMISSION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SUBMISSION_OUTCOME=NOT_INVOKED")
        return 1
    print("CORA COMPUTE-NODE RUNTIME VALIDATION SUBMISSION")
    print(f"STATUS={evidence.status}")
    print(f"JOB_ID={evidence.job_id or 'UNKNOWN'}")
    print(f"EVIDENCE={evidence_path}")
    print(f"SUBMISSION_ATTEMPTS={evidence.submission_attempts}")
    print("REMOTE_MUTATION_PERFORMED=YES")
    return 0 if evidence.status == "SUBMITTED" else 1


def cmd_runtime_validation_reconcile(args: argparse.Namespace) -> int:
    """Reconcile one UNKNOWN submit using read-only scheduler/artifact evidence."""

    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION SUBMISSION RECONCILIATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.execution import MN5ExecutionActions
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            load_runtime_request,
            reconcile_runtime_submission,
            write_runtime_submission_reconciliation,
        )

        request = load_runtime_request(path, args.request_id)
        config = MN5ProviderConfig.from_environment()
        reconciliation, recovered = reconcile_runtime_submission(
            path,
            request,
            reconciliation_id=args.reconciliation_id,
            recovered_job_id=args.job_id,
            actions=MN5ExecutionActions(config),
            target_timezone=args.target_timezone or config.timezone,
        )
        reconciliation_path, recovered_path = write_runtime_submission_reconciliation(path, reconciliation, recovered)
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION SUBMISSION RECONCILIATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        return 1
    print("CORA COMPUTE-NODE RUNTIME VALIDATION SUBMISSION RECONCILIATION")
    print(f"RUN_ID={reconciliation.run_id}")
    print(f"RECONCILIATION_ID={reconciliation.reconciliation_id}")
    print(f"STATUS={reconciliation.status}")
    print(f"JOB_ID={reconciliation.recovered_job_id or 'UNKNOWN'}")
    print(f"EVIDENCE={reconciliation_path}")
    print(f"RECONCILED_SUBMISSION={recovered_path or 'NONE'}")
    print("ORIGINAL_SUBMISSION_MODIFIED=NO")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if reconciliation.status == "RECONCILED" else 1


def cmd_runtime_validation_status(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION STATUS")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.execution import MN5ExecutionActions
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            RuntimeValidationSubmissionEvidence,
            load_runtime_request,
            observe_runtime_validation,
            runtime_reconciled_submission_path,
            write_runtime_json,
        )

        request = load_runtime_request(path, args.request_id)
        submission_path = (
            runtime_reconciled_submission_path(path, request.request_id, args.reconciliation_id)
            if getattr(args, "reconciliation_id", None)
            else _runtime_dir(path, request.request_id) / "submission.json"
        )
        submission = RuntimeValidationSubmissionEvidence.model_validate(read_json(submission_path))
        evidence = observe_runtime_validation(
            request,
            submission,
            actions=MN5ExecutionActions(MN5ProviderConfig.from_environment()),
            status_id=args.status_id,
        )
        evidence_path = write_runtime_json(_runtime_dir(path, request.request_id) / f"{args.status_id}.json", evidence)
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION STATUS")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        return 1
    print("CORA COMPUTE-NODE RUNTIME VALIDATION STATUS")
    print(f"JOB_ID={evidence.job_id}")
    print(f"SCHEDULER_STATE={evidence.scheduler_state}")
    print(f"EXIT_CODE={evidence.exit_code or 'UNKNOWN'}")
    print(f"EVIDENCE={evidence_path}")
    return 0


def cmd_runtime_validation_verify(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    if not args.live:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print("BLOCKERS=LIVE_FLAG_REQUIRED")
        return 1
    try:
        from cora.providers.mn5_slurm.execution import MN5ExecutionActions
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.providers.mn5_slurm.runtime_validation import (
            RuntimeValidationAuthorizationResult,
            RuntimeValidationStatusEvidence,
            RuntimeValidationSubmissionEvidence,
            load_runtime_request,
            runtime_reconciled_submission_path,
            verify_runtime_validation,
            write_runtime_json,
        )

        request = load_runtime_request(path, args.request_id)
        directory = _runtime_dir(path, request.request_id)
        authorization = RuntimeValidationAuthorizationResult.model_validate(read_json(directory / "authorization-result.json"))
        submission_path = (
            runtime_reconciled_submission_path(path, request.request_id, args.reconciliation_id)
            if getattr(args, "reconciliation_id", None)
            else directory / "submission.json"
        )
        submission = RuntimeValidationSubmissionEvidence.model_validate(read_json(submission_path))
        status = RuntimeValidationStatusEvidence.model_validate(read_json(directory / f"{args.status_id}.json"))
        evidence = verify_runtime_validation(
            request,
            authorization,
            submission,
            status,
            actions=MN5ExecutionActions(MN5ProviderConfig.from_environment()),
            verification_id=args.verification_id,
        )
        evidence_path = write_runtime_json(directory / f"{args.verification_id}.json", evidence)
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME VALIDATION VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA COMPUTE-NODE RUNTIME VALIDATION VERIFICATION")
    print(f"STATUS={evidence.overall_status}")
    print(f"COMPUTE_NODE_COMPATIBILITY={evidence.compute_node_compatibility_status}")
    print(f"OFFLINE_MODEL_LOADING={evidence.offline_model_loading_status}")
    print(f"EVIDENCE={evidence_path}")
    print("EXECUTION_AUTHORIZATION=UNCHANGED")
    return 0 if evidence.overall_status == "PASS" else 1


def cmd_runtime_validation_readiness(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.independent_readiness import P0BExecutionReadiness
        from cora.providers.mn5_slurm.runtime_validation import (
            RuntimeValidationEvidence,
            reconcile_runtime_readiness,
            write_runtime_json,
        )

        base = P0BExecutionReadiness.model_validate(read_json(path / f"independent-execution-readiness-{int(args.readiness_revision):03d}.json"))
        runtime = RuntimeValidationEvidence.model_validate(read_json(_runtime_dir(path, args.request_id) / f"{args.verification_id}.json"))
        evidence = reconcile_runtime_readiness(
            base,
            runtime,
            reconciliation_id=args.reconciliation_id,
            base_readiness_revision=f"{int(args.readiness_revision):03d}",
        )
        evidence_path = write_runtime_json(_runtime_dir(path, args.request_id) / f"{args.reconciliation_id}.json", evidence)
    except Exception as exc:
        print("CORA COMPUTE-NODE RUNTIME READINESS RECONCILIATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        return 1
    print("CORA COMPUTE-NODE RUNTIME READINESS RECONCILIATION")
    print(f"STATUS={evidence.execution_readiness}")
    print("CLEARED_FINDINGS=" + ",".join(evidence.cleared_findings or ("NONE",)))
    print("PRESERVED_FINDINGS=" + ",".join(evidence.preserved_findings or ("NONE",)))
    print(f"EVIDENCE={evidence_path}")
    print("EXECUTION_AUTHORIZATION=UNCHANGED")
    return 0


def cmd_final_readiness(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.governance.output import (
            OutputPreflightEvidence,
            OutputRecoveryAuthorizationResult,
            OutputRecoveryEvidence,
        )
        from cora.providers.mn5_slurm.final_readiness import (
            assess_final_readiness,
            load_final_specification,
            load_effective_output_authorization,
            load_output_recovery_request,
            load_output_request,
            select_latest_scheduler_validation,
            append_final_readiness,
            assert_canonical_hash,
        )
        from cora.governance.output import OutputPreparationAttemptEvidence

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        output_evidence = None
        output_path = path / OUTPUT_PREFLIGHT_NAME
        output_request = load_output_request(path / OUTPUT_REQUEST_NAME) if (path / OUTPUT_REQUEST_NAME).is_file() else None
        output_authorization = None
        correction_directory = None
        if output_request is not None:
            output_authorization, correction_directory = load_effective_output_authorization(
                path,
                output_request,
                specification_id=specification.specification_id,
                specification_hash=specification.canonical_hash or "0" * 64,
                correction_id=args.correction_id,
            )
            if correction_directory is not None:
                output_path = correction_directory / OUTPUT_AUTHORIZATION_CORRECTION_PREFLIGHT_NAME
        if output_path.is_file():
            output_evidence = OutputPreflightEvidence.model_validate(read_json(output_path))
            assert_canonical_hash(output_evidence)
            if output_request is not None:
                if output_evidence.run_id != output_request.run_id or output_evidence.request_id != output_request.request_id or output_evidence.request_hash != output_request.canonical_hash:
                    raise SystemExit("OUTPUT_PREPARATION_PREFLIGHT_BINDING_MISMATCH")
                if output_authorization is not None and output_evidence.authorization_status != output_authorization.status.value:
                    raise SystemExit("OUTPUT_PREPARATION_PREFLIGHT_AUTHORIZATION_BINDING_MISMATCH")
        scheduler_selection = select_latest_scheduler_validation(path, specification=specification)
        scheduler_evidence = scheduler_selection[1] if scheduler_selection else None
        output_attempt = None
        if args.output_attempt_id:
            attempt_path = _output_attempt_path(path, args.output_attempt_id)
            output_attempt = OutputPreparationAttemptEvidence.model_validate(read_json(attempt_path))
            assert_canonical_hash(output_attempt)
        else:
            output_attempt = _latest_output_attempt(path)
        recovery_request = None
        recovery_authorization = None
        recovery_evidence = None
        recovery_request_path = path / OUTPUT_RECOVERY_REQUEST_NAME
        if recovery_request_path.is_file():
            recovery_request = load_output_recovery_request(recovery_request_path)
            recovery_authorization_path = path / OUTPUT_RECOVERY_AUTHORIZATION_RESULT_NAME
            if recovery_authorization_path.is_file():
                recovery_authorization = OutputRecoveryAuthorizationResult.model_validate(read_json(recovery_authorization_path))
            recovery_evidence = _latest_recovery_evidence(path, args.recovery_attempt_id)
        script = (path / FINAL_SLURM_SCRIPT_NAME).read_text(encoding="utf-8")

        def build_readiness(revision: int):
            return assess_final_readiness(
                specification,
                script=script,
                output_evidence=output_evidence,
                output_attempt=output_attempt,
                scheduler_evidence=scheduler_evidence,
                output_request=output_request,
                output_authorization=output_authorization,
                recovery_request=recovery_request,
                recovery_authorization=recovery_authorization,
                recovery_evidence=recovery_evidence,
                revision=revision,
            )

        output, readiness = append_final_readiness(path, build_readiness)
    except Exception as exc:
        print("CORA FINAL EXECUTION READINESS")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SLURM_SUBMISSION_ATTEMPTS=0")
        return 1
    print("CORA FINAL EXECUTION READINESS")
    print(f"READINESS_ID={readiness.readiness_id}")
    print(f"READINESS_PATH={output}")
    print(f"READINESS_HASH={readiness.canonical_hash}")
    print(f"EXECUTION_READINESS={readiness.execution_readiness}")
    print(f"ARTIFACT_READINESS={readiness.artifact_readiness}")
    print(f"OUTPUT_DIRECTORY_READINESS={readiness.output_directory_readiness}")
    print(f"SCHEDULER_ELIGIBILITY={readiness.scheduler_eligibility}")
    print("FINDINGS=" + ",".join(item.code for item in readiness.findings))
    print("EXECUTION_AUTHORIZATION=NOT_AUTHORIZED")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_final_readiness_inspect(args: argparse.Namespace) -> int:
    """Inspect the latest valid readiness revision bound to the final specification."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.final_readiness import (
            load_final_specification,
            select_latest_final_readiness,
        )

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        readiness_path, readiness = select_latest_final_readiness(path, specification=specification)
    except Exception as exc:
        print("CORA FINAL EXECUTION READINESS INSPECTION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=INVALID:{type(exc).__name__}:{exc}")
        return 1
    print("CORA FINAL EXECUTION READINESS INSPECTION")
    print(f"RUN_ID={readiness.run_id}")
    print(f"READINESS_PATH={readiness_path}")
    print(f"READINESS_ID={readiness.readiness_id}")
    print(f"READINESS_HASH={readiness.canonical_hash}")
    print(f"EXECUTION_READINESS={readiness.execution_readiness}")
    print(f"OUTPUT_DIRECTORY_READINESS={readiness.output_directory_readiness}")
    print(f"SCHEDULER_ELIGIBILITY={readiness.scheduler_eligibility}")
    print("FINDINGS=" + ",".join(item.code for item in readiness.findings))
    print("SUBMISSION_PERFORMED=NO")
    return 0


def cmd_final_approval_inspect(args: argparse.Namespace) -> int:
    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.final_readiness import (
            ExecutionApprovalPacket,
            assert_canonical_hash,
            load_final_specification,
            select_latest_final_readiness,
        )
        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        packet = ExecutionApprovalPacket.model_validate(read_json(path / FINAL_APPROVAL_PACKET_NAME))
        assert_canonical_hash(packet)
        readiness_path, readiness = select_latest_final_readiness(path, specification=specification)
        if packet.specification_id != readiness.specification_id or packet.specification_hash != readiness.specification_hash:
            raise ValueError("approval packet and latest readiness bind to different specifications")
    except Exception as exc:
        print("CORA EXECUTION APPROVAL PACKET")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=INVALID:{type(exc).__name__}:{exc}")
        return 1
    print("CORA EXECUTION APPROVAL PACKET")
    print(f"PACKET_ID={packet.packet_id}")
    print(f"SPECIFICATION_ID={packet.specification_id}")
    print(f"SPECIFICATION_HASH={packet.specification_hash}")
    print(f"SCRIPT_SHA256={packet.script_sha256}")
    print(f"READINESS_PATH={readiness_path}")
    print(f"READINESS_ID={readiness.readiness_id}")
    print(f"READINESS_HASH={readiness.canonical_hash}")
    print(f"EXECUTION_AUTHORIZATION={packet.execution_authorization_status}")
    print("SUBMISSION_PERFORMED=NO")
    return 0


def _load_execution_context(path: Path):
    """Load one exact, current execution context for governance consumers."""

    from cora.providers.mn5_slurm.execution_governance import (
        authorization_paths_for_request,
        load_execution_approval_request,
        load_execution_authorization,
        load_execution_authorization_result,
        load_effective_execution_authorization,
        latest_execution_approval_request,
    )
    from cora.providers.mn5_slurm.final_readiness import (
        load_final_readiness,
        load_final_specification,
        readiness_revision_from_path,
        select_latest_final_readiness,
    )

    specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
    readiness_path, readiness = select_latest_final_readiness(path, specification=specification)
    packet = __import__(
        "cora.providers.mn5_slurm.final_readiness",
        fromlist=["ExecutionApprovalPacket"],
    ).ExecutionApprovalPacket.model_validate(read_json(path / FINAL_APPROVAL_PACKET_NAME))
    __import__(
        "cora.providers.mn5_slurm.final_readiness",
        fromlist=["assert_canonical_hash"],
    ).assert_canonical_hash(packet)
    request_path, request = latest_execution_approval_request(path)
    if request.readiness_revision != readiness_revision_from_path(readiness_path):
        raise SystemExit("EXECUTION_APPROVAL_REQUEST_READINESS_IS_STALE")
    if request.readiness_id != readiness.readiness_id or request.readiness_hash != readiness.canonical_hash:
        raise SystemExit("EXECUTION_APPROVAL_REQUEST_READINESS_BINDING_MISMATCH")
    if request.specification_id != specification.specification_id or request.specification_hash != specification.canonical_hash:
        raise SystemExit("EXECUTION_APPROVAL_REQUEST_SPECIFICATION_BINDING_MISMATCH")
    authorization, authorization_result, _correction_directory = load_effective_execution_authorization(
        path,
        request_path,
        specification,
        readiness,
        request,
        script=(path / FINAL_SLURM_SCRIPT_NAME).read_text(encoding="utf-8"),
    )
    return specification, readiness, packet, request, authorization, authorization_result


def cmd_execution_approval_request(args: argparse.Namespace) -> int:
    """Create a review-only final execution approval request."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.execution_governance import (
            build_execution_approval_request,
            next_approval_request_path,
        )
        from cora.providers.mn5_slurm.final_readiness import (
            ExecutionApprovalPacket,
            load_final_readiness,
            load_final_specification,
            readiness_revision_from_path,
            select_latest_final_readiness,
        )

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        readiness_path, readiness = select_latest_final_readiness(path, specification=specification)
        packet = ExecutionApprovalPacket.model_validate(read_json(path / FINAL_APPROVAL_PACKET_NAME))
        from cora.providers.mn5_slurm.final_readiness import assert_canonical_hash
        assert_canonical_hash(packet)
        _revision, output = next_approval_request_path(path)
        request = build_execution_approval_request(
            specification,
            readiness,
            packet,
            (path / FINAL_SLURM_SCRIPT_NAME).read_text(encoding="utf-8"),
            readiness_revision=readiness_revision_from_path(readiness_path),
            request_id=args.request_id,
            requested_by=args.requested_by,
            reason=args.reason,
        )
        write_json_exclusive(output, request)
    except Exception as exc:
        print("CORA EXECUTION APPROVAL REQUEST")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("SUBMISSION_PERFORMED=NO")
        return 1
    print("CORA EXECUTION APPROVAL REQUEST")
    print(f"RUN_ID={request.run_id}")
    print(f"REQUEST_PATH={output}")
    print(f"REQUEST_ID={request.request_id}")
    print(f"REQUEST_HASH={request.canonical_hash}")
    print(f"READINESS_ID={request.readiness_id}")
    print(f"READINESS_HASH={request.readiness_hash}")
    print(f"READINESS_STATUS={request.readiness_status}")
    print(f"AUTHORIZATION_ELIGIBILITY={request.authorization_eligibility}")
    print("ACKNOWLEDGEMENT_REQUIRED=" + ",".join(request.acknowledgement_required or ("NONE",)))
    print("FINDINGS=" + ",".join(request.readiness_findings or ("NONE",)))
    print("HUMAN_DECISION_REQUIRED=YES")
    print("SUBMISSION_PERFORMED=NO")
    return 0


def cmd_execution_authorization_correction_inspect(args: argparse.Namespace) -> int:
    """Display the exact blocked execution authorization eligible for correction."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.execution_governance import (
            authorization_paths_for_request,
            latest_execution_approval_request,
            load_execution_authorization,
            load_execution_authorization_result,
        )
        from cora.providers.mn5_slurm.final_readiness import (
            load_final_specification,
            readiness_revision_from_path,
            select_latest_final_readiness,
        )

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        readiness_path, readiness = select_latest_final_readiness(path, specification=specification)
        request_path, request = latest_execution_approval_request(path)
        if request.request_id != args.request_id:
            raise SystemExit("EXECUTION_APPROVAL_REQUEST_ID_MISMATCH")
        if request.run_id != path.name:
            raise SystemExit("EXECUTION_APPROVAL_REQUEST_RUN_ID_MISMATCH")
        if request.readiness_revision != readiness_revision_from_path(readiness_path):
            raise SystemExit("EXECUTION_APPROVAL_REQUEST_READINESS_IS_STALE")
        authorization_path, result_path = authorization_paths_for_request(request_path)
        authorization = load_execution_authorization(authorization_path)
        result = load_execution_authorization_result(result_path)
        print("CORA EXECUTION AUTHORIZATION CORRECTION REVIEW")
        print(f"RUN_ID={path.name}")
        print(f"REQUEST_ID={request.request_id}")
        print(f"REQUEST_HASH={request.canonical_hash}")
        print(f"SPECIFICATION_ID={specification.specification_id}")
        print(f"SPECIFICATION_HASH={specification.canonical_hash}")
        print(f"READINESS_ID={readiness.readiness_id}")
        print(f"READINESS_HASH={readiness.canonical_hash}")
        print(f"SCRIPT_SHA256={specification.rendered_script_sha256}")
        print(f"TARGET_SIF_PATH={specification.artifact_binding.target_sif_path}")
        print(f"TARGET_SIF_SHA256={specification.artifact_binding.target_sif_sha256}")
        print(f"ORIGINAL_AUTHORIZATION_ID={authorization.authorization_id}")
        print(f"ORIGINAL_AUTHORIZATION_HASH={authorization.canonical_hash}")
        print(f"ORIGINAL_AUTHORIZATION_RESULT_HASH={result.canonical_hash}")
        print(f"ORIGINAL_STATUS={result.status}")
        print(f"AUTHORIZATION_ELIGIBILITY={request.authorization_eligibility}")
        print("REQUIRED_RUNTIME_RISKS=" + ",".join(request.acknowledgement_required or ("NONE",)))
        print("CORRECTION_ELIGIBLE=" + ("YES" if result.status == "BLOCKED" and request.authorization_eligibility == "ELIGIBLE_WITH_RUNTIME_GUARDS" else "NO"))
        print("SUBMISSION_PERFORMED=NO")
    except Exception as exc:
        print("CORA EXECUTION AUTHORIZATION CORRECTION REVIEW")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SUBMISSION_PERFORMED=NO")
        return 1
    return 0 if result.status == "BLOCKED" and request.authorization_eligibility == "ELIGIBLE_WITH_RUNTIME_GUARDS" else 1


def cmd_execution_authorize_correction(args: argparse.Namespace) -> int:
    """Record and independently evaluate one human-approved correction."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.execution_governance import (
            EXECUTION_AUTHORIZATION_CORRECTIONS_DIRNAME,
            EXECUTION_AUTHORIZATION_CORRECTION_AUTH_NAME,
            EXECUTION_AUTHORIZATION_CORRECTION_RESULT_NAME,
            ExecutionAuthorizationCorrection,
            authorization_paths_for_request,
            build_execution_authorization,
            execution_authorization_correction_directory,
            execution_authorization_correction_hash,
            evaluate_execution_authorization_correction,
            latest_execution_approval_request,
            load_execution_authorization,
            load_execution_authorization_result,
            submission_evidence_history,
        )
        from cora.providers.mn5_slurm.final_readiness import (
            load_final_specification,
            readiness_revision_from_path,
            select_latest_final_readiness,
        )

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        readiness_path, readiness = select_latest_final_readiness(path, specification=specification)
        request_path, request = latest_execution_approval_request(path)
        if request.request_id != args.request_id:
            raise SystemExit("EXECUTION_APPROVAL_REQUEST_ID_MISMATCH")
        if request.run_id != path.name:
            raise SystemExit("EXECUTION_APPROVAL_REQUEST_RUN_ID_MISMATCH")
        if request.readiness_revision != readiness_revision_from_path(readiness_path):
            raise SystemExit("EXECUTION_APPROVAL_REQUEST_READINESS_IS_STALE")
        authorization_path, result_path = authorization_paths_for_request(request_path)
        original_authorization = load_execution_authorization(authorization_path)
        original_result = load_execution_authorization_result(result_path)
        correction_root = path / EXECUTION_AUTHORIZATION_CORRECTIONS_DIRNAME
        if correction_root.exists() and (correction_root.is_symlink() or any(correction_root.iterdir())):
            raise SystemExit("EXECUTION_AUTHORIZATION_CORRECTION_ALREADY_EXISTS")
        correction_directory = execution_authorization_correction_directory(path, args.correction_id)
        if correction_directory.exists():
            raise SystemExit(f"GOVERNANCE_ARTIFACT_ALREADY_EXISTS={correction_directory}")
        authorization = build_execution_authorization(
            request,
            decision=args.decision,
            authorized_by=args.authorized_by,
            reason=args.reason,
            authorization_id=args.authorization_id,
            acknowledged_runtime_risks=tuple(args.acknowledge_risk or ()),
            authorized_at=_parse_utc(args.authorized_at) or utcnow(),
        )
        correction = ExecutionAuthorizationCorrection(
            correction_id=args.correction_id,
            original_authorization_hash=original_authorization.canonical_hash or "0" * 64,
            original_authorization_result_hash=original_result.canonical_hash or "0" * 64,
            reviewed_by=args.reviewed_by,
            reviewed_at=_parse_utc(args.reviewed_at) or utcnow(),
            authorization=authorization,
        )
        correction = correction.model_copy(update={"canonical_hash": execution_authorization_correction_hash(correction)})
        submission_history = submission_evidence_history(path)
        result = evaluate_execution_authorization_correction(
            specification,
            readiness,
            request,
            original_authorization,
            original_result,
            correction,
            script=(path / FINAL_SLURM_SCRIPT_NAME).read_text(encoding="utf-8"),
            existing_submissions=submission_history,
        )
        write_json_exclusive(correction_directory / EXECUTION_AUTHORIZATION_CORRECTION_AUTH_NAME, correction)
        write_json_exclusive(correction_directory / EXECUTION_AUTHORIZATION_CORRECTION_RESULT_NAME, result)
    except Exception as exc:
        print("CORA EXECUTION AUTHORIZATION CORRECTION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED")
        print(f"BLOCKERS={type(exc).__name__}:{exc}")
        print("SUBMISSION_PERFORMED=NO")
        return 1
    print("CORA EXECUTION AUTHORIZATION CORRECTION")
    print(f"RUN_ID={path.name}")
    print(f"CORRECTION_ID={correction.correction_id}")
    print(f"CORRECTION_HASH={correction.canonical_hash}")
    print(f"CORRECTION_RESULT_HASH={result.canonical_hash}")
    print(f"AUTHORIZATION_ID={correction.authorization.authorization_id}")
    print(f"STATUS={result.authorization_result.status}")
    print(f"ELIGIBILITY_STATUS={result.authorization_result.eligibility_status}")
    print("ACKNOWLEDGED_RUNTIME_RISKS=" + ",".join(result.authorization_result.acknowledged_runtime_risks or ("NONE",)))
    print("REASONS=" + ",".join(result.authorization_result.reasons or ("NONE",)))
    print(f"AUTHORIZATION_EVIDENCE={correction_directory / EXECUTION_AUTHORIZATION_CORRECTION_AUTH_NAME}")
    print(f"AUTHORIZATION_RESULT_EVIDENCE={correction_directory / EXECUTION_AUTHORIZATION_CORRECTION_RESULT_NAME}")
    print("SUBMISSION_PERFORMED=NO")
    return 0 if result.authorization_result.status == "AUTHORIZED" else 1


def cmd_execution_authorize(args: argparse.Namespace) -> int:
    """Record an explicit human decision after static gates and risk review."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.execution_governance import (
            authorization_paths_for_request,
            build_execution_authorization,
            evaluate_execution_authorization,
            latest_execution_approval_request,
        )
        from cora.providers.mn5_slurm.final_readiness import (
            load_final_readiness,
            load_final_specification,
            readiness_revision_from_path,
            select_latest_final_readiness,
        )

        specification = load_final_specification(path / FINAL_EXECUTION_SPECIFICATION_NAME)
        readiness_path, readiness = select_latest_final_readiness(path, specification=specification)
        request_path, request = latest_execution_approval_request(path)
        auth_path, result_path = authorization_paths_for_request(request_path)
        _require_new_governance_artifact(path, auth_path.name)
        _require_new_governance_artifact(path, result_path.name)
        if request.readiness_revision != readiness_revision_from_path(readiness_path):
            raise SystemExit("EXECUTION_APPROVAL_REQUEST_READINESS_IS_STALE")
        authorization = build_execution_authorization(
            request,
            decision=args.decision,
            authorized_by=args.authorized_by,
            reason=args.reason,
            authorization_id=args.authorization_id,
            acknowledged_runtime_risks=tuple(args.acknowledge_risk or ()),
            authorized_at=_parse_utc(args.authorized_at) or utcnow(),
        )
        result = evaluate_execution_authorization(
            specification,
            readiness,
            request,
            authorization,
            script=(path / FINAL_SLURM_SCRIPT_NAME).read_text(encoding="utf-8"),
        )
        write_json_exclusive(auth_path, authorization)
        write_json_exclusive(result_path, result)
    except Exception as exc:
        print("CORA EXECUTION AUTHORIZATION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("SUBMISSION_PERFORMED=NO")
        return 1
    print("CORA EXECUTION AUTHORIZATION")
    print(f"AUTHORIZATION_PATH={auth_path}")
    print(f"AUTHORIZATION_RESULT_PATH={result_path}")
    print(f"AUTHORIZATION_ID={authorization.authorization_id}")
    print(f"DECISION={authorization.decision}")
    print(f"STATUS={result.status}")
    print(f"ELIGIBILITY_STATUS={result.eligibility_status}")
    print("ACKNOWLEDGED_RUNTIME_RISKS=" + ",".join(result.acknowledged_runtime_risks or ("NONE",)))
    print("REASONS=" + ",".join(result.reasons or ("NONE",)))
    print("SUBMISSION_PERFORMED=NO")
    return 0 if result.status == "AUTHORIZED" else 1


def cmd_execution_submit(args: argparse.Namespace) -> int:
    """Submit exactly the approved script once, after all gates re-evaluate."""

    load_operator_environment()
    path = resolve_run(args.run)
    attempt_dir = path / "execution-submission" / args.attempt_id
    evidence_path = attempt_dir / "submission-evidence.json"
    if attempt_dir.exists():
        print("CORA EXECUTION SUBMISSION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED:DUPLICATE_SUBMISSION_ATTEMPT")
        return 1
    try:
        from cora.providers.mn5_slurm.execution_governance import (
            submission_evidence_allows_new_attempt,
            submission_evidence_history,
            submit_authorized_execution,
        )
        submission_history = submission_evidence_history(path)
        if any(not submission_evidence_allows_new_attempt(item) for item in submission_history):
            raise SystemExit("EXISTING_SUBMISSION_EVIDENCE_REQUIRES_RECONCILIATION")
        specification, readiness, _packet, request, authorization, authorization_result = _load_execution_context(path)
        if authorization_result.status != "AUTHORIZED":
            raise SystemExit("EXECUTION_AUTHORIZATION_NOT_EFFECTIVE:" + ",".join(authorization_result.reasons))
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        evidence = submit_authorized_execution(
            specification,
            readiness,
            request,
            authorization,
            (path / FINAL_SLURM_SCRIPT_NAME).read_text(encoding="utf-8"),
            config=MN5ProviderConfig.from_environment(),
            attempt_id=args.attempt_id,
        )
        write_json_exclusive(evidence_path, evidence)
    except Exception as exc:
        print("CORA EXECUTION SUBMISSION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("SUBMISSION_PERFORMED=NO")
        return 1
    print("CORA EXECUTION SUBMISSION")
    print(f"ATTEMPT_ID={evidence.attempt_id}")
    print(f"STATUS={evidence.status}")
    print(f"JOB_ID={evidence.job_id or 'UNKNOWN'}")
    print(f"SUBMISSION_ATTEMPTS={evidence.submission_attempts}")
    print("FAILURES=" + ",".join(evidence.failure_reasons or ("NONE",)))
    return 0 if evidence.status == "SUBMITTED" else 1


def cmd_execution_status(args: argparse.Namespace) -> int:
    """Perform only read-only scheduler observation for the recorded job."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.execution_governance import (
            latest_submission_evidence,
            observe_authorized_execution,
        )
        if not args.live:
            raise SystemExit("READ_ONLY_STATUS_REQUIRES_EXPLICIT_--LIVE")
        context = _load_execution_context(path)
        specification, readiness, _packet, request, authorization, _auth_result = context
        submission_item = latest_submission_evidence(path)
        if submission_item is None:
            raise SystemExit("SUBMISSION_EVIDENCE_MISSING")
        _submission_path, submission = submission_item
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        status = observe_authorized_execution(
            specification,
            readiness,
            request,
            authorization,
            submission,
            config=MN5ProviderConfig.from_environment(),
            status_id=args.status_id or f"status-{stamp()}",
            job_id=args.job_id,
        )
        output = path / "execution-status" / status.status_id / "status-evidence.json"
        write_json_exclusive(output, status)
    except Exception as exc:
        print("CORA EXECUTION STATUS")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA EXECUTION STATUS")
    print(f"STATUS_ID={status.status_id}")
    print(f"JOB_ID={status.job_id}")
    print(f"JOB_STATE={status.scheduler_state}")
    print(f"ELAPSED={status.elapsed or 'UNKNOWN'}")
    print(f"EXIT_CODE={status.exit_code or 'UNKNOWN'}")
    print(f"NODE_LIST={status.node_list or 'UNKNOWN'}")
    print("FINDINGS=" + ",".join(status.findings or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_execution_inspect(args: argparse.Namespace) -> int:
    """Inspect local authorization, submission, status, and result evidence."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        from cora.providers.mn5_slurm.execution_governance import (
            latest_execution_result,
            latest_execution_status,
            latest_submission_evidence,
        )
        _specification, readiness, _packet, request, authorization, authorization_result = _load_execution_context(path)
        submission_item = latest_submission_evidence(path)
        status_item = latest_execution_status(path)
        result_item = latest_execution_result(path)
    except Exception as exc:
        print("CORA EXECUTION INSPECTION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=INVALID:{type(exc).__name__}:{exc}")
        return 1
    print("CORA EXECUTION INSPECTION")
    print(f"RUN_ID={request.run_id}")
    print(f"READINESS_ID={readiness.readiness_id}")
    print(f"AUTHORIZATION_ID={authorization.authorization_id}")
    print(f"AUTHORIZATION_STATUS={authorization_result.status}")
    print(f"SUBMISSION_STATUS={submission_item[1].status if submission_item else 'NOT_SUBMITTED'}")
    print(f"JOB_ID={submission_item[1].job_id if submission_item and submission_item[1].job_id else 'UNKNOWN'}")
    print(f"LATEST_STATUS={status_item[1].scheduler_state if status_item else 'NOT_OBSERVED'}")
    print(f"RESULT_STATUS={result_item[1].verification_status if result_item else 'NOT_COLLECTED'}")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_execution_results(args: argparse.Namespace) -> int:
    """Collect bounded result JSON files through read-only provider actions."""

    load_operator_environment()
    path = resolve_run(args.run)
    try:
        if not args.live:
            raise SystemExit("READ_ONLY_RESULT_COLLECTION_REQUIRES_EXPLICIT_--LIVE")
        from cora.providers.mn5_slurm.execution_governance import (
            collect_scientific_results,
            latest_execution_status,
            latest_submission_evidence,
        )
        specification, _readiness, _packet, _request, _authorization, _authorization_result = _load_execution_context(path)
        submission_item = latest_submission_evidence(path)
        status_item = latest_execution_status(path)
        if submission_item is None or status_item is None:
            raise SystemExit("TERMINAL_EXECUTION_EVIDENCE_MISSING")
        from cora.providers.mn5_slurm.execution import MN5ExecutionActions
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        result = collect_scientific_results(
            specification,
            submission_item[1],
            status_item[1],
            result_id=args.result_id or f"result-{stamp()}",
            actions=MN5ExecutionActions(MN5ProviderConfig.from_environment()),
        )
        output = path / "execution-results" / result.result_id / "result-evidence.json"
        write_json_exclusive(output, result)
    except Exception as exc:
        print("CORA EXECUTION RESULTS")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA EXECUTION RESULTS")
    print(f"RESULT_ID={result.result_id}")
    print(f"VERIFICATION_STATUS={result.verification_status}")
    print("FINDINGS=" + ",".join(result.findings or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0 if result.verification_status == "PASS" else 1


def cmd_execution_artifact_verify(args: argparse.Namespace) -> int:
    """Verify the approved result files on MN5 using read-only commands only."""

    load_operator_environment()
    path = resolve_run(args.run)
    output = path / "execution-artifact-verification" / args.verification_id / "artifact-verification.json"
    if output.exists():
        print("CORA EXECUTION ARTIFACT VERIFICATION")
        print(f"RUN_ID={path.name}")
        print("STATUS=BLOCKED:DUPLICATE_VERIFICATION_ID")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    try:
        if not args.live:
            raise SystemExit("READ_ONLY_ARTIFACT_VERIFICATION_REQUIRES_EXPLICIT_--LIVE")
        from cora.providers.mn5_slurm.execution import MN5ExecutionActions
        from cora.providers.mn5_slurm.execution_governance import (
            latest_execution_result,
            latest_submission_evidence,
        )
        from cora.providers.mn5_slurm.models import MN5ProviderConfig
        from cora.reporting.artifact_verification import verify_remote_execution_artifacts

        specification, readiness, _packet, request, _authorization, authorization_result = _load_execution_context(path)
        submission_item = latest_submission_evidence(path)
        result_item = latest_execution_result(path)
        if submission_item is None or result_item is None:
            raise SystemExit("SUBMISSION_OR_SCIENTIFIC_RESULT_EVIDENCE_MISSING")
        submission = submission_item[1]
        scientific_result = result_item[1]
        config = MN5ProviderConfig.from_environment()
        evidence = verify_remote_execution_artifacts(
            specification=specification.model_dump(mode="python"),
            readiness=readiness.model_dump(mode="python"),
            approval_request=request.model_dump(mode="python"),
            authorization_result=authorization_result.model_dump(mode="python"),
            submission=submission.model_dump(mode="python"),
            scientific_result=scientific_result.model_dump(mode="python"),
            actions=MN5ExecutionActions(config),
            config=config,
            verification_id=args.verification_id,
        )
        write_json_exclusive(output, evidence)
    except Exception as exc:
        print("CORA EXECUTION ARTIFACT VERIFICATION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=BLOCKED:{type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        print("SLURM_SUBMISSION_PERFORMED=NO")
        return 1
    print("CORA EXECUTION ARTIFACT VERIFICATION")
    print(f"RUN_ID={evidence.run_id}")
    print(f"VERIFICATION_ID={evidence.verification_id}")
    print(f"STATUS={evidence.overall_status}")
    print(f"JOB_ID={evidence.job_id}")
    print(f"ARTIFACT_COUNT={len(evidence.artifacts)}")
    print("FINDINGS=" + ",".join(evidence.findings or ("NONE",)))
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_PERFORMED=NO")
    return 0 if evidence.overall_status == "PASS" else 1


def _report_visibility(args: argparse.Namespace):
    from cora.reporting import ReportVisibility
    return ReportVisibility(args.visibility)


def cmd_certify_run(args: argparse.Namespace) -> int:
    """Replay local evidence and write an append-only certification bundle."""

    path = resolve_run(args.run)
    try:
        from cora.reporting import generate_report_bundle

        bundle = generate_report_bundle(path, visibility=_report_visibility(args))
    except Exception as exc:
        print("CORA RUN CERTIFICATION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=FAILED:{type(exc).__name__}:{exc}")
        print("REMOTE_WRITES_PERFORMED=NO")
        return 1
    print("CORA RUN CERTIFICATION")
    print(f"RUN_ID={bundle.report.run_id}")
    print(f"REPORT_ID={bundle.report.report_id}")
    print(f"CERTIFICATION_STATUS={bundle.certification.status.value}")
    print(f"REPORT_DIR={bundle.output_dir}")
    print(f"REPORT_HASH={bundle.report.canonical_hash}")
    print(f"EVIDENCE_INDEX_HASH={bundle.evidence_index.canonical_hash}")
    print("REMOTE_WRITES_PERFORMED=NO")
    return 0


def cmd_generate_report(args: argparse.Namespace) -> int:
    """Generate a report from local evidence without contacting a provider."""

    return cmd_certify_run(args)


def cmd_report_inspect(args: argparse.Namespace) -> int:
    """Inspect the latest valid append-only report revision."""

    path = resolve_run(args.run)
    try:
        from cora.reporting import inspect_latest_report

        bundle = inspect_latest_report(path)
    except Exception as exc:
        print("CORA REPORT INSPECTION")
        print(f"RUN_ID={path.name}")
        print(f"STATUS=INVALID:{type(exc).__name__}:{exc}")
        return 1
    print("CORA REPORT INSPECTION")
    print(f"RUN_ID={bundle.report.run_id}")
    print(f"REPORT_ID={bundle.report.report_id}")
    print(f"CERTIFICATION_STATUS={bundle.certification.status.value}")
    print(f"REPORT_DIR={bundle.output_dir}")
    print(f"REPORT_HASH={bundle.report.canonical_hash}")
    print(f"EVIDENCE_INDEX_HASH={bundle.evidence_index.canonical_hash}")
    print("FILES=" + ",".join(path.name for path in bundle.files.values()))
    return 0


def cmd_guide(args: argparse.Namespace) -> int:
    """Launch the offline-first guided operator console.

    The console is a presentation/controller layer over the existing CORA
    handlers. It does not replace this classic CLI and it never contacts
    Kubernetes or MN5 from the default offline command.
    """

    from cora.operator_console import run_console

    if args.live_read_only and getattr(args, "live_governed", False):
        raise SystemExit("GUIDE_MODE_CONFLICT=choose --live-read-only or --live-governed")
    if getattr(args, "live_governed", False) and (args.demo or args.offline_fresh):
        raise SystemExit("GUIDE_MODE_CONFLICT=live-governed cannot be combined with offline demo/fresh rehearsal")

    fixture = Path(args.offline_fixture).expanduser() if args.offline_fixture else None
    if fixture is not None and (fixture.is_symlink() or not fixture.exists()):
        raise SystemExit("OFFLINE_FIXTURE_MISSING_OR_UNSAFE=" + str(fixture))
    return run_console(
        root=ROOT,
        demo=args.demo,
        family=args.family,
        plain=args.plain or args.no_color,
        no_interactive=args.no_interactive,
        json_output=args.json,
        run_id=args.run,
        transcript=Path(args.transcript).expanduser() if args.transcript else None,
        offline_fixture=fixture,
        offline_fresh=args.offline_fresh,
        live_read_only=args.live_read_only,
        live_governed=getattr(args, "live_governed", False),
    )


def cmd_connect(args: argparse.Namespace) -> int:
    """Run one explicit, bounded connection-manager operation."""

    from cora.operator_console import (
        ConnectionManager,
        ConnectionState,
        KubernetesConnectionConfig,
        LiveKubernetesConnectionAdapter,
        OfflineConnectionAdapter,
    )

    config = KubernetesConnectionConfig.from_environment(
        kubeconfig=args.kubeconfig,
        namespace=args.namespace,
        expected_cluster=args.expected_cluster,
        expected_user=args.expected_user,
    )
    adapter = LiveKubernetesConnectionAdapter(config) if args.live else OfflineConnectionAdapter()
    manager = ConnectionManager(adapter=adapter, config=config)
    print("CORA CONNECTION MANAGER")
    print(f"OPERATION={args.operation.upper()}")
    print(f"MODE={'READ_ONLY_LIVE' if args.live else 'OFFLINE'}")
    for key, value in config.summary().items():
        print(f"CONFIG_{key.upper()}={value}")
    print(f"STATE={manager.observation.state.value}")
    print(f"DETAIL={manager.observation.detail}")
    result = None
    if args.operation == "preview":
        preview = manager.preview()
        print("COMMAND=" + (shlex.join(preview) if preview else "UNAVAILABLE_CONFIGURATION_INCOMPLETE"))
        print("PREVIEW_EXECUTED=NO")
    elif args.operation == "check":
        result = manager.check(allow_live=args.live, expected_cluster=args.expected_cluster, expected_user=args.expected_user)
        print(f"CHECK_STATUS={result.state.value}")
        print(f"CHECK_RESULT={result.detail}")
        print(f"REMOTE_CONTACTED={'YES' if result.remote_contacted else 'NO'}")
    elif args.operation == "start":
        result = manager.start(approved=args.approve)
        print(f"START_STATUS={result.state.value}")
        print(f"DETAIL={result.detail}")
        print(f"REMOTE_CONTACTED={'YES' if result.remote_contacted else 'NO'}")
    elif args.operation == "stop":
        result = manager.stop()
        print(f"STOP_STATUS={result.state.value}")
        print(f"DETAIL={result.detail}")
        print(f"REMOTE_CONTACTED={'YES' if result.remote_contacted else 'NO'}")
    elif args.operation == "reconnect":
        result = manager.reconnect(approved=args.approve)
        print(f"RECONNECT_STATUS={result.state.value}")
        print(f"DETAIL={result.detail}")
        print(f"REMOTE_CONTACTED={'YES' if result.remote_contacted else 'NO'}")
    else:
        print("STATUS_ONLY=YES")
    evidence_path = None
    if result is not None and args.run:
        run_path = resolve_run(args.run)
        source = read_json(run_path / "00-run.json").get("source", {})
        attempt_id = f"{stamp()}-{uuid.uuid4().hex[:10]}"
        evidence_path = run_path / "connection-verification" / f"{attempt_id}.json"
        verified = (
            result.state in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED}
            and result.remote_contacted
            and result.tls_verified
            and result.authentication_verified
            and result.namespace_access
            and result.kubeconfig_cluster_name != "UNVERIFIED"
        )
        write_json_exclusive(evidence_path, {
            "schema_version": "cora.connection-verification/v1",
            "attempt_id": attempt_id,
            "run_id": args.run,
            "operation": args.operation,
            "mode": "READ_ONLY_LIVE" if args.live else "OFFLINE",
            "source": source,
            "expected": {
                "cluster_name": config.expected_cluster or "UNCONFIGURED",
                "authenticated_user": config.expected_user or "UNCONFIGURED",
                "namespace": config.namespace or "UNCONFIGURED",
                "api_server": config.api_server or "UNCONFIGURED",
            },
            "observation": {
                "state": result.state.value,
                "endpoint": result.endpoint,
                "kubeconfig_cluster_name": result.kubeconfig_cluster_name,
                "diagnostic_fingerprint": result.cluster_identity,
                "namespace": result.namespace,
                "authenticated_user": result.authenticated_user,
                "detail": result.detail,
                "remote_contacted": result.remote_contacted,
                "mutations": result.mutations,
                "tls_verified": result.tls_verified,
                "authentication_verified": result.authentication_verified,
                "namespace_access": result.namespace_access,
                "tunnel_reused": result.tunnel_reused,
                "command": list(result.command),
            },
            "verification_status": "PASS" if verified else "FAIL",
            "generated_at": utcnow().isoformat(),
        })
        print(f"CONNECTION_EVIDENCE_PATH={evidence_path}")
        print(f"CONNECTION_VERIFICATION_STATUS={'PASS' if verified else 'FAIL'}")
    print("KUBERNETES_MUTATIONS=0")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    if result is not None and args.operation in {"check", "start", "reconnect"}:
        # Offline adapters are an explicit rehearsal boundary: they return a
        # successful command result while the emitted state remains
        # DISCONNECTED and is never presented as live verification.  Live
        # operations fail closed on every unverified connection state.
        if not args.live:
            return 0
        return 0 if result.state in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED} else 1
    return 0


def cmd_indexed_plan(args: argparse.Namespace) -> int:
    """Compile a local, evidence-backed P0-A indexed Slurm plan.

    This command is intentionally separate from the P0-C ``plan`` command.
    It reads only local JSON evidence and writes only explicitly requested
    local plan/script files; it has no Kubernetes, SSH, or Slurm side effect.
    """

    from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
    from cora.core.models import HPCArchitectureCandidate
    from cora.orchestration import IndexedCompletionRecord, IndexedWorkloadContract, build_indexed_task_plan
    from cora.sources.kubernetes import IndexedKubernetesObservation
    from cora.providers.mn5_slurm import MN5ProviderConfig, compile_indexed_array_plan, render_indexed_array_script

    if bool(args.contract) == bool(args.observation):
        raise SystemExit("INDEXED_PLAN_REQUIRES_EXACTLY_ONE_CONTRACT_OR_OBSERVATION")
    observation = None
    if args.observation:
        observation = IndexedKubernetesObservation.model_validate(read_json(Path(args.observation)))
        if observation.handoff.status != "READY" or observation.task_plan.status != "PLANNED":
            print("INDEXED_TASK_PLAN_STATUS=BLOCKED")
            print("FINDINGS=" + ",".join(observation.handoff.findings or observation.task_plan.findings))
            return 2
        contract = observation.contract
    else:
        contract = IndexedWorkloadContract.model_validate(read_json(Path(args.contract)))
    if args.run and contract.run_id != args.run:
        raise SystemExit("INDEXED_CONTRACT_RUN_MISMATCH")
    completion_payload = []
    if observation is not None:
        completion_payload = list(observation.completion_records)
    elif args.completion_evidence:
        loaded = read_json(Path(args.completion_evidence))
        completion_payload = loaded.get("records", loaded) if isinstance(loaded, dict) else loaded
    records = tuple(IndexedCompletionRecord.model_validate(item) for item in completion_payload)
    candidate_payload = read_json(Path(args.candidate))
    candidate = HPCArchitectureCandidate.model_validate(candidate_payload.get("candidate", candidate_payload))
    profile = load_declared_target_profile(Path(args.target_profile))
    target = normalize_target_capability(profile).passport
    config = MN5ProviderConfig(
        account=args.account,
        partition=args.partition,
        qos=args.qos,
        walltime=args.walltime,
        output_reference=args.output_root,
        singularity_module=args.singularity_module,
        singularity_binary=args.singularity_binary,
    )
    task_plan = observation.task_plan if observation is not None else build_indexed_task_plan(contract, records)
    print(f"INDEXED_TASK_PLAN_STATUS={task_plan.status}")
    print(f"VALIDATED_COMPLETED={','.join(map(str, task_plan.validated_completed_indexes)) or 'NONE'}")
    print(f"REMAINING={','.join(map(str, task_plan.remaining_indexes)) or 'NONE'}")
    if task_plan.findings:
        print("FINDINGS=" + ",".join(task_plan.findings))
        return 2
    array_plan = compile_indexed_array_plan(
        contract,
        task_plan,
        candidate,
        target,
        config,
        artifact_plan_id=args.artifact_plan_id,
    )
    rendered = render_indexed_array_script(array_plan)
    if rendered.status.value != "PASS":
        print("INDEXED_ARRAY_STATUS=BLOCKED")
        print("FINDINGS=" + ",".join(rendered.validation_findings))
        return 2
    if args.plan_output:
        write_json_exclusive(Path(args.plan_output), array_plan)
    if args.script_output:
        with Path(args.script_output).open("x", encoding="utf-8") as handle:
            handle.write(rendered.script or "")
    print("INDEXED_ARRAY_STATUS=PASS")
    print(f"ARRAY_SPEC={array_plan.array_spec or 'NONE'}")
    print(f"SCRIPT_SHA256={rendered.script_sha256}")
    print("REMOTE_WRITES_PERFORMED=NO")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0


def cmd_indexed_observe(args: argparse.Namespace) -> int:
    """Observe an Indexed Job and write run-local source evidence.

    Fixture mode is fully offline. Live mode is intentionally opt-in twice:
    the flag and ``CORA_ALLOW_LIVE_READ_ONLY=YES`` are both required.
    """

    from cora.orchestration import IndexedCompletionRecord
    from cora.sources.kubernetes import (
        FixtureKubernetesReadClient,
        IndexedTaskInputBinding,
        KubernetesDiscoveryRequest,
        KubernetesIndexedJobObserver,
        KubernetesSourceAdapter,
        OfficialKubernetesReadClient,
    )

    if args.live and (
        not args.allow_live_read_only
        or os.environ.get("CORA_ALLOW_LIVE_READ_ONLY") != "YES"
    ):
        raise SystemExit("LIVE_INDEXED_OBSERVATION_REQUIRES_EXPLICIT_READ_ONLY_GATE")
    fixture_payload = read_json(Path(args.fixture)) if args.fixture else {}
    if args.live:
        client = OfficialKubernetesReadClient.from_kube_config(in_cluster=False)
    else:
        client = FixtureKubernetesReadClient(fixture_payload)
    bindings_payload = read_json(Path(args.task_bindings))
    if isinstance(bindings_payload, dict):
        bindings_payload = bindings_payload.get("bindings", [])
    bindings = tuple(IndexedTaskInputBinding.model_validate(item) for item in bindings_payload)
    completion_payload = read_json(Path(args.completion_evidence)) if args.completion_evidence else []
    if isinstance(completion_payload, dict):
        completion_payload = completion_payload.get("records", [])
    completion_records = tuple(IndexedCompletionRecord.model_validate(item) for item in completion_payload)
    observer = KubernetesIndexedJobObserver(KubernetesSourceAdapter(client))
    result = observer.observe(
        KubernetesDiscoveryRequest(
            namespace=args.namespace,
            workload_kind="Job",
            workload_name=args.name,
        ),
        run_id=args.run,
        cluster_identity=args.cluster_identity,
        task_bindings=bindings,
        container_reference=args.container_reference,
        dataset_identity=args.dataset_identity,
        model_identity=args.model_identity,
        source_contract_hash=args.source_contract_hash,
        output_root=args.output_root,
        completion_records=completion_records,
        retryable_indexes=tuple(args.retryable_index),
        expected_controller_uid=args.expected_controller_uid,
        expected_controller_generation=args.expected_controller_generation,
        expected_controller_resource_version=args.expected_controller_resource_version,
    )
    if args.output:
        write_json_exclusive(Path(args.output), result)
    print(f"INDEXED_OBSERVATION_STATUS={result.handoff.status}")
    print(f"VALIDATED_COMPLETED={','.join(map(str, result.handoff.validated_completed_indexes)) or 'NONE'}")
    print(f"ELIGIBLE_TARGET={','.join(map(str, result.handoff.eligible_target_indexes)) or 'NONE'}")
    print(f"ACTIVE_KUBERNETES={','.join(map(str, result.handoff.active_kubernetes_indexes)) or 'NONE'}")
    print(f"SCIENTIFIC_UNKNOWN={','.join(map(str, result.handoff.scientific_unknown_indexes)) or 'NONE'}")
    print("FINDINGS=" + (",".join(result.handoff.findings) if result.handoff.findings else "NONE"))
    print("KUBERNETES_MUTATIONS=0")
    print("SLURM_SUBMISSION_ATTEMPTS=0")
    return 0 if result.handoff.status == "READY" else 2


def cmd_indexed_results_verify(args: argparse.Namespace) -> int:
    """Verify local indexed scientific outputs without external access."""

    from cora.orchestration import IndexedCompletionRecord, IndexedWorkloadContract, verify_indexed_results

    contract = IndexedWorkloadContract.model_validate(read_json(Path(args.contract)))
    payload = read_json(Path(args.results))
    values = payload.get("records", payload) if isinstance(payload, dict) else payload
    records = tuple(IndexedCompletionRecord.model_validate(item) for item in values)
    result = verify_indexed_results(contract, records)
    print(f"SCIENTIFIC_VERIFICATION={result.status}")
    print(f"SOURCE_COMPLETED={','.join(map(str, result.source_completed_indexes)) or 'NONE'}")
    print(f"HPC_COMPLETED={','.join(map(str, result.hpc_completed_indexes)) or 'NONE'}")
    print("FINDINGS=" + (",".join(result.findings) if result.findings else "NONE"))
    if args.output:
        write_json_exclusive(Path(args.output), result)
    return 0 if result.status == "PASS" else 2


def cmd_show(args: argparse.Namespace) -> int:
    path = resolve_run(args.run)

    print("=" * 72)
    print("CORA LIVE RUN")
    print("=" * 72)
    print(f"RUN_DIR={path}")

    for file in sorted(path.glob("*.json")):
        print(file.name)

    print()

    candidates = path / "08-architecture-candidates.json"

    if candidates.exists():
        value = read_json(candidates)

        print(
            "CANDIDATE_COUNT="
            f"{len(value.get('candidates', []))}"
        )

        for item in value.get("candidates", []):
            print(
                "CANDIDATE="
                f"{item.get('candidate_id')} "
                f"FAMILY={item.get('candidate_family')} "
                f"SHAPE={item.get('scheduler_shape')}"
            )

    print("MUTATION_ENABLED=NO")
    print("SBATCH_ATTEMPTS=0")

    return 0


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(
        prog="cora-live",
        description="CORA live Cloud-to-HPC webinar operator",
    )
    root.add_argument("--version", action="version", version="cora-live/v0.1")

    sub = root.add_subparsers(dest="command", required=True)

    p = sub.add_parser("preflight")
    p.set_defaults(func=cmd_preflight)

    p = sub.add_parser("doctor")
    p.add_argument("--run")
    p.add_argument("--live", action="store_true", help="perform bounded Kubernetes and MN5 read-only checks")
    p.set_defaults(func=cmd_doctor)

    p = sub.add_parser("connect", help="inspect or explicitly operate the Kubernetes connection manager")
    p.add_argument("operation", choices=("status", "preview", "check", "start", "stop", "reconnect"), nargs="?", default="status")
    p.add_argument("--live", action="store_true", help="enable the explicit read-only live adapter")
    p.add_argument("--approve", action="store_true", help="approve only the requested tunnel start/reconnect operation")
    p.add_argument("--kubeconfig")
    p.add_argument("--namespace")
    p.add_argument("--expected-cluster")
    p.add_argument("--expected-user")
    p.add_argument("--run", help="bind a verification record to an existing CORA run")
    p.set_defaults(func=cmd_connect)

    p = sub.add_parser("start")
    p.add_argument("--run-id")
    p.add_argument("--workload", default="P0-C")
    p.add_argument("--namespace", default="cora-workloads")
    p.add_argument("--kind", default="StatefulSet")
    p.add_argument("--name", default="p0c-distributed-llm")
    p.add_argument("--uid", help="validated source controller UID")
    p.add_argument("--no-activate", action="store_true", help="create run metadata without changing the active-run pointer")
    p.set_defaults(func=cmd_start)

    p = sub.add_parser("observe")
    p.add_argument("--run")
    p.add_argument("--offline-fixture", help="explicit local serialized Kubernetes fixture; no API contact")
    p.set_defaults(func=cmd_observe)

    p = sub.add_parser("analyze")
    p.add_argument("--run")
    p.add_argument(
        "--application-evidence",
        help="explicit repository-local ApplicationSemanticEvidenceBundle JSON; otherwise valid bundles are discovered",
    )
    p.set_defaults(func=cmd_analyze)

    p = sub.add_parser("plan")
    p.add_argument("--run")
    p.add_argument(
        "--artifact-evidence",
        help="explicit run-bound artifact evidence bundle; absence leaves artifact resolution fail-closed",
    )
    p.set_defaults(func=cmd_plan)

    p = sub.add_parser("select")
    p.add_argument("--run")
    p.add_argument("--candidate-id", required=True)
    p.add_argument("--selected-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_select)

    p = sub.add_parser("preview")
    p.add_argument("--run")
    p.add_argument("--candidate-id", required=True)
    p.add_argument(
        "--execution-mode",
        choices=("ADVISORY", "EXECUTION"),
        default="ADVISORY",
    )
    p.set_defaults(func=cmd_preview)

    p = sub.add_parser("blueprint")
    p.add_argument("--run")
    p.add_argument(
        "--execution-mode",
        choices=("ADVISORY", "EXECUTION"),
        default="EXECUTION",
    )
    p.set_defaults(func=cmd_blueprint)

    p = sub.add_parser("approval-request")
    p.add_argument("--run")
    p.set_defaults(func=cmd_approval_request)

    p = sub.add_parser("authorize-preparation")
    p.add_argument("--run")
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--authorized-at")
    p.add_argument("--acknowledge-risk", action="append", default=[])
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_authorize_preparation)

    p = sub.add_parser("prepare-preflight")
    p.add_argument("--run")
    p.add_argument("--conversion-binary")
    p.add_argument("--output")
    p.set_defaults(func=cmd_prepare_preflight)

    p = sub.add_parser("prepare-convert")
    p.add_argument("--run")
    p.add_argument("--conversion-binary", required=True)
    p.add_argument("--output")
    p.add_argument("--attempt-id")
    p.set_defaults(func=cmd_prepare_convert)

    p = sub.add_parser("prepare-verify")
    p.add_argument("--run")
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_prepare_verify)

    p = sub.add_parser("prepare-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_prepare_inspect)

    p = sub.add_parser("stage-preflight")
    p.add_argument("--run")
    p.add_argument("--conversion-attempt-id", required=True)
    p.add_argument("--destination")
    p.add_argument("--approved-target-root")
    p.add_argument("--ssh-host")
    p.add_argument("--ssh-user")
    p.add_argument("--transfer-host")
    p.add_argument("--transfer-user")
    p.add_argument("--target-platform")
    p.add_argument("--target-identity")
    p.add_argument("--offline", action="store_true", help="skip remote read-only probes")
    p.set_defaults(func=cmd_stage_preflight)

    p = sub.add_parser("stage-request")
    p.add_argument("--run")
    p.add_argument("--conversion-attempt-id", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--ssh-host", required=True)
    p.add_argument("--ssh-user", required=True)
    p.add_argument("--transfer-host", required=True)
    p.add_argument("--transfer-user", required=True)
    p.add_argument("--destination", required=True)
    p.add_argument("--approved-target-root", required=True)
    p.add_argument("--created-by", required=True)
    p.set_defaults(func=cmd_stage_request)

    p = sub.add_parser("stage-authorize")
    p.add_argument("--run")
    p.add_argument("--conversion-attempt-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_stage_authorize)

    p = sub.add_parser("stage-transfer")
    p.add_argument("--run")
    p.add_argument("--attempt-id")
    p.set_defaults(func=cmd_stage_transfer)

    p = sub.add_parser("stage-verify")
    p.add_argument("--run")
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_stage_verify)

    p = sub.add_parser("stage-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_stage_inspect)

    p = sub.add_parser("artifact-stage-request")
    p.add_argument("--run")
    p.add_argument("--artifact-id", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--approved-target-root", required=True)
    p.add_argument("--destination", required=True)
    p.add_argument("--materialization-directory")
    p.add_argument("--ssh-host", required=True)
    p.add_argument("--ssh-user", required=True)
    p.add_argument("--transfer-host", required=True)
    p.add_argument("--transfer-user", required=True)
    p.add_argument("--created-by", required=True)
    p.set_defaults(func=cmd_artifact_stage_request)

    p = sub.add_parser("artifact-stage-preflight")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--live", action="store_true", help="perform bounded read-only MN5 target probes")
    p.set_defaults(func=cmd_artifact_stage_preflight)

    p = sub.add_parser("artifact-stage-authorize")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_artifact_stage_authorize)

    p = sub.add_parser("artifact-stage-transfer")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_artifact_stage_transfer)

    p = sub.add_parser("artifact-stage-verify")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_artifact_stage_verify)

    p = sub.add_parser("hf-cache-request")
    p.add_argument("--run")
    p.add_argument("--model-staging-request-id", required=True)
    p.add_argument("--model-staging-attempt-id", required=True)
    p.add_argument("--adaptation-id", required=True)
    p.add_argument("--cache-root")
    p.add_argument("--created-by", required=True)
    p.set_defaults(func=cmd_hf_cache_request)

    p = sub.add_parser("hf-cache-preflight")
    p.add_argument("--run")
    p.add_argument("--adaptation-id", required=True)
    p.add_argument("--live", action="store_true", help="perform bounded read-only MN5 cache probes")
    p.set_defaults(func=cmd_hf_cache_preflight)

    p = sub.add_parser("hf-cache-authorize")
    p.add_argument("--run")
    p.add_argument("--adaptation-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_hf_cache_authorize)

    p = sub.add_parser("hf-cache-publish")
    p.add_argument("--run")
    p.add_argument("--adaptation-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_hf_cache_publish)

    p = sub.add_parser("hf-cache-verify")
    p.add_argument("--run")
    p.add_argument("--adaptation-id", required=True)
    p.add_argument("--publication-attempt-id", required=True)
    p.add_argument("--verification-attempt-id", required=True)
    p.set_defaults(func=cmd_hf_cache_verify)

    p = sub.add_parser("post-staging-readiness")
    p.add_argument("--run")
    p.add_argument("--conversion-attempt-id")
    p.add_argument("--staging-attempt-id")
    p.add_argument("--walltime", help="approved Slurm walltime, e.g. 01:00:00")
    p.set_defaults(func=cmd_post_staging_readiness)

    p = sub.add_parser(
        "p0b-execution-readiness",
        help="compile run-bound P0-B dynamic-worker readiness without submission",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--conversion-attempt-id", required=True)
    p.add_argument("--sif-staging-attempt-id", required=True)
    p.add_argument("--dataset-staging-request-id", required=True)
    p.add_argument("--dataset-staging-attempt-id", required=True)
    p.add_argument("--model-staging-request-id", required=True)
    p.add_argument("--model-staging-attempt-id", required=True)
    p.add_argument("--hf-adaptation-id", required=True)
    p.add_argument("--hf-publication-attempt-id", required=True)
    p.add_argument("--hf-verification-attempt-id", required=True)
    p.add_argument("--walltime", help="operator-reviewed Slurm walltime, e.g. 02:00:00")
    p.add_argument("--tasks-per-node", type=int, help="operator-reviewed worker placement")
    p.add_argument("--execution-attempt-id", help="unique run-local output/log attempt identity")
    p.set_defaults(func=cmd_p0b_execution_readiness)

    p = sub.add_parser(
        "p0b-full-execution-readiness",
        help="compose immutable P0-B plan, scheduler, output, and runtime evidence",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--readiness-revision", required=True)
    p.add_argument("--scheduler-validation-id", required=True)
    p.add_argument("--output-request-id", required=True)
    p.add_argument("--output-readiness-id", required=True)
    p.add_argument("--runtime-request-id", required=True)
    p.add_argument("--runtime-reconciliation-id", required=True)
    p.add_argument("--runtime-status-id", required=True)
    p.add_argument("--runtime-verification-id", required=True)
    p.add_argument("--runtime-readiness-reconciliation-id", required=True)
    p.add_argument("--assessment-id", required=True)
    p.set_defaults(func=cmd_p0b_full_execution_readiness)

    p = sub.add_parser(
        "p0b-execution-approval-request",
        help="create a review-only P0-B full-execution approval request",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--assessment-id", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--requested-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_p0b_execution_approval_request)

    p = sub.add_parser(
        "p0b-execution-authorize",
        help="record an explicit P0-B full-execution decision",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--authorization-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--reason", required=True)
    p.add_argument("--acknowledge-risk", action="append", default=[])
    p.set_defaults(func=cmd_p0b_execution_authorize)

    p = sub.add_parser(
        "p0b-execution-submit",
        help="submit the explicitly authorized independent-worker script exactly once",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.add_argument("--live", action="store_true", help="enable the governed Slurm submission mutation")
    p.set_defaults(func=cmd_p0b_execution_submit)

    p = sub.add_parser(
        "p0b-execution-reconcile",
        help="reconcile one UNKNOWN independent submission using read-only Slurm accounting",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--reconciliation-id", required=True)
    p.add_argument("--job-id")
    p.add_argument("--candidate-job-id", action="append", default=[])
    p.add_argument("--live", action="store_true", help="perform bounded read-only Slurm queries")
    p.set_defaults(func=cmd_p0b_execution_reconcile)

    p = sub.add_parser(
        "p0b-execution-status",
        help="observe the independent job and verify its post-allocation contract",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--status-id", required=True)
    p.add_argument("--capacity-verification-id", required=True)
    p.add_argument("--live", action="store_true", help="perform bounded read-only Slurm observation")
    p.set_defaults(func=cmd_p0b_execution_status)

    p = sub.add_parser(
        "p0b-execution-verify",
        help="verify independent worker outputs and the ordered 137-item result",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--status-id", required=True)
    p.add_argument("--verification-id", required=True)
    p.add_argument("--live", action="store_true", help="perform bounded read-only artifact verification")
    p.set_defaults(func=cmd_p0b_execution_verify)

    p = sub.add_parser("execution-plan")
    p.add_argument("--run")
    p.add_argument("--conversion-attempt-id")
    p.add_argument("--staging-attempt-id")
    p.add_argument("--walltime", help="approved Slurm walltime, e.g. 01:00:00")
    p.set_defaults(func=cmd_execution_plan)

    p = sub.add_parser("execution-plan-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_execution_plan_inspect)

    p = sub.add_parser("slurm-script-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_slurm_script_inspect)

    p = sub.add_parser("final-execution-plan")
    p.add_argument("--run")
    p.add_argument("--conversion-attempt-id")
    p.add_argument("--staging-attempt-id")
    p.add_argument("--revision", type=int, default=16)
    p.add_argument("--walltime", required=True, help="operator-reviewed Slurm walltime, e.g. 01:00:00")
    p.add_argument("--walltime-reviewed-by", required=True)
    p.add_argument("--walltime-source", required=True)
    p.add_argument("--walltime-reason", required=True)
    p.add_argument("--walltime-reviewed-at")
    p.add_argument("--hold-policy", choices=("PRESERVE_OBSERVED", "DEMO_NO_HOLD"), required=True)
    p.add_argument("--hold-selected-by", required=True)
    p.add_argument("--hold-reason", required=True)
    p.add_argument("--hold-approved-by")
    p.add_argument("--hold-approved-at")
    p.add_argument("--hold-approval-reason")
    p.set_defaults(func=cmd_final_execution_plan)

    p = sub.add_parser("output-request")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--approved-project-root", required=True)
    p.add_argument("--requested-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_output_request)

    p = sub.add_parser("output-authorize")
    p.add_argument("--run")
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--authorized-at")
    p.add_argument("--acknowledge-risk", action="append", default=[])
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_output_authorize)

    p = sub.add_parser("output-correction-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_output_correction_inspect)

    p = sub.add_parser("output-authorize-correction")
    p.add_argument("--run")
    p.add_argument("--correction-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--reviewed-by", required=True)
    p.add_argument("--reviewed-at")
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--authorized-at")
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_output_authorize_correction)

    p = sub.add_parser("output-preflight")
    p.add_argument("--run")
    p.add_argument("--correction-id", help="use one append-only corrected output authorization")
    p.add_argument("--live", action="store_true", help="perform bounded remote read-only checks")
    p.set_defaults(func=cmd_output_preflight)

    p = sub.add_parser("output-prepare")
    p.add_argument("--run")
    p.add_argument("--correction-id", help="use one append-only corrected output authorization")
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_output_prepare)

    p = sub.add_parser("output-recovery-request")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--failed-attempt-id", required=True)
    p.add_argument("--expected-owner", required=True)
    p.add_argument("--requested-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_output_recovery_request)

    p = sub.add_parser("output-recovery-authorize")
    p.add_argument("--run")
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--authorized-at")
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_output_recovery_authorize)

    p = sub.add_parser("output-recover")
    p.add_argument("--run")
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_output_recover)

    p = sub.add_parser("scheduler-validate")
    p.add_argument("--run")
    p.add_argument("--validation-id", default="scheduler-test-only-002")
    p.add_argument("--live", action="store_true", help="invoke only sbatch --test-only through stdin")
    p.set_defaults(func=cmd_scheduler_validate)

    p = sub.add_parser(
        "p0b-scheduler-validate",
        help="validate one immutable P0-B independent-worker script with sbatch --test-only",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--readiness-revision", required=True)
    p.add_argument("--validation-id", required=True)
    p.add_argument("--live", action="store_true", help="invoke only sbatch --test-only through stdin")
    p.set_defaults(func=cmd_p0b_scheduler_validate)

    p = sub.add_parser(
        "p0b-output-request",
        help="create a run-bound P0-B output/log directory preparation request",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--readiness-revision", required=True)
    p.add_argument("--scheduler-validation-id", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--approved-project-root", required=True)
    p.add_argument("--requested-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_p0b_output_request)

    p = sub.add_parser(
        "p0b-output-authorize",
        help="record the separate human decision for P0-B output preparation",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_p0b_output_authorize)

    p = sub.add_parser(
        "p0b-output-preflight",
        help="run only the P0-B bounded remote read-only output preflight",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_p0b_output_preflight)

    p = sub.add_parser(
        "p0b-output-prepare",
        help="prepare only the authorized P0-B output and log directories",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_p0b_output_prepare)

    p = sub.add_parser(
        "p0b-output-verify",
        help="verify prepared P0-B output and log directories read-only",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.add_argument("--verification-id", required=True)
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_p0b_output_verify)

    p = sub.add_parser(
        "p0b-output-readiness",
        help="reconcile P0-B output and scheduler evidence locally",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--readiness-revision", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.add_argument("--verification-id", required=True)
    p.add_argument("--assessment-id", required=True)
    p.set_defaults(func=cmd_p0b_output_readiness)

    p = sub.add_parser(
        "runtime-validation-request",
        help="create a generic governed one-node compute-runtime validation request",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--readiness-revision", required=True)
    p.add_argument("--scheduler-validation-id", required=True)
    p.add_argument("--output-readiness-path")
    p.add_argument("--runtime-output-directory", required=True)
    p.add_argument("--runtime-log-directory", required=True)
    p.add_argument("--walltime", required=True, help="short operator-reviewed walltime, e.g. 00:10:00")
    p.add_argument("--request-id", required=True)
    p.add_argument("--requested-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_runtime_validation_request)

    p = sub.add_parser(
        "runtime-validation-authorize",
        help="record the separate human decision for a compute-node runtime test",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--authorization-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_runtime_validation_authorize)

    p = sub.add_parser(
        "runtime-output-request",
        help="create generic output governance bound to a runtime-validation request",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--runtime-request-id", required=True)
    p.add_argument("--output-request-id", required=True)
    p.add_argument("--approved-project-root", required=True)
    p.add_argument("--requested-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_runtime_output_request)

    p = sub.add_parser(
        "runtime-output-authorize",
        help="record separate human authorization for runtime smoke directories",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--runtime-request-id", required=True)
    p.add_argument("--output-request-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_runtime_output_authorize)

    p = sub.add_parser(
        "runtime-output-preflight",
        help="run live read-only preflight for runtime smoke directories",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--runtime-request-id", required=True)
    p.add_argument("--output-request-id", required=True)
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_output_preflight)

    p = sub.add_parser(
        "runtime-output-prepare",
        help="create only authorized runtime smoke directories",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--runtime-request-id", required=True)
    p.add_argument("--output-request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_output_prepare)

    p = sub.add_parser(
        "runtime-output-verify",
        help="independently verify runtime smoke directories read-only",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--runtime-request-id", required=True)
    p.add_argument("--output-request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.add_argument("--verification-id", help="append-only verification revision identifier")
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_output_verify)

    p = sub.add_parser(
        "runtime-validation-preflight",
        help="run read-only target and smoke-output preflight",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--output-request-id", required=True)
    p.add_argument("--output-verification-id", help="versioned runtime-output verification to consume")
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_validation_preflight)

    p = sub.add_parser(
        "runtime-validation-submit",
        help="submit exactly one explicitly authorized runtime-validation job",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--attempt-id", required=True)
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_validation_submit)

    p = sub.add_parser(
        "runtime-validation-reconcile",
        help="reconcile an UNKNOWN runtime submission using read-only Slurm and artifact evidence",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--reconciliation-id", required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--target-timezone", help="IANA timezone for target-local Slurm timestamps")
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_validation_reconcile)

    p = sub.add_parser(
        "runtime-validation-status",
        help="inspect a runtime-validation job using read-only Slurm queries",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--status-id", required=True)
    p.add_argument("--reconciliation-id")
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_validation_status)

    p = sub.add_parser(
        "runtime-validation-verify",
        help="verify compute-node and one-record offline model evidence",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--status-id", required=True)
    p.add_argument("--verification-id", required=True)
    p.add_argument("--reconciliation-id")
    p.add_argument("--live", action="store_true")
    p.set_defaults(func=cmd_runtime_validation_verify)

    p = sub.add_parser(
        "runtime-validation-readiness",
        help="reconcile runtime evidence without changing the base readiness record",
    )
    p.add_argument("--run", required=True)
    p.add_argument("--request-id", required=True)
    p.add_argument("--readiness-revision", required=True)
    p.add_argument("--verification-id", required=True)
    p.add_argument("--reconciliation-id", required=True)
    p.set_defaults(func=cmd_runtime_validation_readiness)

    p = sub.add_parser("final-readiness")
    p.add_argument("--run")
    p.add_argument("--correction-id", help="use one append-only corrected output authorization")
    p.add_argument("--output-attempt-id")
    p.add_argument("--recovery-attempt-id")
    p.set_defaults(func=cmd_final_readiness)

    p = sub.add_parser("final-readiness-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_final_readiness_inspect)

    p = sub.add_parser("final-approval-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_final_approval_inspect)

    p = sub.add_parser("execution-approval-request")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--requested-by", required=True)
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_execution_approval_request)

    p = sub.add_parser("execution-authorize")
    p.add_argument("--run")
    p.add_argument("--authorization-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--authorized-at")
    p.add_argument("--acknowledge-risk", action="append", default=[])
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_execution_authorize)

    p = sub.add_parser("execution-authorization-correction-inspect")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.set_defaults(func=cmd_execution_authorization_correction_inspect)

    p = sub.add_parser("execution-authorize-correction")
    p.add_argument("--run")
    p.add_argument("--request-id", required=True)
    p.add_argument("--correction-id", required=True)
    p.add_argument("--authorization-id", required=True)
    p.add_argument("--decision", choices=("APPROVED", "REJECTED"), required=True)
    p.add_argument("--reviewed-by", required=True)
    p.add_argument("--reviewed-at")
    p.add_argument("--authorized-by", required=True)
    p.add_argument("--authorized-at")
    p.add_argument("--acknowledge-risk", action="append", default=[])
    p.add_argument("--reason", required=True)
    p.set_defaults(func=cmd_execution_authorize_correction)

    p = sub.add_parser("execution-submit")
    p.add_argument("--run")
    p.add_argument("--attempt-id", required=True)
    p.set_defaults(func=cmd_execution_submit)

    p = sub.add_parser("execution-status")
    p.add_argument("--run")
    p.add_argument("--live", action="store_true", help="perform bounded read-only Slurm queries")
    p.add_argument("--job-id")
    p.add_argument("--status-id")
    p.set_defaults(func=cmd_execution_status)

    p = sub.add_parser("execution-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_execution_inspect)

    p = sub.add_parser("execution-results")
    p.add_argument("--run")
    p.add_argument("--live", action="store_true", help="collect bounded read-only result files")
    p.add_argument("--result-id")
    p.set_defaults(func=cmd_execution_results)

    p = sub.add_parser("execution-artifact-verify")
    p.add_argument("--run")
    p.add_argument("--verification-id", required=True)
    p.add_argument("--live", action="store_true", help="perform bounded read-only target artifact verification")
    p.set_defaults(func=cmd_execution_artifact_verify)

    p = sub.add_parser("certify-run")
    p.add_argument("--run")
    p.add_argument("--visibility", choices=("PRIVATE_INTERNAL", "PUBLIC_REDACTED"), default="PRIVATE_INTERNAL")
    p.set_defaults(func=cmd_certify_run)

    p = sub.add_parser("generate-report")
    p.add_argument("--run")
    p.add_argument("--visibility", choices=("PRIVATE_INTERNAL", "PUBLIC_REDACTED"), default="PRIVATE_INTERNAL")
    p.set_defaults(func=cmd_generate_report)

    p = sub.add_parser("report-inspect")
    p.add_argument("--run")
    p.set_defaults(func=cmd_report_inspect)

    p = sub.add_parser(
        "guide",
        help="launch the guided CORA operator console",
        description="Interactive, evidence-transparent operator console. Live governed mode is explicit and never auto-approves actions.",
    )
    p.add_argument("--demo", action="store_true", help="run the deterministic offline P0-A/P0-B/P0-C walkthrough")
    p.add_argument("--offline-fixture", help="explicit local fixture path to validate before the walkthrough")
    p.add_argument("--offline-fresh", action="store_true", help="rehearse a new P0-C run identity using offline evidence gates")
    p.add_argument("--live-read-only", action="store_true", help="enable explicit read-only Kubernetes connection management; no action is automatic")
    p.add_argument("--live-governed", action="store_true", help="explicitly enable a new governed live workflow; connection and every mutation still require separate operator approval")
    p.add_argument("--family", choices=("all", "P0-A", "P0-B", "P0-C", "p0-a", "p0-b", "p0-c"), default="all")
    p.add_argument("--run", help="read-only run identifier for the certified P0-C replay")
    p.add_argument("--plain", action="store_true", help="disable ANSI styling")
    p.add_argument("--no-color", action="store_true", help="disable ANSI styling")
    p.add_argument("--no-interactive", action="store_true", help="render dashboard and exit without reading input")
    p.add_argument("--json", action="store_true", help="emit a machine-readable offline session summary")
    p.add_argument("--transcript", help="exclusive path for an ANSI-stripped local session transcript")
    p.set_defaults(func=cmd_guide)

    p = sub.add_parser(
        "indexed-plan",
        help="compile a local evidence-backed Slurm array plan for fixed independent tasks",
    )
    p.add_argument("--run")
    p.add_argument("--contract")
    p.add_argument("--observation")
    p.add_argument("--completion-evidence")
    p.add_argument("--candidate", required=True)
    p.add_argument("--target-profile", default=str(MN5_PROFILE))
    p.add_argument("--artifact-plan-id", required=True)
    p.add_argument("--account", required=True)
    p.add_argument("--partition", required=True)
    p.add_argument("--qos")
    p.add_argument("--walltime")
    p.add_argument("--output-root", required=True)
    p.add_argument("--singularity-module")
    p.add_argument("--singularity-binary")
    p.add_argument("--plan-output")
    p.add_argument("--script-output")
    p.set_defaults(func=cmd_indexed_plan)

    p = sub.add_parser(
        "indexed-observe",
        help="observe an Indexed Job in explicit offline-fixture or gated read-only live mode",
    )
    source_mode = p.add_mutually_exclusive_group(required=True)
    source_mode.add_argument("--fixture", help="serialized offline Kubernetes object fixture")
    source_mode.add_argument("--live", action="store_true", help="explicitly use the current Kubernetes read API")
    p.add_argument("--allow-live-read-only", action="store_true")
    p.add_argument("--run", required=True)
    p.add_argument("--namespace", required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--cluster-identity", required=True)
    p.add_argument("--task-bindings", required=True)
    p.add_argument("--completion-evidence")
    p.add_argument("--container-reference", required=True)
    p.add_argument("--dataset-identity", required=True)
    p.add_argument("--model-identity", required=True)
    p.add_argument("--source-contract-hash", required=True)
    p.add_argument("--output-root", required=True)
    p.add_argument("--retryable-index", type=int, action="append", default=[])
    p.add_argument("--expected-controller-uid")
    p.add_argument("--expected-controller-generation", type=int)
    p.add_argument("--expected-controller-resource-version")
    p.add_argument("--output")
    p.set_defaults(func=cmd_indexed_observe)

    p = sub.add_parser(
        "indexed-results-verify",
        help="verify local fixed-independent scientific result evidence",
    )
    p.add_argument("--contract", required=True)
    p.add_argument("--results", required=True)
    p.add_argument("--output")
    p.set_defaults(func=cmd_indexed_results_verify)

    p = sub.add_parser("show")
    p.add_argument("--run")
    p.set_defaults(func=cmd_show)

    return root


def main() -> int:
    load_operator_environment()

    args = parser().parse_args()

    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
