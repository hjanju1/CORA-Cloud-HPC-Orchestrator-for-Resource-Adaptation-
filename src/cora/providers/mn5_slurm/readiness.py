"""Post-staging, read-only Slurm plan compilation.

This module compiles a reviewable provider plan from immutable CORA evidence.
It does not discover remote state, create target directories, execute a
container, submit Slurm work, or mutate Kubernetes.
"""

from __future__ import annotations

import ast
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from cora.analysis.semantic import SemanticAnalysisResult
from cora.artifacts.preparation import (
    PreparationAttemptStatus,
    SIFVerificationStatus,
    load_preparation_evidence,
)
from cora.artifacts.staging import (
    StagingAttemptStatus,
    StagingAuthorizationStatus,
    StagingVerificationEvidence,
    authorize_staging_request,
    load_staging_authorization,
    load_staging_authorization_result,
    load_staging_context,
    load_staging_evidence,
    load_staging_request,
)
from cora.core.canonical import assert_blueprint_hash, sha256_digest
from cora.core.enums import ArtifactAction, CandidateFamily, ExecutionMode
from cora.core.models import (
    ArtifactManifest,
    CloudWorkloadSnapshot,
    ExecutionBlueprint,
    TargetCapabilityPassport,
    require_sha256,
    require_utc,
)
from cora.governance.models import CandidateReviewPacket
from cora.providers.mn5_slurm.artifacts import ArtifactMaterializationItem, ArtifactMaterializationPlan
from cora.providers.mn5_slurm.models import (
    ContainerLaunchContract,
    DistributedEnvironmentContract,
    DistributedEnvironmentVariable,
    MN5ProviderConfig,
    ProviderExecutionPlan,
    ProviderValidationReport,
    ValidationStatus,
)
from cora.providers.mn5_slurm.provider import MN5SlurmProvider
from cora.providers.mn5_slurm.validation import validate_provider_execution_plan, validate_rendered_script


class ReadinessValidationError(ValueError):
    """Frozen evidence cannot be safely compiled into a target plan."""


class ReadinessCheck(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    passed: bool
    message: str = Field(min_length=1)
    evidence: tuple[str, ...] = ()


class ReadinessFinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    code: str = Field(min_length=1)
    severity: str = Field(min_length=1)
    message: str = Field(min_length=1)
    evidence: tuple[str, ...] = ()


class SourceTrainingContract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    image_reference: str = Field(min_length=1)
    image_manifest_digest: str = Field(min_length=1)
    source_command: tuple[str, ...]
    source_arguments: tuple[str, ...]
    entrypoint: tuple[str, ...]
    dataset_identity: str = Field(min_length=1)
    dataset_path: str = Field(min_length=1)
    dataset_sha256: str = Field(min_length=64, max_length=64)
    dataset_generation_seed: int
    dataset_record_count: int = Field(ge=1)
    model_id: str = Field(min_length=1)
    model_revision: str = Field(min_length=1)
    model_config_sha256: str = Field(min_length=64, max_length=64)
    model_weight_sha256: str = Field(min_length=64, max_length=64)
    rank_count: int = Field(ge=1)
    world_size: int = Field(ge=1)
    backend: str = Field(min_length=1)
    device: str = Field(min_length=1)
    cpu_request_per_rank: int = Field(ge=1)
    memory_request_per_rank: str = Field(min_length=1)
    cpu_limit_per_rank: int = Field(ge=1)
    memory_limit_per_rank: str = Field(min_length=1)
    seed: int
    training_steps: int = Field(ge=1)
    micro_batch_size: int = Field(ge=1)
    sequence_length: int = Field(ge=1)
    learning_rate: float = Field(gt=0)
    cpu_threads: int = Field(ge=1)
    interop_threads: int = Field(ge=1)
    dist_timeout_seconds: int = Field(ge=1)
    hold_seconds: int = Field(ge=0)
    sync_tolerance: float = Field(gt=0)
    output_path: str = Field(min_length=1)
    source_rendezvous_address: str = Field(min_length=1)
    source_rendezvous_port: int = Field(ge=1024, le=65535)
    source_evidence: tuple[str, ...] = ()

    _sha_dataset = field_validator("dataset_sha256")(require_sha256)
    _sha_config = field_validator("model_config_sha256")(require_sha256)
    _sha_weight = field_validator("model_weight_sha256")(require_sha256)


class ArtifactBinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    artifact_manifest_id: str = Field(min_length=1)
    artifact_resolution_plan_id: str = Field(min_length=1)
    source_artifact_id: str = Field(min_length=1)
    conversion_attempt_id: str = Field(min_length=1)
    staging_attempt_id: str = Field(min_length=1)
    staging_request_id: str = Field(min_length=1)
    staging_request_hash: str = Field(min_length=64, max_length=64)
    source_sif_sha256: str = Field(min_length=64, max_length=64)
    target_sif_sha256: str = Field(min_length=64, max_length=64)
    target_sif_path: str = Field(min_length=1)
    target_platform: str = Field(min_length=1)
    target_identity: str = Field(min_length=1)
    target_runtime_module: str = Field(min_length=1)
    target_runtime_version: str = Field(min_length=1)
    conversion_status: str = Field(min_length=1)
    staging_status: str = Field(min_length=1)
    target_verification_status: str = Field(min_length=1)

    _sha_request = field_validator("staging_request_hash")(require_sha256)
    _sha_source = field_validator("source_sif_sha256")(require_sha256)
    _sha_target = field_validator("target_sif_sha256")(require_sha256)


class PostStagingReadiness(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.post-staging-readiness/v1"
    readiness_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    candidate_id: str = Field(min_length=1)
    original_blueprint_id: str = Field(min_length=1)
    original_blueprint_hash: str = Field(min_length=64, max_length=64)
    selected_candidate_family: str = Field(min_length=1)
    historical_blueprint_readiness: str = Field(min_length=1)
    current_artifact_readiness: str = Field(min_length=1)
    slurm_plan_validation: str = Field(min_length=1)
    scheduler_eligibility: str = Field(min_length=1)
    execution_readiness: str = Field(min_length=1)
    plan_review_status: str = Field(min_length=1)
    execution_authorization_status: str = Field(min_length=1)
    artifact_binding: ArtifactBinding
    source_contract: SourceTrainingContract
    provider_plan_id: str = Field(min_length=1)
    rendered_script_sha256: str | None = None
    checks: tuple[ReadinessCheck, ...] = ()
    findings: tuple[ReadinessFinding, ...] = ()
    target_capability_passport_id: str = Field(min_length=1)
    target_capability_provenance: tuple[str, ...] = ()
    created_at: datetime
    canonical_hash: str | None = None

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha_blueprint = field_validator("original_blueprint_hash")(require_sha256)
    _sha_script = field_validator("rendered_script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


class ExecutionSpecification(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: str = "cora.execution-specification/v1"
    specification_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    original_blueprint_id: str = Field(min_length=1)
    original_blueprint_hash: str = Field(min_length=64, max_length=64)
    candidate_id: str = Field(min_length=1)
    candidate_family: str = Field(min_length=1)
    readiness_id: str = Field(min_length=1)
    readiness_hash: str = Field(min_length=64, max_length=64)
    source_contract: SourceTrainingContract
    artifact_binding: ArtifactBinding
    provider_validation_report: ProviderValidationReport
    provider_execution_plan: ProviderExecutionPlan
    provider_plan_validation_findings: tuple[str, ...] = ()
    rendered_script_sha256: str = Field(min_length=64, max_length=64)
    script_reference: str = Field(min_length=1)
    scheduler_configuration: dict[str, Any] = Field(default_factory=dict)
    output_locations: dict[str, str] = Field(default_factory=dict)
    scientific_invariant_checks: tuple[ReadinessCheck, ...] = ()
    readiness_findings: tuple[ReadinessFinding, ...] = ()
    execution_readiness: str = Field(min_length=1)
    plan_review_status: str = Field(min_length=1)
    execution_authorization_status: str = Field(min_length=1)
    no_remote_writes: bool = True
    no_slurm_submission: bool = True
    no_kubernetes_mutation: bool = True
    created_at: datetime
    canonical_hash: str | None = None

    _utc_created_at = field_validator("created_at")(require_utc)
    _sha_blueprint = field_validator("original_blueprint_hash")(require_sha256)
    _sha_readiness = field_validator("readiness_hash")(require_sha256)
    _sha_script = field_validator("rendered_script_sha256")(require_sha256)
    _sha_canonical = field_validator("canonical_hash")(require_sha256)


def canonical_hash(value: BaseModel) -> str:
    return sha256_digest(value.model_dump(mode="python", exclude={"canonical_hash"}))


def assert_canonical_hash(value: BaseModel) -> None:
    observed = getattr(value, "canonical_hash", None)
    expected = canonical_hash(value)
    if observed != expected:
        raise ReadinessValidationError(f"canonical hash mismatch: expected {expected}, got {observed}")


def execution_semantic_payload(value: PostStagingReadiness) -> dict[str, Any]:
    """Return execution-relevant readiness fields for deterministic comparison.

    Full record integrity remains protected by ``canonical_hash``.  Semantic
    equivalence excludes only volatile/provenance-only values: assessment time,
    and human-readable evidence locator arrays.  Run, candidate, blueprint,
    artifact, resource, scientific-contract, plan, and finding status fields
    remain part of this payload.
    """

    payload = value.model_dump(mode="python", exclude={"canonical_hash"})
    payload.pop("created_at", None)
    for key in ("checks", "findings"):
        for item in payload.get(key, ()):
            item.pop("evidence", None)
    payload.get("source_contract", {}).pop("source_evidence", None)
    payload.pop("target_capability_provenance", None)
    return payload


def execution_semantic_hash(value: PostStagingReadiness) -> str:
    return sha256_digest(execution_semantic_payload(value))


def execution_semantically_equivalent(left: PostStagingReadiness, right: PostStagingReadiness) -> bool:
    return execution_semantic_payload(left) == execution_semantic_payload(right)


def bind_specification_to_stored_readiness(
    specification: ExecutionSpecification,
    stored_readiness: PostStagingReadiness,
    regenerated_readiness: PostStagingReadiness,
) -> ExecutionSpecification:
    """Bind a plan to immutable readiness after integrity/equivalence checks."""

    if regenerated_readiness.canonical_hash == stored_readiness.canonical_hash:
        return specification
    if not execution_semantically_equivalent(stored_readiness, regenerated_readiness):
        raise ReadinessValidationError("POST_STAGING_READINESS_CHANGED: execution-relevant fields differ")
    bound = specification.model_copy(update={
        "readiness_id": stored_readiness.readiness_id,
        "readiness_hash": stored_readiness.canonical_hash,
        "readiness_findings": stored_readiness.findings,
        "canonical_hash": None,
    })
    return bound.model_copy(update={"canonical_hash": canonical_hash(bound)})


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ReadinessValidationError(f"invalid JSON evidence: {path}") from exc


def _require(path: Path) -> Path:
    if not path.is_file():
        raise ReadinessValidationError(f"required evidence missing: {path}")
    return path


def _resolve_conversion_attempt_id(run_path: Path, requested: str | None) -> str:
    """Resolve one successful conversion from this run, never another run."""

    if requested is not None:
        return requested
    root = run_path / "artifact-preparation"
    candidates: list[str] = []
    for child in sorted(root.iterdir()) if root.is_dir() else ():
        if not child.is_dir() or not (child / "preparation-evidence.json").is_file():
            continue
        evidence = load_preparation_evidence(run_path, child.name)
        if evidence.status is PreparationAttemptStatus.SUCCEEDED and evidence.sif_verification is SIFVerificationStatus.PASS:
            candidates.append(evidence.attempt_id)
    if len(candidates) != 1:
        raise ReadinessValidationError(
            "conversion attempt is ambiguous or missing; provide --conversion-attempt-id explicitly"
        )
    return candidates[0]


def _resolve_staging_attempt_id(run_path: Path, requested: str | None, conversion_attempt_id: str) -> str:
    """Resolve one successful staging attempt bound to the selected conversion."""

    if requested is not None:
        return requested
    root = run_path / "artifact-staging"
    candidates: list[str] = []
    for child in sorted(root.iterdir()) if root.is_dir() else ():
        if not child.is_dir() or not (child / "staging-evidence.json").is_file():
            continue
        evidence = load_staging_evidence(run_path, child.name)
        if (
            evidence.status is StagingAttemptStatus.SUCCEEDED
            and evidence.source_conversion_attempt_id == conversion_attempt_id
        ):
            candidates.append(evidence.attempt_id)
    if len(candidates) != 1:
        raise ReadinessValidationError(
            "staging attempt is ambiguous or missing; provide --staging-attempt-id explicitly"
        )
    return candidates[0]


def _parse_source_default(node: ast.AST, constants: dict[str, Any]) -> Any:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name) and node.id in constants:
        return constants[node.id]
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        return -_parse_source_default(node.operand, constants)
    if isinstance(node, ast.Call):
        name = node.func.id if isinstance(node.func, ast.Name) else None
        attr = node.func.attr if isinstance(node.func, ast.Attribute) else None
        if name == "_env_int" and len(node.args) >= 2:
            return _parse_source_default(node.args[1], constants)
        if attr == "get" and isinstance(node.func.value, ast.Attribute) and node.func.value.attr == "environ":
            return _parse_source_default(node.args[1], constants) if len(node.args) >= 2 else None
        if name in {"float", "int", "str"} and node.args:
            value = _parse_source_default(node.args[0], constants)
            return {"float": float, "int": int, "str": str}[name](value)
    raise ReadinessValidationError(f"unsupported source default expression: {ast.dump(node)}")


def _source_defaults(source_file: Path) -> dict[str, Any]:
    tree = ast.parse(source_file.read_text(encoding="utf-8"), filename=str(source_file))
    constants: dict[str, Any] = {}
    for item in tree.body:
        if isinstance(item, ast.Assign) and len(item.targets) == 1 and isinstance(item.targets[0], ast.Name):
            try:
                constants[item.targets[0].id] = _parse_source_default(item.value, constants)
            except ReadinessValidationError:
                pass
    defaults: dict[str, Any] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute) or node.func.attr != "add_argument":
            continue
        if not node.args or not isinstance(node.args[0], ast.Constant):
            continue
        option = str(node.args[0].value).lstrip("-").replace("-", "_")
        for keyword in node.keywords:
            if keyword.arg == "default":
                defaults[option] = _parse_source_default(keyword.value, constants)
    return defaults


def _docker_env(dockerfile: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in dockerfile.read_text(encoding="utf-8").splitlines():
        match = re.match(r"\s*([A-Z][A-Z0-9_]*)=([^\\\s]+)", raw)
        if match:
            values[match.group(1)] = match.group(2).strip('"')
    return values


def _load_source_contract(
    repo_root: Path,
    snapshot: CloudWorkloadSnapshot,
    oci: dict[str, Any],
    oci_evidence_reference: str,
    bundle_root: Path | None = None,
) -> SourceTrainingContract:
    bundle = None
    if bundle_root is not None:
        from cora.external_bundle import load_external_bundle

        bundle = load_external_bundle(bundle_root)
    if bundle is not None:
        source_file = bundle.path("source_file")
        dockerfile = bundle.path("dockerfile")
        manifest_file = bundle.path("model_manifest")
        source_reference = bundle.reference("source_file")
        dockerfile_reference = bundle.reference("dockerfile")
        manifest_reference = bundle.reference("model_manifest")
        dataset_contract_reference = bundle.reference("dataset_contract")
    else:
        source_file = repo_root / "examples" / "distributed_llm" / "app" / "train.py"
        dockerfile = repo_root / "examples" / "distributed_llm" / "docker" / "Dockerfile"
        manifest_file = repo_root / "examples" / "distributed_llm" / "model_manifest.json"
        source_reference = "examples/distributed_llm/app/train.py"
        dockerfile_reference = "examples/distributed_llm/docker/Dockerfile"
        manifest_reference = "examples/distributed_llm/model_manifest.json"
        dataset_contract_reference = "examples/distributed_llm/kubernetes/dataset-configmap.yaml"
    for path in (source_file, dockerfile, manifest_file):
        _require(path)
    defaults = _source_defaults(source_file)
    image = snapshot.container_images[0] if len(snapshot.container_images) == 1 else None
    if image is None:
        raise ReadinessValidationError("source snapshot must contain exactly one application image")
    entrypoint = tuple(oci.get("config", {}).get("config", {}).get("Entrypoint", ()))
    if not entrypoint:
        raise ReadinessValidationError("OCI evidence has no embedded entrypoint")
    docker_env = _docker_env(dockerfile)
    facts_raw = snapshot.source_metadata.get("kubernetes_facts")
    if not facts_raw:
        raise ReadinessValidationError("source snapshot lacks Kubernetes facts")
    try:
        facts = json.loads(facts_raw)
        container = facts["controller"]["containers"][0]
        configmap = facts["config_maps"][0]
    except (KeyError, IndexError, TypeError, json.JSONDecodeError) as exc:
        raise ReadinessValidationError("source Kubernetes facts are incomplete") from exc
    bounded = configmap.get("bounded_content", {})
    model_manifest = _read_json(manifest_file)
    env = snapshot.environment_metadata
    required_env = ("TORCH_DISTRIBUTED_BACKEND", "WORLD_SIZE", "CPU_THREADS", "DIST_TIMEOUT_SECONDS", "HOLD_SECONDS")
    if any(key not in env for key in required_env):
        raise ReadinessValidationError("source snapshot environment is incomplete")
    expected_digest = oci.get("containerd_image_digest")
    if not isinstance(expected_digest, str):
        raise ReadinessValidationError("OCI manifest digest evidence is missing")
    args = defaults
    return SourceTrainingContract(
        image_reference=image,
        image_manifest_digest=expected_digest,
        source_command=snapshot.commands,
        source_arguments=snapshot.arguments,
        entrypoint=entrypoint,
        dataset_identity="sample_train_257.jsonl",
        dataset_path=docker_env.get("DATASET_PATH", "/opt/cora/data/sample_train_257.jsonl"),
        dataset_sha256=str(bounded.get("dataset_sha256", "")),
        dataset_generation_seed=int(bounded.get("dataset_generation_seed")),
        dataset_record_count=int(bounded.get("dataset_record_count")),
        model_id=str(model_manifest["model_id"]),
        model_revision=str(model_manifest["model_revision"]),
        model_config_sha256=str(model_manifest["model_config_sha256"]),
        model_weight_sha256=str(model_manifest["model_weight_sha256"]),
        rank_count=int(env["WORLD_SIZE"]),
        world_size=int(env["WORLD_SIZE"]),
        backend=str(env["TORCH_DISTRIBUTED_BACKEND"]),
        device="cpu",
        cpu_request_per_rank=int(container["resource_requests"]["cpu"]),
        memory_request_per_rank=str(container["resource_requests"]["memory"]),
        cpu_limit_per_rank=int(container["resource_limits"]["cpu"]),
        memory_limit_per_rank=str(container["resource_limits"]["memory"]),
        seed=int(args["seed"]),
        training_steps=int(env.get("MAX_STEPS", args["max_steps"])),
        micro_batch_size=int(env.get("MICRO_BATCH_SIZE", args["micro_batch_size"])),
        sequence_length=int(env.get("SEQUENCE_LENGTH", args["sequence_length"])),
        learning_rate=float(args["learning_rate"]),
        cpu_threads=int(env["CPU_THREADS"]),
        interop_threads=1,
        dist_timeout_seconds=int(env["DIST_TIMEOUT_SECONDS"]),
        hold_seconds=int(env["HOLD_SECONDS"]),
        sync_tolerance=float(args["sync_tolerance"]),
        output_path=docker_env.get("OUTPUT_DIR", "/outputs"),
        source_rendezvous_address=str(env.get("MASTER_ADDR", "")),
        source_rendezvous_port=int(env.get("MASTER_PORT", "29500")),
        source_evidence=(
            "01-source-snapshot.json",
            "01-source-facts.json",
            source_reference,
            dockerfile_reference,
            manifest_reference,
            dataset_contract_reference,
            oci_evidence_reference,
            "04-semantic-analysis.json",
            "02-semantic-revision-check.json",
        ),
    )


def _load_blueprint(run_path: Path) -> ExecutionBlueprint:
    path = _require(run_path / "11-execution-blueprint.json")
    try:
        blueprint = ExecutionBlueprint.model_validate(_read_json(path))
        assert_blueprint_hash(blueprint)
        return blueprint
    except Exception as exc:
        raise ReadinessValidationError("historical execution blueprint is invalid") from exc


def _load_target_report(run_path: Path) -> ProviderValidationReport:
    try:
        return ProviderValidationReport.model_validate(_read_json(_require(run_path / "06-target-validation.json")))
    except Exception as exc:
        raise ReadinessValidationError("target validation evidence is malformed") from exc


def _load_semantic_analysis(run_path: Path) -> SemanticAnalysisResult:
    try:
        analysis = SemanticAnalysisResult.model_validate(
            _read_json(_require(run_path / "04-semantic-analysis.json"))
        )
    except Exception as exc:
        raise ReadinessValidationError("semantic analysis evidence is malformed") from exc
    ir = analysis.workload_ir
    descriptor = ir.parallelism_descriptor
    if (
        analysis.status.value != "COMPLETE"
        or ir.coordination_backend != "GLOO"
        or descriptor.fixture_or_observed_cardinality != 2
        or not ir.requires_rank_topology
        or not ir.requires_coordinated_startup
        or not ir.requires_collective_communication
    ):
        raise ReadinessValidationError(
            "frozen semantic evidence does not describe the selected two-rank Gloo contract"
        )
    return analysis


def _resolve_manifest_evidence(
    repo_root: Path,
    run_path: Path,
    reference: str,
    bundle_root: Path | None = None,
) -> Path:
    """Resolve a manifest-declared evidence reference inside the snapshot.

    Artifact evidence is part of the captured source snapshot.  A compiler may
    not substitute a historical path, follow a symlink, or read a path outside
    the repository/run evidence roots.
    """

    if not reference or "\x00" in reference:
        raise ReadinessValidationError("OCI inspection evidence reference is missing or unsafe")
    raw = Path(reference)
    candidates = (raw,) if raw.is_absolute() else (
        repo_root / raw,
        run_path / raw,
        *((bundle_root / raw,) if bundle_root is not None else ()),
    )
    allowed_roots = (repo_root.resolve(), run_path.resolve())
    if bundle_root is not None:
        allowed_roots = (*allowed_roots, bundle_root.resolve())
    for candidate in candidates:
        if candidate.is_symlink() or not candidate.is_file():
            continue
        resolved = candidate.resolve()
        if not any(resolved == root or root in resolved.parents for root in allowed_roots):
            raise ReadinessValidationError("OCI inspection evidence is outside the captured snapshot")
        return candidate
    raise ReadinessValidationError(f"OCI inspection evidence is unavailable: {reference}")


def _load_oci(
    repo_root: Path,
    run_path: Path,
    manifest: ArtifactManifest,
    bundle_root: Path | None = None,
) -> tuple[dict[str, Any], str]:
    """Load OCI evidence through the active manifest's provenance binding."""

    container = next((item for item in manifest.artifacts if item.artifact_type == "container_image"), None)
    if container is None:
        raise ReadinessValidationError("artifact manifest has no container image")
    references = tuple(
        str(container.metadata[key])
        for key in ("operator_evidence", "embedded_dependency_evidence")
        if container.metadata.get(key)
    )
    if not references:
        raise ReadinessValidationError("artifact manifest has no OCI inspection evidence reference")
    resolved = tuple(
        _resolve_manifest_evidence(repo_root, run_path, reference, bundle_root=bundle_root)
        for reference in references
    )
    if len({path.resolve() for path in resolved}) != 1:
        raise ReadinessValidationError("artifact manifest contains conflicting OCI inspection evidence references")
    path = resolved[0]
    value = _read_json(path)
    if container.metadata.get("containerd_image_manifest_digest") != value.get("containerd_image_digest"):
        raise ReadinessValidationError("OCI manifest digest does not match artifact manifest")
    if not value.get("application_embedded") or not value.get("dataset_embedded") or not value.get("model_embedded"):
        raise ReadinessValidationError("OCI embedded dependency evidence is incomplete")
    try:
        reference = path.resolve().relative_to(repo_root.resolve()).as_posix()
    except ValueError:
        try:
            reference = path.resolve().relative_to(run_path.resolve()).as_posix()
        except ValueError:
            if bundle_root is None:
                raise ReadinessValidationError("OCI inspection evidence is outside the captured roots")
            reference = path.resolve().relative_to(bundle_root.resolve()).as_posix()
    return value, reference


def _artifact_plan(context: Any, target_path: str) -> ArtifactMaterializationPlan:
    source = context.preparation.source_artifact
    item = ArtifactMaterializationItem(
        artifact_id=source.artifact_id,
        logical_name=source.logical_name,
        source_reference=context.conversion.output_sif_path or "",
        digest=context.conversion.output_sif_sha256,
        action=ArtifactAction.CONVERT_CONTAINER,
        target_reference=target_path,
        preconditions=("VERIFIED_CONVERSION", "VERIFIED_STAGING", "TARGET_SIF_VERIFICATION_PASS"),
        integrity_status="VERIFIED_SOURCE_AND_TARGET_SHA256",
        status="RESOLVED",
    )
    return ArtifactMaterializationPlan(
        plan_id=f"post-staging-artifact-plan-{context.conversion.attempt_id}",
        target_id="mn5",
        items=(item,),
        status="RESOLVED",
        unresolved_artifacts=(),
        source_container_materialization="AVAILABLE_AND_VERIFIED",
        target_staging_root=str(Path(target_path).parent),
        created_at=context.conversion.conversion_finished_at,
    )


def _distributed_contract() -> DistributedEnvironmentContract:
    return DistributedEnvironmentContract(variables=(
        DistributedEnvironmentVariable(logical_name="rendezvous_host", source="MASTER_ADDR", scope="JOB", target_name="MASTER_ADDR"),
        DistributedEnvironmentVariable(logical_name="rendezvous_port", source="MASTER_PORT", scope="JOB", target_name="MASTER_PORT"),
        DistributedEnvironmentVariable(logical_name="world_size", source="SLURM_NTASKS", scope="TASK", target_name="WORLD_SIZE"),
        DistributedEnvironmentVariable(logical_name="global_rank", source="SLURM_PROCID", scope="TASK", target_name="RANK"),
        DistributedEnvironmentVariable(logical_name="local_rank", source="SLURM_LOCALID", scope="TASK", target_name="LOCAL_RANK"),
    ))


def _execution_arguments(contract: SourceTrainingContract, model_path: str) -> tuple[str, ...]:
    return (
        "--model-dir", model_path,
        "--model-manifest", "/opt/cora/model_manifest.json",
        "--dataset", contract.dataset_path,
        "--output-dir", contract.output_path,
        "--backend", contract.backend,
        "--seed", str(contract.seed),
        "--max-steps", str(contract.training_steps),
        "--micro-batch-size", str(contract.micro_batch_size),
        "--sequence-length", str(contract.sequence_length),
        "--learning-rate", str(contract.learning_rate),
        "--cpu-threads", str(contract.cpu_threads),
        "--dist-timeout-seconds", str(contract.dist_timeout_seconds),
        "--hold-seconds", str(contract.hold_seconds),
        "--sync-tolerance", str(contract.sync_tolerance),
    )


def _checks(contract: SourceTrainingContract, blueprint: ExecutionBlueprint, plan: ProviderExecutionPlan, artifact: ArtifactBinding, semantic: SemanticAnalysisResult) -> tuple[ReadinessCheck, ...]:
    return (
        ReadinessCheck(name="selected_candidate", passed=blueprint.selected_candidate.candidate_id == plan.candidate_id, message="selected candidate remains bound to the provider plan", evidence=(blueprint.blueprint_id,)),
        ReadinessCheck(name="two_rank_topology", passed=(plan.nodes, plan.tasks, plan.tasks_per_node, plan.rank_count) == (1, 2, 2, 2), message="one node, two tasks, two tasks per node, two application ranks", evidence=("11-candidate-selection.json", "08-architecture-candidates.json")),
        ReadinessCheck(name="source_training_parameters", passed=(contract.backend, contract.training_steps, contract.micro_batch_size, contract.sequence_length, contract.cpu_threads) == ("gloo", 12, 1, 128, 4), message="scientific training parameters match frozen source evidence", evidence=contract.source_evidence),
        ReadinessCheck(name="semantic_contract", passed=semantic.status.value == "COMPLETE", message="frozen semantic analysis confirms coordinated collective Gloo ranks", evidence=("04-semantic-analysis.json", "02-semantic-revision-check.json")),
        ReadinessCheck(name="container_binding", passed=artifact.target_sif_sha256 == artifact.source_sif_sha256 and artifact.target_verification_status == "PASS", message="target SIF is the verified conversion output", evidence=(artifact.target_sif_path,)),
        ReadinessCheck(name="distributed_environment", passed=all(item.target_name in {"MASTER_ADDR", "MASTER_PORT", "WORLD_SIZE", "RANK", "LOCAL_RANK"} for item in (plan.container_launch_contract.distributed_environment.variables if plan.container_launch_contract and plan.container_launch_contract.distributed_environment else ())), message="each task receives explicit rendezvous and rank variables", evidence=("src/cora/providers/mn5_slurm/renderer.py",)),
    )


def compile_post_staging(
    run_path: Path,
    *,
    repo_root: Path,
    conversion_attempt_id: str | None = None,
    staging_attempt_id: str | None = None,
    walltime: str | None = None,
    bundle_root: Path | None = None,
    created_at: datetime | None = None,
) -> tuple[PostStagingReadiness, ExecutionSpecification, str]:
    """Compile a plan from the active run without contacting either platform."""

    run_path = run_path.resolve()
    now = created_at or datetime.now(timezone.utc)
    conversion_attempt_id = _resolve_conversion_attempt_id(run_path, conversion_attempt_id)
    context = load_staging_context(run_path, conversion_attempt_id)
    staging_attempt_id = _resolve_staging_attempt_id(run_path, staging_attempt_id, context.conversion.attempt_id)
    blueprint = _load_blueprint(run_path)
    semantic = _load_semantic_analysis(run_path)
    # The blueprint is run-scoped evidence.  Its canonical hash must be
    # validated, but a post-staging compiler must not require the hash from a
    # previously certified demonstration run.
    try:
        assert_blueprint_hash(blueprint)
    except Exception as exc:
        raise ReadinessValidationError("current execution blueprint canonical hash is invalid") from exc
    if context.preparation.run_id != run_path.name:
        raise ReadinessValidationError("post-staging context/run binding mismatch")
    if blueprint.blueprint_id != context.preparation.blueprint.blueprint_id:
        raise ReadinessValidationError("post-staging blueprint identity mismatch")
    if blueprint.canonical_hash != context.preparation.blueprint.canonical_hash:
        raise ReadinessValidationError("post-staging blueprint hash mismatch")
    if blueprint.selected_candidate.candidate_id != context.preparation.selection.selected_candidate_id:
        raise ReadinessValidationError("post-staging candidate selection mismatch")
    if blueprint.execution_mode is not ExecutionMode.EXECUTION:
        raise ReadinessValidationError("post-staging compilation requires execution-mode blueprint evidence")
    candidate = blueprint.selected_candidate
    if candidate.candidate_family is not CandidateFamily.COORDINATED_MULTI_RANK:
        raise ReadinessValidationError("selected candidate is not COORDINATED_MULTI_RANK")
    if candidate.rank_count != 2 or candidate.scheduler_units != 1 or candidate.tasks_per_node != 2:
        raise ReadinessValidationError("selected candidate topology is not the approved two-rank coordinated topology")

    manifest = ArtifactManifest.model_validate(_read_json(_require(run_path / "05-artifact-manifest.json")))
    target = TargetCapabilityPassport.model_validate(_read_json(_require(run_path / "06-target-capability-passport.json")))
    snapshot = CloudWorkloadSnapshot.model_validate(_read_json(_require(run_path / "01-source-snapshot.json")))
    report = _load_target_report(run_path)
    oci, oci_evidence_reference = _load_oci(repo_root, run_path, manifest, bundle_root=bundle_root)
    source_contract = _load_source_contract(
        repo_root,
        snapshot,
        oci,
        oci_evidence_reference,
        bundle_root=bundle_root,
    )
    conversion = load_preparation_evidence(run_path, context.conversion.attempt_id)
    request = load_staging_request(run_path)
    authorization = load_staging_authorization(run_path)
    authorization_result = load_staging_authorization_result(run_path)
    reevaluated_authorization = authorize_staging_request(context, request, authorization)
    staging = load_staging_evidence(run_path, staging_attempt_id)
    verification_path = run_path / "artifact-staging" / staging_attempt_id / "target-verification.json"
    verification = StagingVerificationEvidence.model_validate(_read_json(_require(verification_path)))
    if conversion.status is not PreparationAttemptStatus.SUCCEEDED or conversion.sif_verification is not SIFVerificationStatus.PASS:
        raise ReadinessValidationError("successful verified conversion evidence is required")
    if staging.status is not StagingAttemptStatus.SUCCEEDED or verification.status.value != "PASS":
        raise ReadinessValidationError("successful staging and target verification evidence are required")
    if authorization_result.status is not StagingAuthorizationStatus.AUTHORIZED or reevaluated_authorization != authorization_result or authorization.action_scope != (ArtifactAction.STAGE_PRIVATE,):
        raise ReadinessValidationError("staging authorization is not authorized for exactly STAGE_PRIVATE")
    staging_bindings = {
        "run": staging.run_id == run_path.name,
        "request": staging.staging_request_id == request.staging_request_id,
        "request_hash": staging.staging_request_hash == request.canonical_hash,
        "candidate": staging.candidate_id == blueprint.selected_candidate.candidate_id,
        "blueprint": staging.blueprint_id == blueprint.blueprint_id,
        "blueprint_hash": staging.blueprint_hash == blueprint.canonical_hash,
        "manifest": staging.artifact_manifest_id == context.preparation.manifest.manifest_id,
        "resolution_plan": staging.artifact_resolution_plan_id == context.preparation.resolution_plan.plan_id,
        "conversion": staging.source_conversion_attempt_id == conversion.attempt_id,
        "source_artifact": staging.source_artifact_id == context.preparation.source_artifact.artifact_id,
        "source_sif": staging.source_sif_sha256 == conversion.output_sif_sha256,
        "target": staging.target_identity == request.target_identity,
        "destination": staging.destination_path == request.destination_path,
    }
    if not all(staging_bindings.values()):
        raise ReadinessValidationError(
            "staging evidence binding mismatch: " + ",".join(key for key, passed in staging_bindings.items() if not passed)
        )
    verification_bindings = {
        "run": verification.run_id == run_path.name,
        "attempt": verification.attempt_id == staging.attempt_id,
        "request": verification.staging_request_id == request.staging_request_id,
        "request_hash": verification.staging_request_hash == request.canonical_hash,
        "source_sif": verification.source_sif_sha256 == conversion.output_sif_sha256,
        "destination": verification.destination_path == request.destination_path,
        "target": verification.target_identity == request.target_identity,
    }
    if not all(verification_bindings.values()):
        raise ReadinessValidationError(
            "target verification binding mismatch: " + ",".join(key for key, passed in verification_bindings.items() if not passed)
        )
    if request.canonical_hash != authorization.staging_request_hash or staging.staging_request_hash != request.canonical_hash:
        raise ReadinessValidationError("staging request authorization/evidence hash binding mismatch")
    if conversion.output_sif_sha256 != request.source_sif_sha256 or request.source_sif_sha256 != verification.target_sha256:
        raise ReadinessValidationError("source and target SIF SHA-256 values do not match")
    if staging.destination_path != request.destination_path or verification.destination_path != request.destination_path:
        raise ReadinessValidationError("staging destination binding mismatch")
    if verification.target_runtime_module != "singularity/4.1.5" or "4.1.5" not in verification.target_runtime_version:
        raise ReadinessValidationError("target SingularityCE 4.1.5 verification is missing")
    if request.target_identity != "login.example" or verification.target_identity != request.target_identity:
        raise ReadinessValidationError("target identity binding mismatch")

    target_sif = request.destination_path
    target_run_root = str(Path(target_sif).parent.parent)
    output_reference = f"{target_run_root}/outputs"
    base_config = MN5ProviderConfig.from_environment()
    config = base_config.model_copy(update={
        "host": base_config.host or report.control_endpoint,
        "user": base_config.user or report.authenticated_user,
        "transfer_host": base_config.transfer_host or report.transfer_endpoint,
        "transfer_user": base_config.transfer_user or report.transfer_user,
        "requested_nodes": 1,
        "tasks": source_contract.world_size,
        "tasks_per_node": candidate.tasks_per_node,
        "cpus_per_task": source_contract.cpu_request_per_rank,
        "target_staging_root": target_run_root,
        "output_reference": output_reference,
        "application_command": source_contract.entrypoint,
        "experiment_placement_policy": "SINGLE_NODE_TWO_RANKS",
        "walltime": walltime if walltime is not None else base_config.walltime,
        "account": base_config.account or report.account,
        "partition": base_config.partition or report.default_partition,
        "qos": base_config.qos or report.default_qos,
        "singularity_module": base_config.singularity_module or target.provider_metadata.get("live_singularity_module"),
        "singularity_binary": base_config.singularity_binary or target.provider_metadata.get("live_singularity_binary"),
    })
    if config.account and report.account and config.account != report.account:
        raise ReadinessValidationError("operator account conflicts with target validation evidence")
    if config.partition and report.default_partition and config.partition != report.default_partition:
        raise ReadinessValidationError("operator partition conflicts with target validation evidence")
    if config.qos and report.qos and config.qos not in report.qos:
        raise ReadinessValidationError("operator QoS is not in verified target QoS evidence")
    artifact_plan = _artifact_plan(context, target_sif)
    provider = MN5SlurmProvider(target, config=config)
    provider_plan = provider.prepare(blueprint, artifact_plan, validation_report=report)
    if bundle_root is not None:
        from cora.external_bundle import load_external_bundle

        bundle = load_external_bundle(bundle_root)
        assert bundle is not None
        dockerfile_path = bundle.path("dockerfile")
    else:
        dockerfile_path = repo_root / "examples" / "distributed_llm" / "docker" / "Dockerfile"
    model_path = _docker_env(dockerfile_path).get("MODEL_DIR")
    if not model_path:
        raise ReadinessValidationError("Dockerfile does not provide MODEL_DIR")
    launch = ContainerLaunchContract(
        working_directory="/opt/cora",
        executable=source_contract.entrypoint[0],
        arguments=tuple(source_contract.entrypoint[1:]) + _execution_arguments(source_contract, model_path),
        environment={
            "MODEL_DIR": model_path,
            "MODEL_MANIFEST": "/opt/cora/model_manifest.json",
            "DATASET_PATH": source_contract.dataset_path,
            "OUTPUT_DIR": source_contract.output_path,
            "TORCH_DISTRIBUTED_BACKEND": source_contract.backend,
            "CPU_THREADS": str(source_contract.cpu_threads),
        },
        provenance=("OCI embedded entrypoint", source_contract.source_evidence[2], "frozen source snapshot"),
        distributed_environment=_distributed_contract(),
    )
    provider_plan = provider_plan.model_copy(update={"container_launch_contract": launch})
    plan_findings = tuple(sorted(set(validate_provider_execution_plan(provider_plan))))
    from cora.providers.mn5_slurm.renderer import render_slurm_script
    rendered = render_slurm_script(provider_plan)
    if rendered.status is not ValidationStatus.PASS or rendered.script is None:
        raise ReadinessValidationError("existing MN5 renderer rejected the compiled provider plan")
    script_findings = tuple(sorted(set(validate_rendered_script(rendered.script, provider_plan))))
    if script_findings:
        raise ReadinessValidationError("rendered Slurm script failed validation: " + ",".join(script_findings))
    artifact = ArtifactBinding(
        artifact_manifest_id=context.preparation.manifest.manifest_id,
        artifact_resolution_plan_id=context.preparation.resolution_plan.plan_id,
        source_artifact_id=context.preparation.source_artifact.artifact_id,
        conversion_attempt_id=conversion.attempt_id,
        staging_attempt_id=staging.attempt_id,
        staging_request_id=request.staging_request_id,
        staging_request_hash=request.canonical_hash or "0" * 64,
        source_sif_sha256=conversion.output_sif_sha256 or "0" * 64,
        target_sif_sha256=verification.target_sha256 or "0" * 64,
        target_sif_path=request.destination_path,
        target_platform=request.target_platform,
        target_identity=request.target_identity,
        target_runtime_module=verification.target_runtime_module,
        target_runtime_version=verification.target_runtime_version or "",
        conversion_status=conversion.status.value,
        staging_status=staging.status.value,
        target_verification_status=verification.status.value,
    )
    checks = _checks(source_contract, blueprint, provider_plan, artifact, semantic)
    findings: list[ReadinessFinding] = []
    if "UNAVAILABLE_OR_PERMISSION_DENIED" in " ".join(item.value for item in report.observations if item.capability == "scheduler.sinfo"):
        findings.append(ReadinessFinding(code="NODE_CAPACITY_UNVERIFIED", severity="BLOCKER", message="sinfo node information was permission denied; this is not interpreted as scheduler outage", evidence=("06-target-validation.json",)))
    if config.walltime is None:
        findings.append(ReadinessFinding(code="WALLTIME_POLICY_UNRESOLVED", severity="BLOCKER", message="no approved gpp walltime was supplied or verified; no --time directive is emitted", evidence=("06-target-validation.json", ".cora-operator.env")))
    findings.extend((
        ReadinessFinding(code="TARGET_OUTPUT_DIRECTORY_NOT_VERIFIED", severity="BLOCKER", message="run-specific output directory is planned but was not created or remotely probed in this phase", evidence=(output_reference,)),
        ReadinessFinding(code="COMPUTE_NODE_RUNTIME_UNVERIFIED", severity="BLOCKER", message="SingularityCE was verified on the login/control endpoint only; compute-node runtime remains unverified", evidence=(f"artifact-staging/{staging.attempt_id}/target-verification.json",)),
        ReadinessFinding(code="EXECUTION_AUTHORIZATION_REQUIRED", severity="BLOCKER", message="preparation and staging approvals do not authorize Slurm submission", evidence=("12-preparation-authorization-result.json", "13-staging-authorization-result.json")),
    ))
    readiness = PostStagingReadiness(
        readiness_id=f"post-staging-readiness-{staging.attempt_id}-{provider_plan.candidate_id}",
        run_id=run_path.name,
        candidate_id=provider_plan.candidate_id,
        original_blueprint_id=blueprint.blueprint_id,
        original_blueprint_hash=blueprint.canonical_hash or "0" * 64,
        selected_candidate_family=candidate.candidate_family.value,
        historical_blueprint_readiness=blueprint.execution_readiness,
        current_artifact_readiness="RESOLVED",
        slurm_plan_validation="PASS" if not plan_findings else "BLOCKED",
        scheduler_eligibility="PARTIAL",
        execution_readiness="BLOCKED" if findings or plan_findings else "READY_FOR_REVIEW",
        plan_review_status="READY_FOR_REVIEW",
        execution_authorization_status="NOT_AUTHORIZED",
        artifact_binding=artifact,
        source_contract=source_contract,
        provider_plan_id=f"provider-plan-{staging.attempt_id}-{provider_plan.candidate_id}",
        rendered_script_sha256=rendered.script_sha256,
        checks=checks,
        findings=tuple(findings),
        target_capability_passport_id=target.passport_id,
        target_capability_provenance=target.provenance,
        created_at=now,
    )
    readiness = readiness.model_copy(update={"canonical_hash": canonical_hash(readiness)})
    spec = ExecutionSpecification(
        specification_id=f"execution-spec-{staging.attempt_id}-{provider_plan.candidate_id}",
        run_id=run_path.name,
        original_blueprint_id=blueprint.blueprint_id,
        original_blueprint_hash=blueprint.canonical_hash or "0" * 64,
        candidate_id=provider_plan.candidate_id,
        candidate_family=candidate.candidate_family.value,
        readiness_id=readiness.readiness_id,
        readiness_hash=readiness.canonical_hash or "0" * 64,
        source_contract=source_contract,
        artifact_binding=artifact,
        provider_validation_report=report,
        provider_execution_plan=provider_plan,
        provider_plan_validation_findings=plan_findings,
        rendered_script_sha256=rendered.script_sha256 or "0" * 64,
        script_reference="14-slurm-script.sh",
        scheduler_configuration={
            "account": provider_plan.account,
            "partition": provider_plan.partition,
            "qos": provider_plan.qos,
            "walltime": provider_plan.walltime,
            "qos_source": "CORA_MN5_QOS operator configuration and target validation evidence",
            "walltime_source": "unresolved; no directive emitted" if provider_plan.walltime is None else "operator configuration",
            "nodes": provider_plan.nodes,
            "tasks": provider_plan.tasks,
            "tasks_per_node": provider_plan.tasks_per_node,
            "cpus_per_task": provider_plan.cpus_per_task,
        },
        output_locations={"container_output": output_reference, "slurm_stdout": f"{output_reference}/slurm-%j.out", "slurm_stderr": f"{output_reference}/slurm-%j.err"},
        scientific_invariant_checks=checks,
        readiness_findings=tuple(findings),
        execution_readiness=readiness.execution_readiness,
        plan_review_status=readiness.plan_review_status,
        execution_authorization_status=readiness.execution_authorization_status,
        created_at=now,
    )
    spec = spec.model_copy(update={"canonical_hash": canonical_hash(spec)})
    return readiness, spec, rendered.script


def load_readiness(path: Path) -> PostStagingReadiness:
    value = PostStagingReadiness.model_validate(_read_json(_require(path)))
    assert_canonical_hash(value)
    return value


def load_specification(path: Path) -> ExecutionSpecification:
    value = ExecutionSpecification.model_validate(_read_json(_require(path)))
    assert_canonical_hash(value)
    return value
