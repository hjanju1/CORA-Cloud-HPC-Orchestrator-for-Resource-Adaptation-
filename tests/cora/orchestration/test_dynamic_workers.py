from __future__ import annotations

from datetime import datetime, timezone
import subprocess

import pytest

from cora.artifacts.resolution import ArtifactResolutionItem, ArtifactResolutionPlan, ArtifactResolutionStatus
from cora.capabilities import load_declared_target_profile, normalize_target_capability
from cora.core import (
    ArtifactClass,
    ArtifactDescriptor,
    ArtifactManifest,
    ApplicationParallelismKind,
    CandidateFamily,
    CompletionSemantics,
    CoordinationType,
    DataDistributionKind,
    DecompositionKind,
    DependencyType,
    FailureSemantics,
    HPCArchitectureCandidate,
    ModelDistributionKind,
    ParallelismDescriptor,
    SynchronizationType,
    WorkloadIR,
)
from cora.core.errors import CORAValidationError
from cora.analysis.semantic import SemanticAnalysisResult
from cora.orchestration.dynamic import (
    build_dynamic_assignment_manifest,
    materialize_dynamic_partition,
    materialize_jsonl_input,
    validate_dynamic_assignment_manifest,
)
from cora.providers.mn5_slurm import (
    DynamicWorkerLaunchContract,
    MN5ProviderConfig,
    ValidationStatus,
    compile_dynamic_worker_plan,
    render_dynamic_worker_script,
)
from cora.orchestration.dynamic import verify_dynamic_worker_results


NOW = datetime(2026, 11, 7, tzinfo=timezone.utc)


def _analysis() -> SemanticAnalysisResult:
    return SemanticAnalysisResult(
        snapshot_id="kubernetes:fixture:Job:dynamic",
        status="COMPLETE",
        semantic_class="DYNAMIC_INDEPENDENT",
        workload_ir=WorkloadIR(
            workload_id="kubernetes:fixture:Job:dynamic",
            semantic_class="DYNAMIC_INDEPENDENT",
            execution_class="DYNAMIC_ITEM_PROCESSING",
            decomposition=DecompositionKind.DYNAMIC_ITEMS,
            dependency=DependencyType.INDEPENDENT,
            coordination=CoordinationType.NONE,
            synchronization=SynchronizationType.NONE,
            data_distribution=DataDistributionKind.DYNAMIC_ITEM_STREAM,
            model_distribution=ModelDistributionKind.READ_ONLY_SHARED_MODEL,
            independent_partitionability=True,
            requires_rank_topology=False,
            requires_coordinated_startup=False,
            requires_collective_communication=False,
            completion_semantics=CompletionSemantics.ALL_RUNTIME_ITEMS,
            failure_semantics=FailureSemantics.INDEPENDENT_UNIT_FAILURE_ISOLATED,
            parallelism_descriptor=ParallelismDescriptor(
                decomposition_kind=DecompositionKind.DYNAMIC_ITEMS,
                cardinality_known=False,
                fixture_or_observed_cardinality=None,
                rank_topology_required=False,
                coordinated_startup_required=False,
                collective_communication_required=False,
                coordination_type=CoordinationType.NONE,
                synchronization_type=SynchronizationType.NONE,
            ),
        ),
    )


def _target():
    from pathlib import Path
    root = Path(__file__).parents[3]
    profile = load_declared_target_profile(root / "config" / "targets" / "mn5_declared.yaml")
    return normalize_target_capability(profile, captured_at=NOW).passport.model_copy(update={
        "verification_status": "LIVE_READ_ONLY_VERIFIED",
        "provider_metadata": {
            **normalize_target_capability(profile, captured_at=NOW).passport.provider_metadata,
            "account": "project",
            "default_partition": "gpp",
            "default_qos": "gp_bench",
            "container_runtime_version": "4.1.5",
        },
    })


def _artifact_plan():
    artifact = ArtifactDescriptor(
        artifact_id="container-artifact",
        logical_name="image",
        artifact_type="container_image",
        artifact_class=ArtifactClass.PRIVATE_SOURCE_ONLY,
        uri_or_reference="/tmp/image.sif",
    )
    return ArtifactResolutionPlan(
        plan_id="resolution-dynamic",
        workload_snapshot_id="kubernetes:fixture:Job:dynamic",
        manifest_id="manifest-dynamic",
        items=(ArtifactResolutionItem(
            artifact=artifact,
            classification_status="RESOLVED",
            planned_action="CONVERT_CONTAINER",
            status=ArtifactResolutionStatus.RESOLVED,
            reason="verified",
        ),),
        status=ArtifactResolutionStatus.RESOLVED,
        created_at=NOW,
    )


def _input_and_assignment():
    raw = b"".join((f'{{"id":"item-{i}","prompt":"p"}}\n'.encode() for i in range(7)))
    input_manifest = materialize_jsonl_input(
        raw,
        run_id="run-dynamic",
        source_snapshot_id="kubernetes:fixture:Job:dynamic",
        input_reference="/input/items.jsonl",
        expected_output_id_field="id",
        model_identity="generic-model",
        model_revision="revision",
        created_at=NOW,
    )
    assignment = build_dynamic_assignment_manifest(input_manifest, worker_count=3, created_at=NOW)
    return input_manifest, assignment


def test_dynamic_cardinality_and_assignment_are_materialized_from_input_bytes():
    input_manifest, assignment = _input_and_assignment()
    assert len(input_manifest.items) == 7
    assert input_manifest.input_sha256
    assert [len(worker.item_ids) for worker in assignment.workers] == [3, 2, 2]
    validate_dynamic_assignment_manifest(input_manifest, assignment)
    tampered = assignment.model_copy(update={
        "workers": (assignment.workers[0].model_copy(update={"item_ids": ("item-6",)}),) + assignment.workers[1:]
    })
    with pytest.raises(CORAValidationError):
        validate_dynamic_assignment_manifest(input_manifest, tampered)


def test_dynamic_partition_has_one_logical_unit_per_verified_input():
    input_manifest, _ = _input_and_assignment()
    partition = materialize_dynamic_partition(_analysis(), input_manifest, created_at=NOW)
    assert partition.mode.value == "INDEPENDENT_UNITS"
    assert partition.observed_or_fixture_cardinality == 7
    assert len(partition.logical_units) == 7
    assert partition.logical_units[3].input_reference == "item-3"


def test_dynamic_result_union_requires_complete_disjoint_worker_outputs():
    input_manifest, assignment = _input_and_assignment()
    manifests = []
    for worker in assignment.workers:
        manifests.append({
            "assignment": worker.model_dump(mode="python"),
            "results": [{"id": item, "status": "completed", "generated_text": "ok"} for item in worker.item_ids],
        })
    verified = verify_dynamic_worker_results(input_manifest, assignment, manifests)
    assert verified.passed
    missing = list(manifests)
    missing[0] = {**missing[0], "results": missing[0]["results"][:-1]}
    assert not verify_dynamic_worker_results(input_manifest, assignment, missing).passed


def test_dynamic_plan_and_script_bind_assignment_and_preserve_scientific_parameters():
    input_manifest, assignment = _input_and_assignment()
    candidate = HPCArchitectureCandidate(
        candidate_id="candidate-dynamic",
        candidate_family=CandidateFamily.SINGLE_ALLOCATION_INTERNAL_WORKERS,
        application_parallelism_kind=ApplicationParallelismKind.INTERNAL_WORKERS,
        scheduler_shape="one allocation with deterministic workers",
        scheduler_units=1,
        application_parallelism="explicit worker-index/worker-count",
        rationale="deterministic worker pool",
    )
    target = _target()
    config = MN5ProviderConfig(
        account="project",
        partition="gpp",
        qos="gp_bench",
        walltime="02:00:00",
        requested_nodes=1,
        tasks_per_node=3,
        cpus_per_task=4,
        memory_per_requested_cpu_gb=2.0,
        singularity_binary="/apps/GPP/SINGULARITY/4.1.5/bin/singularity",
        singularity_module="singularity/4.1.5",
    )
    launch = DynamicWorkerLaunchContract(
        executable=("python", "-m", "app.inference"),
        input_container_reference="/input/items.jsonl",
        model_identity="generic-model",
        model_revision="revision",
        batch_size=1,
        max_new_tokens=32,
        seed=20261026,
        threads=4,
        assignment_mode="JSONL_ORDINAL_ADAPTER",
    )
    plan = compile_dynamic_worker_plan(
        run_id="run-dynamic",
        candidate=candidate,
        input_manifest=input_manifest,
        assignment_manifest=assignment,
        artifact_plan=_artifact_plan(),
        target=target,
        config=config,
        launch=launch,
        input_host_reference="/gpfs/project/input/items.jsonl",
        output_reference="/gpfs/project/output/run-dynamic",
        container_reference="/gpfs/project/artifacts/image.sif",
        created_at=NOW,
    )
    assert plan.status is ValidationStatus.PASS
    assert plan.worker_count == 3
    assert plan.input_items == 7
    rendered = render_dynamic_worker_script(plan)
    assert rendered.status is ValidationStatus.PASS
    assert rendered.script_sha256
    assert '"$WORKER_INDEX"' in rendered.script
    assert '"$WORKER_COUNT"' in rendered.script
    assert "20261026" in rendered.script
    assert "partition.py" in rendered.script
    syntax = subprocess.run(
        ["bash", "-n"],
        input=rendered.script,
        text=True,
        capture_output=True,
        check=False,
    )
    assert syntax.returncode == 0, syntax.stderr

    mismatched_launch = launch.model_copy(update={"model_revision": "different"})
    mismatched_plan = compile_dynamic_worker_plan(
        run_id="run-dynamic",
        candidate=candidate,
        input_manifest=input_manifest,
        assignment_manifest=assignment,
        artifact_plan=_artifact_plan(),
        target=target,
        config=config,
        launch=mismatched_launch,
        input_host_reference="/gpfs/project/input/items.jsonl",
        output_reference="/gpfs/project/output/run-dynamic",
        container_reference="/gpfs/project/artifacts/image.sif",
        created_at=NOW,
    )
    assert mismatched_plan.status is ValidationStatus.BLOCKED
    assert "MODEL_REVISION_MISMATCH" in mismatched_plan.blockers


def test_dynamic_materialization_requires_explicit_output_identity():
    with pytest.raises(CORAValidationError, match="output identity"):
        materialize_jsonl_input(
            b'{"id":"one"}\n',
            run_id="run",
            source_snapshot_id="snapshot",
            input_reference="/input.jsonl",
        )


def test_dynamic_input_hash_is_verified_before_cardinality_is_accepted():
    with pytest.raises(CORAValidationError, match="SHA-256 mismatch"):
        materialize_jsonl_input(
            b'{"id":"one"}\n',
            run_id="run",
            source_snapshot_id="snapshot",
            input_reference="/input.jsonl",
            expected_output_id_field="id",
            expected_sha256="a" * 64,
        )


def test_reference_input_cardinality_is_read_from_verified_bytes():
    from pathlib import Path

    root = Path(__file__).parents[3]
    manifest = materialize_jsonl_input(
        root / "tests/fixtures/p0b_sample_prompts_137.jsonl",
        run_id="p0b-offline-validation",
        source_snapshot_id="snapshot-p0b",
        input_reference="/input/sample_prompts_137.jsonl",
        expected_sha256="4ca8b599179ee66f9925d23713791f4167ae5924adc4a4dc8a74fb8b4e2fd0af",
        expected_output_id_field="id",
        model_identity="Qwen/Qwen2.5-0.5B-Instruct",
        model_revision="7ae557604adf67be50417f59c2c2f167def9a775",
    )
    assert len(manifest.items) == 137
    assert manifest.items[0].input_identity
    assert manifest.items[-1].expected_output_identity == manifest.items[-1].input_identity
