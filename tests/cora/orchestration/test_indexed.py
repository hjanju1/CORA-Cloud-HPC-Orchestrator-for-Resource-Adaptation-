from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import os
import subprocess
import sys

import pytest

from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.core import (
    CandidateFamily,
    CloudWorkloadSnapshot,
    ExecutionObjectObservation,
    HPCArchitectureCandidate,
    ParallelismDescriptor,
    SchedulerParallelismKind,
)
from cora.governance import (
    IndexedArraySubmissionAuthorization,
    IndexedArraySubmissionRequest,
    IndexedSubmissionAction,
    indexed_submission_request_hash,
    validate_indexed_submission_authorization,
)
from cora.orchestration import (
    IndexedCompletionRecord,
    IndexedCompletionStatus,
    IndexedExecutionOrigin,
    IndexedTaskSpec,
    IndexedWorkloadContract,
    build_indexed_task_plan,
    build_indexed_contract_from_snapshot,
    indexed_contract_hash,
    verify_indexed_results,
)
from cora.providers.mn5_slurm import (
    IndexedArrayPlanError,
    MN5ProviderConfig,
    compile_indexed_array_plan,
    render_indexed_array_script,
    submit_authorized_indexed_array,
)
from cora.providers.mn5_slurm.models import ValidationStatus


NOW = datetime(2026, 11, 6, 10, 0, tzinfo=timezone.utc)
ROOT = Path(__file__).parents[3]


def _contract(tmp_path: Path, count: int = 8) -> IndexedWorkloadContract:
    input_root = tmp_path / "inputs"
    input_root.mkdir()
    tasks = []
    for index in range(count):
        input_path = input_root / f"shard-{index}.jsonl"
        input_path.write_text(f"input-{index}\n", encoding="utf-8")
        tasks.append(
            IndexedTaskSpec(
                task_index=index,
                logical_task_id=f"logical-{index}",
                input_reference=str(input_path),
                output_relative_path=f"tasks/{index:04d}",
            )
        )
    return IndexedWorkloadContract(
        run_id="offline-p0a-run",
        workload_id="generic-indexed-inference",
        namespace_or_scope="fixture-p0a",
        controller_kind="IndexedJob",
        controller_name="inference",
        task_cardinality=count,
        tasks=tuple(tasks),
        container_reference="/approved/p0a.sif",
        container_sha256="a" * 64,
        dataset_identity="dataset-v1",
        model_identity="minilm-v1",
        source_contract_hash="b" * 64,
        cpu_request="2",
        memory_request="2Gi",
        cpu_limit="2",
        memory_limit="2Gi",
        output_root="/approved/output",
    )


def _target():
    profile = load_declared_target_profile(ROOT / "config" / "targets" / "mn5_declared.yaml")
    return normalize_target_capability(profile, captured_at=NOW).passport.model_copy(
        update={"verification_status": "LIVE_DRY_VALIDATED"}
    )


def _candidate(count: int = 8) -> HPCArchitectureCandidate:
    return HPCArchitectureCandidate(
        candidate_id="candidate-indexed-array",
        candidate_family=CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
        scheduler_parallelism=SchedulerParallelismKind.MULTIPLE_INDEPENDENT_UNITS,
        scheduler_shape="one scheduler array element per logical task",
        scheduler_units=count,
        cpus_per_task=2,
        rationale="independent logical tasks are scheduler-addressable",
    )


def _config() -> MN5ProviderConfig:
    return MN5ProviderConfig(
        account="project",
        partition="gpp",
        qos="gp_bench",
        walltime="01:00:00",
        output_reference="/approved/output",
        singularity_module="singularity/4.1.5",
        singularity_binary="/apps/GPP/SINGULARITY/4.1.5/bin/singularity",
    )


def _record(contract, tmp_path, index, *, origin=IndexedExecutionOrigin.KUBERNETES_SOURCE, status=IndexedCompletionStatus.COMPLETED, verified=True, attempt=1):
    result_path = tmp_path / f"result-{index}-{attempt}.json"
    payload = {
        "status": "PASS",
        "run_id": contract.run_id,
        "workload_id": contract.workload_id,
        "task_index": index,
        "logical_task_id": f"logical-{index}",
        "input_identity": contract.tasks[index].input_reference,
        "dataset_identity": contract.dataset_identity,
        "model_identity": contract.model_identity,
        "contract_hash": indexed_contract_hash(contract),
    }
    result_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    digest = hashlib.sha256(result_path.read_bytes()).hexdigest()
    return IndexedCompletionRecord(
        run_id=contract.run_id,
        workload_id=contract.workload_id,
        task_index=index,
        logical_task_id=f"logical-{index}",
        status=status,
        execution_origin=origin,
        result_path=str(result_path),
        result_sha256=digest,
        input_identity=contract.tasks[index].input_reference,
        dataset_identity=contract.dataset_identity,
        model_identity=contract.model_identity,
        contract_hash=indexed_contract_hash(contract),
        verified=verified,
        attempt=attempt,
        evidence_reference=f"evidence://task/{index}/{attempt}",
    )


@pytest.mark.parametrize("count", [1, 2, 7, 16, 31, 32, 33, 64])
def test_variable_cardinality_is_not_benchmark_hardcoded(tmp_path, count):
    contract = _contract(tmp_path, count)
    plan = build_indexed_task_plan(contract, [])
    assert plan.required_indexes == tuple(range(count))
    assert plan.remaining_indexes == tuple(range(count))
    assert plan.validated_completed_indexes == ()


def test_contract_can_be_built_from_captured_kubernetes_snapshot(tmp_path):
    base = _contract(tmp_path, 2)
    snapshot = CloudWorkloadSnapshot(
        snapshot_id="snapshot-p0a-2",
        source_platform="kubernetes",
        source_adapter="fixture",
        captured_at=NOW,
        workload_identity="generic-indexed-inference",
        namespace_or_scope="fixture-p0a",
        execution_objects=(ExecutionObjectObservation(kind="IndexedJob", name="inference"),),
        resource_requests={"worker/cpu": "2", "worker/memory": "2Gi"},
        resource_limits={"worker/cpu": "2", "worker/memory": "2Gi"},
        parallelism_hints=ParallelismDescriptor(
            decomposition_kind="FIXED_PARTITIONS",
            cardinality_known=True,
            fixture_or_observed_cardinality=2,
            rank_topology_required=False,
            coordinated_startup_required=False,
            collective_communication_required=False,
            coordination_type="NONE",
            synchronization_type="NONE",
        ),
    )
    rebuilt = build_indexed_contract_from_snapshot(
        snapshot,
        run_id="offline-p0a-run-independent",
        tasks=base.tasks,
        container_reference=base.container_reference,
        dataset_identity=base.dataset_identity,
        model_identity=base.model_identity,
        source_contract_hash=base.source_contract_hash,
        output_root=base.output_root,
    )
    assert rebuilt.run_id == "offline-p0a-run-independent"
    assert rebuilt.controller_kind == "IndexedJob"
    assert rebuilt.task_cardinality == 2


def test_completed_work_is_preserved_and_noncontiguous_remaining_tasks_render(tmp_path):
    contract = _contract(tmp_path, 8)
    records = [_record(contract, tmp_path, index) for index in (0, 2, 5)]
    task_plan = build_indexed_task_plan(contract, records)
    assert task_plan.validated_completed_indexes == (0, 2, 5)
    assert task_plan.remaining_indexes == (1, 3, 4, 6, 7)
    candidate = _candidate(8)
    array_plan = compile_indexed_array_plan(
        contract, task_plan, candidate, _target(), _config(), artifact_plan_id="artifact-plan-1"
    )
    assert array_plan.array_indexes == (1, 3, 4, 6, 7)
    rendered = render_indexed_array_script(array_plan)
    assert rendered.status is ValidationStatus.PASS
    assert "#SBATCH --array=1,3,4,6,7" in rendered.script
    assert "0)" not in rendered.script
    assert "SLURM_ARRAY_TASK_ID" in rendered.script
    assert "--containall" in rendered.script
    assert "RETRY_IDENTITY" in rendered.script


def test_all_completed_tasks_do_not_produce_rerun_array(tmp_path):
    contract = _contract(tmp_path, 2)
    task_plan = build_indexed_task_plan(contract, [_record(contract, tmp_path, 0), _record(contract, tmp_path, 1)])
    assert task_plan.remaining_indexes == ()
    array_plan = compile_indexed_array_plan(
        contract, task_plan, _candidate(2), _target(), _config(), artifact_plan_id="artifact-plan-1"
    )
    rendered = render_indexed_array_script(array_plan)
    assert rendered.status is ValidationStatus.BLOCKED
    assert rendered.validation_findings == ("NO_REMAINING_TASKS",)


def test_duplicate_completion_and_cross_run_evidence_block_planning(tmp_path):
    contract = _contract(tmp_path, 2)
    duplicate = [_record(contract, tmp_path, 0, attempt=1), _record(contract, tmp_path, 0, attempt=2)]
    plan = build_indexed_task_plan(contract, duplicate)
    assert plan.status == "BLOCKED"
    assert "DUPLICATE_ACCEPTED_COMPLETION:0" in plan.findings


def test_failed_and_retryable_tasks_remain_distinct(tmp_path):
    contract = _contract(tmp_path, 3)
    failed = _record(contract, tmp_path, 0, status=IndexedCompletionStatus.FAILED, verified=False)
    retryable = _record(contract, tmp_path, 1, status=IndexedCompletionStatus.RETRYABLE, verified=False)
    plan = build_indexed_task_plan(contract, [failed, retryable])
    assert plan.failed_indexes == (0,)
    assert plan.retryable_indexes == (1,)
    assert plan.remaining_indexes == (0, 1, 2)


def test_scientific_verifier_rejects_corrupt_or_missing_results(tmp_path):
    contract = _contract(tmp_path, 2)
    good = _record(contract, tmp_path, 0)
    verification = verify_indexed_results(contract, [good])
    assert verification.status == "BLOCKED"
    assert verification.missing_indexes == (1,)
    good.result_path and Path(good.result_path).write_text("tampered", encoding="utf-8")
    corrupted = verify_indexed_results(contract, [good, _record(contract, tmp_path, 1)])
    assert corrupted.status == "BLOCKED"
    assert any("RESULT_HASH_MISMATCH:0" in item for item in corrupted.findings)


def test_required_aggregation_evidence_is_not_optional(tmp_path):
    base = _contract(tmp_path, 1)
    contract = IndexedWorkloadContract.model_validate(
        base.model_dump(mode="python") | {"aggregation_required": True}
    )
    record = _record(contract, tmp_path, 0)
    verification = verify_indexed_results(contract, [record])
    assert verification.status == "BLOCKED"
    assert verification.aggregate_status == "BLOCKED"
    assert "AGGREGATION_EVIDENCE_REQUIRED" in verification.findings


def test_scientific_verifier_distinguishes_source_and_hpc_results(tmp_path):
    contract = _contract(tmp_path, 2)
    records = [
        _record(contract, tmp_path, 0, origin=IndexedExecutionOrigin.KUBERNETES_SOURCE),
        _record(contract, tmp_path, 1, origin=IndexedExecutionOrigin.SLURM_ARRAY),
    ]
    verification = verify_indexed_results(contract, records)
    assert verification.status == "PASS"
    assert verification.source_completed_indexes == (0,)
    assert verification.hpc_completed_indexes == (1,)


def test_offline_p0a_lifecycle_completes_with_source_and_slurm_coverage(tmp_path):
    contract = _contract(tmp_path, 7)
    source_records = [_record(contract, tmp_path, index) for index in (1, 4)]
    task_plan = build_indexed_task_plan(contract, source_records)
    array_plan = compile_indexed_array_plan(
        contract, task_plan, _candidate(7), _target(), _config(), artifact_plan_id="artifact-plan-e2e"
    )
    rendered = render_indexed_array_script(array_plan)
    assert rendered.status is ValidationStatus.PASS
    hpc_records = [
        _record(contract, tmp_path, index, origin=IndexedExecutionOrigin.SLURM_ARRAY)
        for index in task_plan.remaining_indexes
    ]
    verification = verify_indexed_results(contract, source_records + hpc_records)
    assert verification.status == "PASS"
    assert verification.source_completed_indexes == (1, 4)
    assert verification.hpc_completed_indexes == (0, 2, 3, 5, 6)
    assert verification.missing_indexes == ()
    assert verification.findings == ()


def test_submission_authorization_is_explicit_and_bound():
    request = IndexedArraySubmissionRequest(
        request_id="request-1",
        run_id="offline-p0a-run",
        candidate_id="candidate-indexed-array",
        blueprint_id="blueprint-1",
        blueprint_hash="1" * 64,
        contract_hash="2" * 64,
        task_plan_hash="3" * 64,
        artifact_plan_id="artifact-plan-1",
        container_sha256="4" * 64,
        script_sha256="5" * 64,
        output_root="/approved/output",
        target_id="mn5",
    )
    blocked = validate_indexed_submission_authorization(
        request, None, expected_blueprint_hash="1" * 64, expected_script_sha256="5" * 64
    )
    assert blocked.status == "BLOCKED"
    authorization = IndexedArraySubmissionAuthorization(
        authorization_id="authorization-1",
        request_id=request.request_id,
        request_hash=indexed_submission_request_hash(request),
        decision="APPROVED",
        authorized_by="operator",
        authorized_at=NOW,
        reason="explicit offline fixture approval",
        action_scope=(IndexedSubmissionAction.SUBMIT_INDEXED_ARRAY,),
    )
    allowed = validate_indexed_submission_authorization(
        request, authorization, expected_blueprint_hash="1" * 64, expected_script_sha256="5" * 64
    )
    assert allowed.status == "AUTHORIZED"
    tampered = request.model_copy(update={"script_sha256": "6" * 64})
    assert validate_indexed_submission_authorization(
        tampered, authorization, expected_blueprint_hash="1" * 64, expected_script_sha256="5" * 64
    ).status == "BLOCKED"


def test_unsafe_input_is_rejected(tmp_path):
    with pytest.raises(ValueError):
        IndexedWorkloadContract.model_validate(
            _contract(tmp_path, 1).model_dump(mode="python") | {"output_root": "/approved/../outside"}
        )


def test_array_compilation_rejects_wrong_candidate_family(tmp_path):
    contract = _contract(tmp_path, 1)
    task_plan = build_indexed_task_plan(contract, [])
    candidate = _candidate(1).model_copy(update={"candidate_family": CandidateFamily.GROUPED_INDEPENDENT_UNITS})
    with pytest.raises(IndexedArrayPlanError, match="CANDIDATE_NOT_INDEPENDENT_SCHEDULER_UNITS"):
        compile_indexed_array_plan(contract, task_plan, candidate, _target(), _config(), artifact_plan_id="artifact-plan-1")


def test_array_compilation_rejects_output_root_substitution(tmp_path):
    contract = _contract(tmp_path, 1)
    task_plan = build_indexed_task_plan(contract, [])
    with pytest.raises(IndexedArrayPlanError, match="OUTPUT_ROOT_BINDING_MISMATCH"):
        compile_indexed_array_plan(
            contract,
            task_plan,
            _candidate(1),
            _target(),
            _config().model_copy(update={"output_reference": "/other/output"}),
            artifact_plan_id="artifact-plan-1",
        )


def test_indexed_plan_cli_is_local_and_non_mutating(tmp_path):
    contract = _contract(tmp_path, 1)
    contract_path = tmp_path / "contract.json"
    candidate_path = tmp_path / "candidate.json"
    plan_path = tmp_path / "array-plan.json"
    script_path = tmp_path / "array-script.sh"
    contract_path.write_text(json.dumps(contract.model_dump(mode="json")), encoding="utf-8")
    candidate_path.write_text(json.dumps(_candidate(1).model_dump(mode="json")), encoding="utf-8")
    environment = dict(os.environ)
    environment["PYTHONPATH"] = ".:src"
    result = subprocess.run(
        [
            sys.executable,
            "demo/live/cora_live.py",
            "indexed-plan",
            "--run", contract.run_id,
            "--contract", str(contract_path),
            "--candidate", str(candidate_path),
            "--artifact-plan-id", "artifact-plan-cli",
            "--account", "project",
            "--partition", "gpp",
            "--output-root", contract.output_root,
            "--plan-output", str(plan_path),
            "--script-output", str(script_path),
        ],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr + result.stdout
    assert "REMOTE_WRITES_PERFORMED=NO" in result.stdout
    assert "SLURM_SUBMISSION_ATTEMPTS=0" in result.stdout
    assert plan_path.is_file()
    assert script_path.is_file()


def test_submission_boundary_requires_authorization_and_prevents_duplicate(tmp_path):
    contract = _contract(tmp_path, 1)
    task_plan = build_indexed_task_plan(contract, [])
    array_plan = compile_indexed_array_plan(
        contract, task_plan, _candidate(1), _target(), _config(), artifact_plan_id="artifact-plan-1"
    )
    rendered = render_indexed_array_script(array_plan)
    request = IndexedArraySubmissionRequest(
        request_id="request-indexed-1",
        run_id=contract.run_id,
        candidate_id="candidate-indexed-array",
        blueprint_id="blueprint-1",
        blueprint_hash="1" * 64,
        contract_hash=array_plan.contract_hash,
        task_plan_hash=array_plan.task_plan_hash,
        artifact_plan_id=array_plan.artifact_plan_id,
        container_sha256=array_plan.container_sha256,
        script_sha256=rendered.script_sha256,
        output_root=array_plan.output_root,
        target_id="mn5",
    )

    class FakeActions:
        calls = 0

        def submit_script(self, _script):
            self.calls += 1
            return type("Action", (), {"status": ValidationStatus.PASS, "stdout": "Submitted batch job 123"})()

    fake = FakeActions()
    blocked = submit_authorized_indexed_array(
        array_plan,
        rendered,
        request,
        None,
        expected_blueprint_hash="1" * 64,
        actions=fake,
    )
    assert blocked.status == "BLOCKED"
    assert fake.calls == 0

    authorization = IndexedArraySubmissionAuthorization(
        authorization_id="authorization-indexed-1",
        request_id=request.request_id,
        request_hash=indexed_submission_request_hash(request),
        decision="APPROVED",
        authorized_by="operator",
        authorized_at=NOW,
        reason="explicit fixture decision",
        action_scope=(IndexedSubmissionAction.SUBMIT_INDEXED_ARRAY,),
    )
    submitted = submit_authorized_indexed_array(
        array_plan,
        rendered,
        request,
        authorization,
        expected_blueprint_hash="1" * 64,
        actions=fake,
    )
    assert submitted.status == "SUBMITTED"
    assert submitted.job_id == "123"
    assert fake.calls == 1
    duplicate = submit_authorized_indexed_array(
        array_plan,
        rendered,
        request,
        authorization,
        expected_blueprint_hash="1" * 64,
        actions=fake,
        prior_submission_exists=True,
    )
    assert duplicate.status == "BLOCKED"
    assert "DUPLICATE_SUBMISSION_PREVENTED" in duplicate.findings
    assert fake.calls == 1
