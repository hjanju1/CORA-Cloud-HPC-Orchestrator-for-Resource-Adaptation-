from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.core import CandidateFamily, HPCArchitectureCandidate, SchedulerParallelismKind
from cora.orchestration import (
    IndexedCompletionRecord,
    IndexedCompletionStatus,
    IndexedExecutionOrigin,
    indexed_contract_hash,
)
from cora.providers.mn5_slurm import (
    MN5ProviderConfig,
    compile_indexed_array_plan,
    render_indexed_array_script,
)
from cora.providers.mn5_slurm.models import ValidationStatus
from cora.sources.kubernetes import (
    IndexedObservationError,
    IndexedTaskInputBinding,
    KubernetesDiscoveryRequest,
    KubernetesIndexedJobObserver,
    KubernetesSourceAdapter,
)

from tests.cora.sources.kubernetes.fixture_client import RecordingReadClient
from tests.cora.sources.kubernetes.indexed_fixture import indexed_job_objects


ROOT = Path(__file__).parents[4]


def _request() -> KubernetesDiscoveryRequest:
    return KubernetesDiscoveryRequest(
        namespace="fixture-p0a",
        workload_kind="Job",
        workload_name="p0a-indexed-inference",
    )


def _bindings(count: int = 32) -> tuple[IndexedTaskInputBinding, ...]:
    return tuple(
        IndexedTaskInputBinding(
            task_index=index,
            logical_task_id=f"shard-{index:03d}",
            input_identity=f"dataset://synthetic/indexed/shard-{index:03d}",
            input_reference=f"/mnt/synthetic/indexed/shard-{index:03d}.jsonl",
            expected_output_identity=f"result://p0a/shard-{index:03d}",
            output_relative_path=f"tasks/shard-{index:03d}",
        )
        for index in range(count)
    )


def _observer(payload: dict):
    client = RecordingReadClient(payload)
    return KubernetesIndexedJobObserver(KubernetesSourceAdapter(client))


def _record(observation, tmp_path: Path, index: int, *, run_id: str | None = None, model: str | None = None):
    contract = observation.contract
    result_path = tmp_path / f"result-{index}.json"
    payload = {
        "status": "PASS",
        "run_id": run_id or contract.run_id,
        "workload_id": contract.workload_id,
        "task_index": index,
        "logical_task_id": f"shard-{index:03d}",
        "input_identity": f"dataset://synthetic/indexed/shard-{index:03d}",
        "dataset_identity": contract.dataset_identity,
        "model_identity": model or contract.model_identity,
        "contract_hash": indexed_contract_hash(contract),
        "expected_output_identity": f"result://p0a/shard-{index:03d}",
    }
    result_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    digest = hashlib.sha256(result_path.read_bytes()).hexdigest()
    return IndexedCompletionRecord(
        run_id=run_id or contract.run_id,
        workload_id=contract.workload_id,
        task_index=index,
        logical_task_id=f"shard-{index:03d}",
        status=IndexedCompletionStatus.COMPLETED,
        execution_origin=IndexedExecutionOrigin.KUBERNETES_SOURCE,
        result_path=str(result_path),
        result_sha256=digest,
        expected_output_identity=f"result://p0a/shard-{index:03d}",
        input_identity=f"dataset://synthetic/indexed/shard-{index:03d}",
        dataset_identity=contract.dataset_identity,
        model_identity=model or contract.model_identity,
        contract_hash=indexed_contract_hash(contract),
        verified=True,
        evidence_reference=f"kubernetes://fixture-p0a/{index}",
    )


def _observe(observer, *, completion_records=(), **kwargs):
    return observer.observe(
        _request(),
        run_id="w2a2-offline-run",
        cluster_identity="fixture-cluster",
        task_bindings=_bindings(),
        container_reference="/approved/p0a.sif",
        dataset_identity="private-msmarco-v1",
        model_identity="minilm-v1",
        source_contract_hash="c" * 64,
        output_root="/approved/p0a-output",
        completion_records=completion_records,
        **kwargs,
    )


def test_valid_32_task_indexed_job_excludes_validated_source_work(tmp_path):
    payload = indexed_job_objects(completed=(0, 2, 31), succeeded_pods=(0, 2, 31))
    observer = _observer(payload)
    initial = _observe(observer)
    assert initial.handoff.status == "BLOCKED"
    assert initial.handoff.scientific_unknown_indexes == (0, 2, 31)

    records = tuple(_record(initial, tmp_path, index) for index in (0, 2, 31))
    observed = _observe(observer, completion_records=records)
    assert observed.handoff.status == "READY"
    assert observed.task_plan.validated_completed_indexes == (0, 2, 31)
    assert observed.task_plan.remaining_indexes == tuple(index for index in range(32) if index not in {0, 2, 31})
    assert observed.handoff.eligible_target_indexes == observed.task_plan.remaining_indexes
    assert observed.discovery.facts.controller.provenance.uid == "job-uid-001"
    assert observed.discovery.facts.controller.indexed_completion_mode == "Indexed"

    profile = load_declared_target_profile(ROOT / "config" / "targets" / "mn5_declared.yaml")
    target = normalize_target_capability(profile).passport
    candidate = HPCArchitectureCandidate(
        candidate_id="p0a-array-candidate",
        candidate_family=CandidateFamily.INDEPENDENT_SCHEDULER_UNITS,
        scheduler_parallelism=SchedulerParallelismKind.MULTIPLE_INDEPENDENT_UNITS,
        scheduler_shape="one scheduler array element per logical task",
        scheduler_units=32,
        cpus_per_task=2,
        rationale="fixture independent tasks",
    )
    config = MN5ProviderConfig(account="project", partition="gpp", output_reference="/approved/p0a-output")
    array_plan = compile_indexed_array_plan(
        observed.contract,
        observed.task_plan,
        candidate,
        target,
        config,
        artifact_plan_id="artifact-plan-p0a",
    )
    rendered = render_indexed_array_script(array_plan)
    assert rendered.status is ValidationStatus.PASS
    assert "#SBATCH --array=1,3,4" in rendered.script
    assert "\n  0)\n" not in rendered.script
    assert "\n  31)\n" not in rendered.script


def test_all_indexed_tasks_require_scientific_evidence_before_no_work_state(tmp_path):
    all_indexes = tuple(range(32))
    observer = _observer(indexed_job_objects(completed=all_indexes, succeeded_pods=all_indexes))
    initial = _observe(observer)
    assert initial.handoff.status == "BLOCKED"
    assert initial.task_plan.remaining_indexes == all_indexes
    records = tuple(_record(initial, tmp_path, index) for index in all_indexes)
    observed = _observe(observer, completion_records=records)
    assert observed.handoff.status == "READY"
    assert observed.task_plan.validated_completed_indexes == all_indexes
    assert observed.task_plan.remaining_indexes == ()
    assert observed.handoff.eligible_target_indexes == ()


def test_running_source_task_blocks_handoff_and_array_compilation():
    observer = _observer(indexed_job_objects(running=(3,)))
    observed = _observe(observer)
    assert observed.handoff.status == "BLOCKED"
    assert observed.handoff.active_kubernetes_indexes == (3,)
    assert observed.task_plan.status == "BLOCKED"
    assert "CANDIDATE" not in observed.task_plan.findings


def test_duplicate_pods_and_wrong_owner_block_handoff():
    observer = _observer(indexed_job_objects(duplicate_index=4, wrong_owner_index=5, succeeded_pods=(4, 5)))
    observed = _observe(observer)
    assert observed.handoff.status == "BLOCKED"
    assert 4 in observed.handoff.uncertain_ownership_indexes
    assert 5 in observed.handoff.uncertain_ownership_indexes
    assert any("DUPLICATE_PODS_FOR_INDEX:4" in item for item in observed.handoff.findings)
    assert any("POD_OWNER_MISMATCH" in item for item in observed.handoff.findings)


@pytest.mark.parametrize("completed,failed,running,pending", [
    ((), (), (), ()),
    ((0, 1), (), (), ()),
    ((0, 2, 7), (), (), ()),
    ((), (3,), (), ()),
    ((), (), (4,), ()),
    ((), (), (), (5,)),
])
def test_indexed_states_are_explicit(completed, failed, running, pending):
    observed = _observe(_observer(indexed_job_objects(
        completed=completed,
        failed=failed,
        running=running,
        pending=pending,
        succeeded_pods=completed,
    )))
    states = {item.task_index: item.scientific_status.value for item in observed.task_observations}
    for index in running:
        assert states[index] == "RUNNING"
    for index in pending:
        assert states[index] == "PENDING"
    for index in failed:
        assert states[index] == "FAILED"


def test_missing_mapping_fails_closed():
    observer = _observer(indexed_job_objects(cardinality=4))
    with pytest.raises(IndexedObservationError, match="task-to-input"):
        observer.observe(
            _request(),
            run_id="w2a2-offline-run",
            task_bindings=_bindings(3),
            container_reference="/approved/p0a.sif",
            dataset_identity="private-msmarco-v1",
            model_identity="minilm-v1",
            source_contract_hash="c" * 64,
            output_root="/approved/p0a-output",
        )


def test_non_indexed_job_is_rejected():
    with pytest.raises(IndexedObservationError, match="completionMode=Indexed"):
        _observe(_observer(indexed_job_objects(indexed=False)))


def test_stale_controller_identity_is_rejected():
    with pytest.raises(IndexedObservationError, match="UID changed"):
        _observe(_observer(indexed_job_objects()), expected_controller_uid="different")
    with pytest.raises(IndexedObservationError, match="generation changed"):
        _observe(_observer(indexed_job_objects()), expected_controller_generation=8)
    with pytest.raises(IndexedObservationError, match="resourceVersion changed"):
        _observe(_observer(indexed_job_objects()), expected_controller_resource_version="43")


def test_inconsistent_controller_indexes_are_rejected():
    with pytest.raises(IndexedObservationError, match="outside"):
        _observe(_observer(indexed_job_objects(completed=(99,))))
    with pytest.raises(IndexedObservationError, match="overlap"):
        _observe(_observer(indexed_job_objects(completed=(1,), failed=(1,))))


def test_corrupt_cross_run_and_wrong_scientific_identity_remain_unknown(tmp_path):
    observer = _observer(indexed_job_objects(completed=(0,), succeeded_pods=(0,)))
    initial = _observe(observer)
    cross_run = _record(initial, tmp_path, 0, run_id="other-run")
    observed = _observe(observer, completion_records=(cross_run,))
    assert observed.handoff.status == "BLOCKED"
    assert 0 in observed.handoff.scientific_unknown_indexes
    wrong_model = _record(initial, tmp_path, 0, model="other-model")
    observed_wrong = _observe(observer, completion_records=(wrong_model,))
    assert observed_wrong.handoff.status == "BLOCKED"
    assert any("SCIENTIFIC" in item or "RESULT" in item for item in observed_wrong.handoff.findings)


def test_failed_index_can_be_explicitly_retryable_without_inference():
    observer = _observer(indexed_job_objects(failed=(6,)))
    observed = _observe(observer, retryable_indexes=(6,))
    task = next(item for item in observed.task_observations if item.task_index == 6)
    assert task.scientific_status.value == "RETRYABLE"
    assert 6 in observed.handoff.eligible_target_indexes


def test_api_error_fails_closed():
    class ErrorClient(RecordingReadClient):
        def get_workload(self, namespace, kind, name):
            raise RuntimeError("timeout")

    with pytest.raises(RuntimeError, match="timeout"):
        KubernetesIndexedJobObserver(KubernetesSourceAdapter(ErrorClient(indexed_job_objects()))).observe(
            _request(),
            run_id="w2a2-offline-run",
            task_bindings=_bindings(),
            container_reference="/approved/p0a.sif",
            dataset_identity="private-msmarco-v1",
            model_identity="minilm-v1",
            source_contract_hash="c" * 64,
            output_root="/approved/p0a-output",
        )


def test_indexed_observe_cli_fixture_mode_is_offline(tmp_path):
    fixture = tmp_path / "kubernetes.json"
    bindings = tmp_path / "bindings.json"
    output = tmp_path / "observation.json"
    candidate = tmp_path / "candidate.json"
    plan_output = tmp_path / "plan.json"
    script_output = tmp_path / "script.sh"
    fixture.write_text(json.dumps(indexed_job_objects()), encoding="utf-8")
    bindings.write_text(json.dumps([item.model_dump(mode="json") for item in _bindings()]), encoding="utf-8")
    candidate.write_text(json.dumps({
        "candidate_id": "p0a-array-candidate",
        "candidate_family": "INDEPENDENT_SCHEDULER_UNITS",
        "scheduler_parallelism": "MULTIPLE_INDEPENDENT_UNITS",
        "scheduler_shape": "one scheduler array element per logical task",
        "scheduler_units": 32,
        "cpus_per_task": 2,
        "rationale": "offline fixture candidate",
    }), encoding="utf-8")
    environment = dict(os.environ)
    environment["PYTHONPATH"] = ".:src"
    result = subprocess.run(
        [
            sys.executable,
            "demo/live/cora_live.py",
            "indexed-observe",
            "--fixture", str(fixture),
            "--run", "w2a2-cli-run",
            "--namespace", "fixture-p0a",
            "--name", "p0a-indexed-inference",
            "--cluster-identity", "fixture-cluster",
            "--task-bindings", str(bindings),
            "--container-reference", "/approved/p0a.sif",
            "--dataset-identity", "private-msmarco-v1",
            "--model-identity", "minilm-v1",
            "--source-contract-hash", "c" * 64,
            "--output-root", "/approved/p0a-output",
            "--output", str(output),
        ],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr + result.stdout
    assert "INDEXED_OBSERVATION_STATUS=READY" in result.stdout
    assert "KUBERNETES_MUTATIONS=0" in result.stdout
    assert output.is_file()
    plan = subprocess.run(
        [
            sys.executable,
            "demo/live/cora_live.py",
            "indexed-plan",
            "--run", "w2a2-cli-run",
            "--observation", str(output),
            "--candidate", str(candidate),
            "--artifact-plan-id", "artifact-plan-cli",
            "--account", "project",
            "--partition", "gpp",
            "--output-root", "/approved/p0a-output",
            "--plan-output", str(plan_output),
            "--script-output", str(script_output),
        ],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert plan.returncode == 0, plan.stderr + plan.stdout
    assert "ARRAY_SPEC=0,1,2" in plan.stdout
    assert plan_output.is_file()
    assert script_output.is_file()


def test_indexed_observe_live_mode_requires_explicit_gate(tmp_path):
    environment = dict(os.environ)
    environment["PYTHONPATH"] = ".:src"
    result = subprocess.run(
        [
            sys.executable,
            "demo/live/cora_live.py",
            "indexed-observe",
            "--live",
            "--run", "w2a2-live-gate",
            "--namespace", "fixture-p0a",
            "--name", "p0a-indexed-inference",
            "--cluster-identity", "operator-declared",
            "--task-bindings", str(tmp_path / "missing.json"),
            "--container-reference", "/approved/p0a.sif",
            "--dataset-identity", "private-msmarco-v1",
            "--model-identity", "minilm-v1",
            "--source-contract-hash", "c" * 64,
            "--output-root", "/approved/p0a-output",
        ],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    assert "EXPLICIT_READ_ONLY_GATE" in result.stderr + result.stdout
