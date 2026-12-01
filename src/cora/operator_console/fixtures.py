"""Small deterministic fixture builders used only by the offline console demo."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def fixed_indexed_kubernetes_objects(cardinality: int = 32) -> dict[str, Any]:
    uid = "offline-fixed-job-uid"
    job = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": "offline-indexed-job", "namespace": "offline-fixed", "uid": uid, "resourceVersion": "1", "generation": 1, "labels": {"app": "indexed"}},
        "spec": {"completions": cardinality, "parallelism": 8, "completionMode": "Indexed", "selector": {"matchLabels": {"job-name": "offline-indexed-job"}}, "template": {"metadata": {"labels": {"job-name": "offline-indexed-job"}}, "spec": {"restartPolicy": "Never", "containers": [{"name": "worker", "image": "offline.example/worker@sha256:" + "a" * 64, "command": ["python", "-m", "app.worker"], "resources": {"requests": {"cpu": "2", "memory": "2Gi"}, "limits": {"cpu": "2", "memory": "2Gi"}}}]}}},
        "status": {"completedIndexes": "", "failedIndexes": ""},
    }
    objects: list[dict[str, Any]] = [job]
    for index in range(cardinality):
        objects.append({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": f"offline-indexed-job-{index}", "namespace": "offline-fixed", "uid": f"offline-pod-{index}", "labels": {"job-name": "offline-indexed-job", "batch.kubernetes.io/job-completion-index": str(index)}, "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": "offline-indexed-job", "uid": uid}]},
            "spec": {"nodeName": f"fixture-node-{index % 2}"},
            "status": {"phase": "Pending"},
        })
    return {"objects": objects}


def dynamic_kubernetes_objects() -> dict[str, Any]:
    uid = "offline-dynamic-job-uid"
    return {"objects": [{
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": "offline-dynamic-worker", "namespace": "offline-dynamic", "uid": uid, "labels": {"app": "worker"}},
        "spec": {"completions": 1, "parallelism": 1, "completionMode": "NonIndexed", "selector": {"matchLabels": {"job-name": "offline-dynamic-worker"}}, "template": {"metadata": {"labels": {"job-name": "offline-dynamic-worker"}}, "spec": {"containers": [{"name": "worker", "image": "offline.example/dynamic@sha256:" + "b" * 64}]}}},
        "status": {"succeeded": 1},
    }, {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "offline-dynamic-worker-pod", "namespace": "offline-dynamic", "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": "offline-dynamic-worker", "uid": uid}]},
        "status": {"phase": "Succeeded"},
    }]}


def collective_kubernetes_objects() -> dict[str, Any]:
    return {"objects": [{
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {"name": "offline-collective", "namespace": "offline-collective", "uid": "offline-collective-uid", "labels": {"cora.semantic.family": "COORDINATED_MULTI_RANK"}},
        "spec": {"replicas": 2, "selector": {"matchLabels": {"app": "offline-collective"}}, "template": {"metadata": {"labels": {"app": "offline-collective"}}, "spec": {"containers": [{"name": "trainer", "image": "offline.example/trainer@sha256:" + "c" * 64, "env": [{"name": "WORLD_SIZE", "value": "2"}, {"name": "RANK", "value": "0"}, {"name": "BACKEND", "value": "gloo"}]}]}}},
        "status": {"readyReplicas": 2},
    }]}


def write_fixed_backend_fixture(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    fixture = root / "fixed-kubernetes.json"
    bindings = root / "fixed-bindings.json"
    output = root / "fixed-observation.json"
    fixture.write_text(json.dumps(fixed_indexed_kubernetes_objects(), sort_keys=True), encoding="utf-8")
    bindings.write_text(json.dumps([{
        "task_index": index,
        "logical_task_id": f"offline-task-{index:03d}",
        "input_identity": f"offline-input://{index}",
        "input_reference": f"/offline/input/{index}.json",
        "expected_output_identity": f"offline-result://{index}",
        "output_relative_path": f"tasks/{index}/result.json",
    } for index in range(32)], sort_keys=True), encoding="utf-8")
    return {"fixture": fixture, "bindings": bindings, "output": output}

