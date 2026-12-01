from __future__ import annotations

from typing import Iterable


def indexed_job_objects(
    *,
    cardinality: int = 32,
    completed: Iterable[int] = (),
    failed: Iterable[int] = (),
    running: Iterable[int] = (),
    pending: Iterable[int] = (),
    succeeded_pods: Iterable[int] | None = None,
    duplicate_index: int | None = None,
    wrong_owner_index: int | None = None,
    indexed: bool = True,
    generation: int = 7,
    resource_version: str = "42",
    uid: str = "job-uid-001",
) -> dict:
    completed = tuple(sorted(set(completed)))
    failed = tuple(sorted(set(failed)))
    running = tuple(sorted(set(running)))
    pending = tuple(sorted(set(pending)))
    if succeeded_pods is None:
        succeeded_pods = completed
    succeeded_pods = tuple(sorted(set(succeeded_pods)))
    job = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": "p0a-indexed-inference",
            "namespace": "fixture-p0a",
            "uid": uid,
            "resourceVersion": resource_version,
            "generation": generation,
            "labels": {"app": "p0a-indexed"},
        },
        "spec": {
            "completions": cardinality,
            "parallelism": min(8, cardinality),
            "completionMode": "Indexed" if indexed else "NonIndexed",
            "backoffLimit": 2,
            "selector": {"matchLabels": {"job-name": "p0a-indexed-inference"}},
            "template": {
                "metadata": {"labels": {"job-name": "p0a-indexed-inference"}},
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "worker",
                            "image": "registry.example/p0a@sha256:" + "a" * 64,
                            "command": ["python", "-m", "app.infer"],
                            "env": [{"name": "TASK_INDEX", "valueFrom": {"fieldRef": {"fieldPath": "metadata.labels['batch.kubernetes.io/job-completion-index']"}}}],
                            "resources": {
                                "requests": {"cpu": "2", "memory": "2Gi"},
                                "limits": {"cpu": "2", "memory": "2Gi"},
                            },
                        }
                    ],
                },
            },
        },
        "status": {
            "completedIndexes": ",".join(map(str, completed)) if completed else "",
            "failedIndexes": ",".join(map(str, failed)) if failed else "",
        },
    }
    objects = [job]
    pod_states = {
        index: "Succeeded" for index in succeeded_pods
    } | {index: "Running" for index in running} | {index: "Pending" for index in pending}
    for index, phase in sorted(pod_states.items()):
        owner_uid = "different-owner" if index == wrong_owner_index else uid
        status = {"phase": phase}
        if phase == "Succeeded":
            status["containerStatuses"] = [
                {"name": "worker", "restartCount": 0, "state": {"terminated": {"exitCode": 0}}}
            ]
        objects.append(
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": f"p0a-indexed-inference-{index}-pod",
                    "namespace": "fixture-p0a",
                    "uid": f"pod-uid-{index}",
                    "labels": {
                        "job-name": "p0a-indexed-inference",
                        "batch.kubernetes.io/job-completion-index": str(index),
                    },
                    "ownerReferences": [
                        {"apiVersion": "batch/v1", "kind": "Job", "name": "p0a-indexed-inference", "uid": owner_uid}
                    ],
                },
                "spec": {"nodeName": f"node-{index % 2}"},
                "status": status,
            }
        )
    if duplicate_index is not None:
        objects.append(
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": f"p0a-indexed-inference-{duplicate_index}-duplicate",
                    "namespace": "fixture-p0a",
                    "uid": f"pod-uid-{duplicate_index}-duplicate",
                    "labels": {
                        "job-name": "p0a-indexed-inference",
                        "batch.kubernetes.io/job-completion-index": str(duplicate_index),
                    },
                    "ownerReferences": [
                        {"apiVersion": "batch/v1", "kind": "Job", "name": "p0a-indexed-inference", "uid": uid}
                    ],
                },
                "spec": {"nodeName": "node-duplicate"},
                "status": {"phase": "Succeeded"},
            }
        )
    return {"objects": objects}
