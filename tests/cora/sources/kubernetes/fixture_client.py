from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from cora.sources.kubernetes.models import KubernetesWorkloadKind


FIXTURES = Path(__file__).parent / "fixtures"


class RecordingReadClient:
    """Small read-only test double that records every adapter operation."""

    def __init__(self, payload: dict[str, Any]) -> None:
        self.objects = [copy.deepcopy(item) for item in payload["objects"]]
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    @classmethod
    def from_file(cls, name: str) -> "RecordingReadClient":
        return cls(json.loads((FIXTURES / name).read_text(encoding="utf-8")))

    def read_namespace(self, namespace: str):
        self.calls.append(("read_namespace", (namespace,)))
        return {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}}

    def get_workload(self, namespace: str, kind: KubernetesWorkloadKind, name: str):
        self.calls.append(("get_workload", (namespace, kind.value, name)))
        return next(
            (
                item
                for item in self.objects
                if item.get("kind") == kind.value
                and item.get("metadata", {}).get("namespace") == namespace
                and item.get("metadata", {}).get("name") == name
            ),
            None,
        )

    def list_workloads(self, namespace: str, kind: KubernetesWorkloadKind, label_selector: str | None = None):
        self.calls.append(("list_workloads", (namespace, kind.value, label_selector)))
        return [
            item
            for item in self.objects
            if item.get("kind") == kind.value
            and item.get("metadata", {}).get("namespace") == namespace
            and self._matches(item, label_selector)
        ]

    def list_pods(self, namespace: str, label_selector: str | None = None):
        self.calls.append(("list_pods", (namespace, label_selector)))
        return [
            item
            for item in self.objects
            if item.get("kind") == "Pod"
            and item.get("metadata", {}).get("namespace") == namespace
            and self._matches(item, label_selector)
        ]

    def list_services(self, namespace: str, label_selector: str | None = None):
        self.calls.append(("list_services", (namespace, label_selector)))
        return [
            item
            for item in self.objects
            if item.get("kind") == "Service"
            and item.get("metadata", {}).get("namespace") == namespace
            and self._matches(item, label_selector, use_spec=True)
        ]

    def read_config_map(self, namespace: str, name: str):
        self.calls.append(("read_config_map", (namespace, name)))
        return next(
            (
                item
                for item in self.objects
                if item.get("kind") == "ConfigMap"
                and item.get("metadata", {}).get("namespace") == namespace
                and item.get("metadata", {}).get("name") == name
            ),
            None,
        )

    @staticmethod
    def _matches(item: dict[str, Any], selector: str | None, *, use_spec: bool = False) -> bool:
        if not selector:
            return True
        source = item.get("spec", {}).get("selector", {}) if use_spec else item.get("metadata", {}).get("labels", {})
        expected = dict(part.split("=", 1) for part in selector.split(",") if "=" in part)
        return all(source.get(key) == value for key, value in expected.items())
