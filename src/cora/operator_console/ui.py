"""Terminal-native guided console.

The default is offline and non-mutating.  The interactive path is intentionally
line-oriented rather than dependent on a third-party TUI, which keeps it usable
over SSH, in CI and with screen readers.  ANSI colour is optional decoration.
"""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import shlex
import sys
import tempfile
from datetime import datetime, timezone
from typing import Any, TextIO

from .connection import (
    ConnectionManager,
    ConnectionState,
    KubernetesConnectionConfig,
    LiveKubernetesConnectionAdapter,
    OfflineConnectionAdapter,
)
from .discovery import WorkloadInventoryItem, discover_fixture_inventory
from .fixtures import collective_kubernetes_objects, dynamic_kubernetes_objects, fixed_indexed_kubernetes_objects, write_fixed_backend_fixture
from .models import ConsoleContext, RiskClass, SessionEvent, StageStatus
from .registry import CommandDispatcher, StageDescriptor, build_stage_registry
from .reports import ReportCatalog, catalog_reports
from .runs import RunCatalog, RunResolutionError, historical_stage_statuses


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _strip_control(value: str) -> str:
    import re
    return re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", value)


def _fixture_source(path: Path) -> tuple[str, str, str] | None:
    """Resolve one controller identity from an explicitly supplied fixture."""

    if path.is_symlink() or not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    objects = payload.get("objects", ()) if isinstance(payload, dict) else ()
    for item in objects:
        if not isinstance(item, dict) or item.get("kind") not in {"Job", "StatefulSet", "Deployment"}:
            continue
        metadata = item.get("metadata", {})
        if isinstance(metadata, dict) and all(isinstance(metadata.get(key), str) and metadata.get(key) for key in ("namespace", "name")):
            return str(metadata["name"]), str(metadata["namespace"]), str(item["kind"])
    return None


class Theme:
    def __init__(self, enabled: bool = True, display_name: str = "CORA") -> None:
        self.enabled = enabled and bool(os.environ.get("TERM")) and os.environ.get("NO_COLOR") is None
        self.display_name = display_name if display_name in {"CORA", "CURA"} else "CORA"

    def color(self, text: str, code: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self.enabled else text


def banner(theme: Theme) -> str:
    name = theme.display_name
    if name == "CORA":
        art = ["  ██████╗ ██████╗ ██████╗  █████╗", " ██╔════╝██╔═══██╗██╔══██╗██╔══██╗", " ██║     ██║   ██║██████╔╝███████║", " ██║     ██║   ██║██╔══██╗██╔══██║", " ╚██████╗╚██████╔╝██║  ██║██║  ██║", "  ╚═════╝ ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝"]
    else:
        art = ["  ██████╗ ██╗   ██╗██████╗  █████╗", " ██╔════╝ ██║   ██║██╔══██╗██╔══██╗", " ██║      ██║   ██║██████╔╝███████║", " ██║      ██║   ██║██╔══██╗██╔══██║", " ╚██████╗ ╚██████╔╝██║  ██║██║  ██║", "  ╚═════╝  ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝"]
    return "\n".join(theme.color(line, "36;1") for line in art) + "\n" + theme.color("           CLOUD → HPC ORCHESTRATOR", "37;1") + "\n     Observe • Understand • Adapt • Verify"


class GuidedConsole:
    def __init__(self, *, root: Path, plain: bool = False, output: TextIO | None = None, offline_fixture: Path | None = None, offline_fresh: bool = False, live_read_only: bool = False, live_governed: bool = False, backend_runner: Any | None = None) -> None:
        self.root = root
        self.theme = Theme(not plain, os.environ.get("CORA_DISPLAY_NAME", "CORA"))
        self.output = output or sys.stdout
        self.offline_fixture = offline_fixture
        self.offline_fresh = offline_fresh
        self.live_read_only = live_read_only
        self.live_governed = live_governed
        # Tests and bounded operator adapters may inject a subprocess-compatible
        # runner.  Production defaults to the same subprocess runner used by
        # CommandDispatcher, preserving one real backend dispatch path.
        self.backend_runner = backend_runner
        self.connection_config = KubernetesConnectionConfig.from_environment()
        adapter = LiveKubernetesConnectionAdapter(self.connection_config) if (live_read_only or live_governed) else OfflineConnectionAdapter()
        self.connection = ConnectionManager(adapter=adapter, config=self.connection_config)
        self.run_root = Path(os.environ.get("CORA_RUN_ROOT", str(root / "demo" / "live" / "runs"))).expanduser()
        self.run_catalog = RunCatalog(self.run_root)
        self.selected_workload: WorkloadInventoryItem | None = None
        self._paused_workflow: tuple[ConsoleContext, tuple[StageDescriptor, ...], int] | None = None
        self._session_fixture_temp = tempfile.TemporaryDirectory(prefix="cora-console-fixtures-")
        self.events: list[SessionEvent] = []
        self._catalog: ReportCatalog | None = None
        self._banner_shown = False

    def emit(self, value: str = "") -> None:
        self.output.write(value + "\n")

    def log(self, action: str, *, stage: str | None = None, risk: RiskClass = RiskClass.READ_ONLY_LOCAL, argv: tuple[str, ...] = (), outcome: str = "NOT_EXECUTED", evidence: str = "NOT_GENERATED") -> None:
        self.events.append(SessionEvent(_now(), action, stage, risk, argv, outcome, evidence))

    def dashboard(self, *, family: str | None = None, run_id: str | None = None, include_banner: bool = True) -> None:
        if include_banner:
            self.emit(banner(self.theme))
            self._banner_shown = True
        self.emit("")
        self.emit(" ┌─ OPERATING CONTEXT ──────────────────────────────────────────────────┐")
        mode = "NEW_GOVERNED_LIVE_EXECUTION" if self.live_governed else ("READ_ONLY_LIVE" if self.live_read_only else "OFFLINE")
        self.emit(f" │ Kubernetes: {self.connection.observation.state.value:<16} │ MN5: NOT_CHECKED     │ Mode: {mode:<12} │")
        selected = self.selected_workload
        workload_text = f"{selected.namespace}/{selected.name}" if selected else (family or "NONE")
        self.emit(f" │ Selected workload: {workload_text:<17} │ Active run: {(run_id or 'NONE'):<20} │")
        self.emit(" │ Reports: local catalog only │ Pending approvals: NEVER AUTO-APPROVED        │")
        self.emit(" └──────────────────────────────────────────────────────────────────────┘")
        self.emit("")
        self.emit("  1  Start New Live Governed Orchestration" if self.live_governed else "  1  Start / Resume guided orchestration")
        self.emit("  2  Kubernetes connections & safe tunnel manager")
        self.emit("  3  Discover namespaces, workloads and AI candidates (verified live read-only)" if (self.live_read_only or self.live_governed) else "  3  Discover namespaces, workloads and AI candidates (offline fixture)")
        self.emit("  4  Workload Inspector & Semantic Analysis")
        self.emit("  5  CORA Runs, Timeline & Execution Status")
        self.emit("  6  Reports & Evidence Center")
        self.emit("  7  Approvals & Safety Review")
        self.emit("  8  Track A / Track B Evaluation (planning only)")
        self.emit("  9  Diagnostics, Help & System Settings")
        self.emit("  0  Exit")
        self.emit("")
        self.emit("  [number] Navigate  [?] Explain  [Q] Quit  | Startup is offline by default")

    def workflow_dashboard(self, context: ConsoleContext, stages: tuple[StageDescriptor, ...], index: int) -> None:
        """Render the persistent run-scoped workflow state without a banner."""

        observations = [(stage, stage.observation(context)) for stage in stages]
        completed = [stage.stage_id for stage, item in observations if item.status in {StageStatus.PASS, StageStatus.AUTHORIZED, StageStatus.COMPLETED, StageStatus.CERTIFIED}]
        blocked = [(stage.stage_id, item.summary) for stage, item in observations if item.status in {StageStatus.BLOCKED, StageStatus.FAILED, StageStatus.UNVERIFIED, StageStatus.INTEGRATION_REQUIRED}]
        pending = [stage.stage_id for stage, item in observations if item.status in {StageStatus.NOT_RUN, StageStatus.PENDING}]
        current = stages[index]
        self.emit("\n" + "=" * 72)
        self.emit("CORA ORCHESTRATION DASHBOARD")
        self.emit("=" * 72)
        workflow_mode = context.metadata.get("workflow_mode", "HISTORICAL_REPLAY" if context.mode == "HISTORICAL_REPLAY" else "OFFLINE_REHEARSAL")
        self.emit(f"MODE={context.mode} | WORKFLOW={workflow_mode} | RUN={context.run_id or 'UNBOUND'} | WORKLOAD={context.workload_id or 'UNKNOWN'}")
        self.emit(f"SOURCE={context.namespace or 'UNKNOWN'}/{context.controller_kind or 'UNKNOWN'} | TARGET={context.target_identity} | STRATEGY={context.candidate_family or 'UNSELECTED'}")
        self.emit(f"CURRENT_STAGE={current.phase:02d}:{current.stage_id} | STATUS={current.observation(context).status.value}")
        self.emit("PREVIOUS_VERIFIED=" + (",".join(completed[-8:]) if completed else "NONE"))
        self.emit("PENDING=" + (",".join(pending[:12]) if pending else "NONE"))
        if blocked:
            self.emit("BLOCKED=" + "; ".join(f"{stage}:{summary}" for stage, summary in blocked[:6]))
        else:
            self.emit("BLOCKED=NONE")
        self.emit(f"NEXT={current.next_action}")
        approvals = sorted({stage.required_approval for stage, _ in observations if stage.required_approval != "NONE"})
        self.emit("APPROVALS=" + (",".join(approvals) if approvals else "NONE") + " | REPORTS=run-scoped and read-only")
        self.emit("CONTROLS [E]xecute current-if-allowed [N]ext [D]ashboard [R]eports [V]iew all [P]ause [B]ack [M]ain [Q]uit")

    def _context(self, family: str, *, run_id: str | None = None, temp_root: Path | None = None, fresh: bool = False, selected_workload: WorkloadInventoryItem | None = None) -> ConsoleContext:
        if self.live_governed and run_id and (self.run_root / run_id).is_dir():
            record = self.run_catalog.resolve(run_id)
            source = record.source
            statuses = historical_stage_statuses(record)
            events_path = record.path / "workflow-events.jsonl"
            if events_path.is_file() and not events_path.is_symlink():
                for line in events_path.read_text(encoding="utf-8").splitlines():
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if event.get("run_id") != run_id or not isinstance(event.get("stage_id"), str):
                        continue
                    statuses[event["stage_id"]] = {
                        "status": "PASS" if event.get("return_code") == 0 and event.get("executed") else "BLOCKED",
                        "summary": str(event.get("result_summary") or "workflow event restored from run evidence"),
                        "evidence_id": "workflow-events.jsonl",
                    }
            candidate_id = None
            selection_path = record.path / "11-candidate-selection.json"
            if selection_path.is_file():
                try:
                    payload = json.loads(selection_path.read_text(encoding="utf-8"))
                    candidate_id = payload.get("selection", {}).get("selected_candidate_id")
                except (OSError, json.JSONDecodeError):
                    candidate_id = None
            return ConsoleContext(
                mode="NEW_GOVERNED_LIVE_EXECUTION",
                fixture_family=family,
                run_id=record.run_id,
                workload_id=str(source.get("name", "UNKNOWN")),
                namespace=str(source.get("namespace", "UNKNOWN")),
                controller_kind=str(source.get("kind", "UNKNOWN")),
                controller_uid=str(source.get("uid")) if source.get("uid") else None,
                candidate_id=str(candidate_id) if candidate_id else None,
                run_path=record.path,
                reports_root=self.root / "reports",
                target_identity=record.target,
                last_evidence="run-local workflow evidence",
                metadata={"resumed_from_evidence": True, "fresh_run": False, "workflow_mode": "NEW_GOVERNED_LIVE_EXECUTION", "stage_statuses": statuses, "operator_inputs": {}},
            )
        if fresh or self.offline_fresh or self.live_governed:
            prefix = "live-guided" if self.live_governed else "offline-guided"
            chosen = run_id or f"{prefix}-{family.lower()}-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"
            if "/" in chosen or ".." in chosen or "\\" in chosen:
                raise RunResolutionError("UNSAFE_RUN_ID")
            run_path = self.run_root / chosen
            if run_path.exists():
                raise RunResolutionError(f"RUN_ALREADY_EXISTS={chosen}")
            fixture_root = None
            if not self.live_governed:
                fixture_root = Path(temp_root or self._session_fixture_temp.name) / chosen
                fixture_root.mkdir(parents=True, exist_ok=True)
            if self.live_governed:
                if selected_workload is None:
                    raise RunResolutionError("LIVE_WORKLOAD_SELECTION_REQUIRED")
                workload, namespace, kind = selected_workload.name, selected_workload.namespace, selected_workload.kind
                metadata = {
                    "live_selected_uid": selected_workload.uid,
                    "connection_expectations": {
                        "cluster_name": self.connection_config.expected_cluster,
                        "authenticated_user": self.connection_config.expected_user,
                        "namespace": self.connection_config.namespace,
                        "api_server": self.connection_config.api_server,
                    },
                }
                observe_summary = "Live source observation is ready after verified Kubernetes connection and explicit workload selection."
                observe_status = "PENDING"
            elif family == "P0-A":
                workload, namespace, kind = "offline-indexed-job", "offline-fixed", "Job"
                fixture = write_fixed_backend_fixture(fixture_root)
                fixed_command = [
                    str(self.root / "demo" / "live" / "cora-live"), "indexed-observe",
                    "--fixture", str(fixture["fixture"]), "--run", chosen,
                    "--namespace", namespace, "--name", workload,
                    "--cluster-identity", "offline-cluster",
                    "--task-bindings", str(fixture["bindings"]),
                    "--container-reference", "/offline/container.sif",
                    "--dataset-identity", "offline-dataset", "--model-identity", "offline-model",
                    "--source-contract-hash", "a" * 64,
                    "--output-root", "/offline/output", "--output", str(run_path / "01-indexed-observation.json"),
                ]
                metadata = {"fixed_observe_argv": fixed_command}
                observe_summary = "Indexed source observation is ready for the explicit offline fixture adapter."
                observe_status = "PENDING"
            elif family == "P0-C":
                fixture = self.offline_fixture
                source = _fixture_source(fixture) if fixture is not None else None
                if source is None:
                    workload, namespace, kind = "offline-collective", "offline-collective", "StatefulSet"
                    metadata = {}
                    observe_summary = "No serialized source fixture was supplied; live observation remains separately gated."
                    observe_status = "BLOCKED"
                else:
                    workload, namespace, kind = source
                    metadata = {"offline_observe_fixture": str(fixture)}
                    observe_summary = "Offline source observation is ready for the explicitly supplied serialized fixture adapter."
                    observe_status = "PENDING"
            else:
                workload, namespace, kind = "offline-dynamic-worker", "offline-dynamic", "Job"
                metadata = {}
                observe_summary = "Dynamic source semantics require an explicit queue/claim evidence adapter."
                observe_status = "BLOCKED"
            if selected_workload is not None:
                workload = selected_workload.name
                namespace = selected_workload.namespace
                kind = selected_workload.kind
                # A live-selected workload must not inherit an offline fixture
                # merely because its semantic family matches one.
                expected_source = _fixture_source(Path(metadata["offline_observe_fixture"])) if metadata.get("offline_observe_fixture") else None
                if family == "P0-C" and expected_source is not None and (namespace, kind, workload) != (expected_source[1], expected_source[2], expected_source[0]):
                    metadata.pop("offline_observe_fixture", None)
                    observe_summary = "Selected workload is bound, but no offline source fixture is substituted for it."
                    observe_status = "BLOCKED"
            context_metadata = {
                "fresh_run": True,
                "workflow_mode": "NEW_GOVERNED_LIVE_EXECUTION" if self.live_governed else "NEW_GOVERNED_EXECUTION",
                **metadata,
            }
            if fixture_root is not None:
                context_metadata["fixture_root"] = str(fixture_root)
            base_context = ConsoleContext(
                mode="NEW_GOVERNED_LIVE_EXECUTION" if self.live_governed else "OFFLINE_SIMULATION", fixture_family=family, run_id=chosen,
                workload_id=workload, namespace=namespace, controller_kind=kind,
                controller_uid=selected_workload.uid if selected_workload is not None else None,
                run_path=run_path, reports_root=self.root / "reports",
                target_identity="UNVERIFIED",
                last_evidence=("live run initialized; no source evidence yet" if self.live_governed else "new offline run; no live evidence"),
                metadata=context_metadata,
            )
            statuses = {
                "connect": {"status": "NOT_RUN", "summary": ("Live connection verification is required for this run." if self.live_governed else "Offline session; no live identity check has occurred.")},
                "run-init": {"status": "NOT_RUN", "summary": ("New live run metadata will be created by the existing start handler." if self.live_governed else "New run metadata will be created by the existing start handler.")},
                "observe": {"status": observe_status, "summary": observe_summary},
            }
            for descriptor in build_stage_registry(base_context):
                if descriptor.stage_id == "output-recovery":
                    statuses.setdefault(descriptor.stage_id, {"status": "NOT_RUN", "summary": "No recovery request is present; recovery is optional and is not inferred."})
                else:
                    statuses.setdefault(descriptor.stage_id, {"status": "BLOCKED", "summary": "Blocked by missing source, authorization, or target evidence."})
            return ConsoleContext(**{**base_context.__dict__, "metadata": {**base_context.metadata, "stage_statuses": statuses}})
        if family == "P0-C":
            record = self.run_catalog.resolve(run_id, workload="P0-C")
            reports = catalog_reports(
                roots=(self.root / "reports", self.root / "demo" / "live" / "runs" / "reports"),
                run_id=record.run_id,
                legacy_roots=(self.root / "evidence" / "cora06" / "20261027T170201Z" / "round2_generalization_gate",),
            )
            report_paths = {"report": tuple(f"{entry.report_id}:{entry.certification_status}:{entry.path}" for entry in reports.entries)}
            for stage_id in ("semantics", "mapping", "blueprint", "artifacts", "staging", "execution-plan", "scheduler", "execute", "verify"):
                report_paths[stage_id] = report_paths["report"]
            statuses = historical_stage_statuses(record, report_paths=report_paths)
            for stage_id in statuses:
                report_paths.setdefault(stage_id, report_paths["report"])
            source = record.source
            selection = {}
            try:
                selection = json.loads((record.path / "11-candidate-selection.json").read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                pass
            candidate_id = selection.get("selection", {}).get("selected_candidate_id") if isinstance(selection, dict) else None
            candidate_family = None
            if candidate_id:
                try:
                    candidates = json.loads((record.path / "08-architecture-candidates.json").read_text(encoding="utf-8")).get("candidates", [])
                    candidate_family = next((item.get("candidate_family") for item in candidates if item.get("candidate_id") == candidate_id), None)
                except (OSError, json.JSONDecodeError):
                    candidate_family = None
            return ConsoleContext(
                mode="HISTORICAL_REPLAY",
                fixture_family=family,
                run_id=record.run_id,
                workload_id=str(source.get("name", "UNKNOWN")),
                namespace=str(source.get("namespace", "UNKNOWN")),
                controller_kind=str(source.get("kind", "UNKNOWN")),
                candidate_id=str(candidate_id) if candidate_id else None,
                candidate_family=str(candidate_family) if candidate_family else None,
                run_path=record.path,
                reports_root=self.root / "reports",
                target_identity=record.target,
                last_evidence="run-local immutable evidence",
                metadata={"stage_statuses": statuses, "stage_reports": report_paths, "fixture_root": str(temp_root) if temp_root else ""},
            )
        if family == "P0-A":
            workload, namespace, kind = "offline-fixed-indexed", "offline-fixed", "Job"
            statuses = {"connect": {"status": "NOT_RUN", "summary": "Offline connection has not been checked."}, "observe": {"status": "UNVERIFIED", "summary": "Indexed shape is fixture input; scientific completion is not yet evidenced."}}
        else:
            workload, namespace, kind = "offline-dynamic-worker", "offline-dynamic", "Job"
            statuses = {"connect": {"status": "NOT_RUN", "summary": "Offline connection has not been checked."}, "observe": {"status": "UNVERIFIED", "summary": "NonIndexed Job observed in fixture only."}, "semantics": {"status": "BLOCKED", "summary": "NEEDS_ADDITIONAL_EVIDENCE: queue/claim protocol is absent."}}
        for descriptor in build_stage_registry(ConsoleContext(fixture_family=family)):
            statuses.setdefault(descriptor.stage_id, {"status": "BLOCKED", "summary": "Blocked by missing or unresolved prerequisite evidence."})
        chosen = run_id or workload
        return ConsoleContext(mode="OFFLINE_SIMULATION", fixture_family=family, run_id=chosen, workload_id=workload, namespace=namespace, controller_kind=kind, reports_root=self.root / "reports", target_identity="UNVERIFIED", last_evidence="offline fixture", metadata={"stage_statuses": statuses, "fixture_root": str(temp_root) if temp_root else ""})

    def inventory(self) -> tuple[WorkloadInventoryItem, ...]:
        payload = {"objects": list(fixed_indexed_kubernetes_objects()["objects"]) + list(dynamic_kubernetes_objects()["objects"]) + list(collective_kubernetes_objects()["objects"])}
        return discover_fixture_inventory(payload, semantic_evidence={"offline-collective": {"classification": "AI_VERIFIED", "family": "COORDINATED_MULTI_RANK", "reasons": ["fixture semantic contract supplied"]}})

    def show_inventory(self, *, interactive: bool = False) -> None:
        connected = self.connection.observation.state in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED}
        if (self.live_read_only or self.live_governed) and not connected:
            self.emit("CORA WORKLOAD INVENTORY · LIVE READ-ONLY · BLOCKED")
            self.emit("LIVE_DISCOVERY_BLOCKED=Kubernetes identity and namespace access are not verified")
            self.emit("OFFLINE_FIXTURE_FALLBACK=DISABLED")
            self.emit("NEXT=use Connections > Check, then explicitly verify the configured endpoint before discovery")
            self.log("inventory-blocked", outcome="BLOCKED_OR_FAILED")
            return
        live = (self.live_read_only or self.live_governed) and connected
        if live:
            provider = self.connection.adapter
            try:
                payload = provider.inventory() if provider is not None and hasattr(provider, "inventory") else None
                if payload is None:
                    raise RuntimeError("live adapter does not expose bounded inventory")
                items = discover_fixture_inventory(payload)
                self.emit("CORA WORKLOAD INVENTORY · LIVE READ-ONLY")
                self.emit(f"SCOPE=namespace:{self.connection_config.namespace} | SECRETS=not enumerated | STATUS=OBSERVED")
            except Exception as exc:
                self.emit(f"CORA WORKLOAD INVENTORY · BLOCKED:{type(exc).__name__}")
                self.emit("DETAIL=identity verification must succeed before bounded namespace discovery")
                self.log("inventory-failed", outcome="BLOCKED_OR_FAILED")
                return
        else:
            items = self.inventory()
            self.emit("CORA WORKLOAD INVENTORY · OFFLINE FIXTURE · NO API CONTACT")
            self.emit("SCOPE=bounded serialized objects | SECRETS=not enumerated | STATUS=SIMULATED")
        if items:
            self.emit("VERIFIED KUBERNETES WORKLOADS" if live else "OFFLINE FIXTURE WORKLOADS")
        for number, item in enumerate(items, start=1):
            self.emit(f"  {number}. {item.namespace}/{item.kind}/{item.name}  phase={item.phase} pods={item.pod_count} classification={item.ai_classification} family={item.semantic_family}")
            self.emit(f"     Namespace: {item.namespace} | Resource: {item.kind}/{item.name} | UID: {item.uid}")
            self.emit(f"     Pods: {', '.join(item.pod_names) if item.pod_names else 'NONE_OBSERVED'}")
            self.emit(f"     evidence: {item.reason}")
        self.log("inventory-viewed")
        if interactive:
            try:
                selected = input("Select workload [number, short name, namespace/kind/name, B=back, Q=return]: ").strip()
            except (EOFError, KeyboardInterrupt):
                return
            if selected.upper() in {"B", "BACK", "Q", "QUIT", ""}:
                return
            match = None
            if selected.isdigit():
                number = int(selected)
                if 1 <= number <= len(items):
                    match = items[number - 1]
            if match is None:
                exact = tuple(item for item in items if f"{item.namespace}/{item.kind}/{item.name}" == selected)
                if len(exact) == 1:
                    match = exact[0]
                elif len(exact) > 1:
                    self.emit("WORKLOAD_SELECTION=BLOCKED: observed identity is ambiguous")
                    return
            if match is None:
                short = tuple(item for item in items if item.name == selected)
                if len(short) == 1:
                    match = short[0]
                elif len(short) > 1:
                    self.emit("WORKLOAD_SELECTION=BLOCKED: short name is ambiguous; use the numbered option or canonical identity")
                    return
            if match is None:
                self.emit("WORKLOAD_SELECTION=BLOCKED: selected workload was not in the observed inventory")
            else:
                self.selected_workload = match
                self.emit(f"WORKLOAD_SELECTED={match.namespace}/{match.kind}/{match.name}")
                self.emit(f"WORKLOAD_SELECTION_STATUS={match.ai_classification}; family={match.semantic_family}; uid={match.uid}")
                self.emit("WORKLOAD_BINDING=namespace/kind/name/uid bound to this console session")

    def inspect_selected_workload(self) -> None:
        """Show bounded semantics without inventing a workload selection."""

        if self.selected_workload is None:
            self.emit("WORKLOAD_INSPECTOR_BLOCKED=no verified workload is selected")
            self.emit("NEXT=verify the Kubernetes connection and discover/select a workload")
            if self.live_read_only or self.live_governed:
                self.show_inventory(interactive=True)
            return
        selected = self.selected_workload
        self.emit("WORKLOAD INSPECTOR · SELECTED RESOURCE")
        self.emit(f"SOURCE={selected.namespace}/{selected.kind}/{selected.name}")
        self.emit(f"UID={selected.uid} PODS={selected.pod_count} [{', '.join(selected.pod_names) if selected.pod_names else 'NONE_OBSERVED'}] PHASE={selected.phase}")
        self.emit(f"CLASSIFICATION={selected.ai_classification} FAMILY={selected.semantic_family}")
        self.emit(f"EVIDENCE={selected.reason}")
        self.emit("NEXT=Start New Live Governed Orchestration to run source observation and semantic analysis")

    def connections(self, *, interactive: bool = False) -> None:
        self.emit("CORA CONNECTION MANAGER")
        self.emit(f"PREVIOUS state={self.connection.observation.state.value} detail={self.connection.observation.detail}")
        for key, value in self.connection.config.summary().items():
            self.emit(f"CONFIG_{key.upper()}={value}")
        preview = self.connection.preview()
        self.emit("COMMAND=" + (shlex.join(preview) if preview else "UNAVAILABLE_CONFIGURATION_INCOMPLETE"))
        self.emit("PURPOSE=verify configured endpoint, TLS, authentication, cluster identity, and namespace access")
        self.emit(f"STATUS={self.connection.observation.state.value}")
        self.emit(f"RESULT={self.connection.observation.detail}")
        self.emit("NEXT=explicitly check; approve tunnel creation only after reviewing the exact command")
        self.log("connection-status-viewed")
        if not interactive:
            self.emit("LIVE_CHECK=" + ("AVAILABLE_ONLY_AFTER_EXPLICIT_ACTION" if (self.live_read_only or self.live_governed) else "DISABLED_IN_OFFLINE_CONSOLE"))
            return
        while True:
            try:
                choice = input("Connection [C]heck [P]review [A]pprove+connect [R]econnect [N]amespaces [D]isconnect [I]nventory [T]roubleshoot [B]ack [Q]uit: ").strip().lower()
            except (EOFError, KeyboardInterrupt):
                self.emit("SAFE_EXIT=YES")
                return
            if choice in {"0", "b", "back", ""}:
                return
            if choice in {"q", "quit"}:
                self.emit("SAFE_EXIT=YES")
                return
            if choice in {"p", "preview"}:
                self.emit("COMMAND_PREVIEW=" + (shlex.join(preview) if preview else "UNAVAILABLE_CONFIGURATION_INCOMPLETE"))
                self.emit("PREVIEW_EXECUTED=NO")
            elif choice in {"c", "check"}:
                result = self.connection.check(allow_live=(self.live_read_only or self.live_governed), expected_cluster=self.connection_config.expected_cluster, expected_user=self.connection_config.expected_user)
                self.emit(f"CHECK_STATUS={result.state.value}")
                self.emit(f"CHECK_RESULT={result.detail}")
                self.emit(f"TLS_VERIFIED={'YES' if result.tls_verified else 'NO'} AUTHENTICATION_VERIFIED={'YES' if result.authentication_verified else 'NO'} NAMESPACE_ACCESS={'YES' if result.namespace_access else 'NO'}")
            elif choice in {"a", "connect", "start"}:
                if not (self.live_read_only or self.live_governed):
                    self.emit("CONNECT_BLOCKED=offline console has no live adapter")
                    continue
                config_errors = self.connection.config.validate()
                if config_errors:
                    self.emit("CONNECT_BLOCKED=configuration incomplete or unsafe")
                    self.emit("CONFIG_ERRORS=" + "; ".join(config_errors))
                    continue
                if not self.connection.config.tunnel_configured:
                    result = self.connection.check(
                        allow_live=True,
                        expected_cluster=self.connection_config.expected_cluster,
                        expected_user=self.connection_config.expected_user,
                    )
                    self.emit("DIRECT_API_APPROVAL=NOT_REQUIRED; no SSH forwarding session is configured")
                    self.emit(f"CONNECT_STATUS={result.state.value}")
                    self.emit(f"CONNECT_RESULT={result.detail}")
                    if result.state in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED}:
                        self.show_inventory(interactive=True)
                    continue
                self.emit("COMMAND_APPROVAL=" + (shlex.join(preview) if preview else "UNAVAILABLE_CONFIGURATION_INCOMPLETE"))
                self.emit("PURPOSE=create only a CORA-owned loopback SSH forwarding session, then verify Kubernetes identity")
                try:
                    approved = input("Approve this SSH forwarding command? [y/N]: ").strip().lower() == "y"
                except (EOFError, KeyboardInterrupt):
                    self.emit("SAFE_EXIT=YES")
                    return
                result = self.connection.start(approved=approved)
                self.emit(f"CONNECT_STATUS={result.state.value}")
                self.emit(f"CONNECT_RESULT={result.detail}")
                if result.state in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED}:
                    self.emit("CONNECTION_VERIFIED=YES")
                    try:
                        discover = input("Discover workloads in the verified namespace now? [y/N]: ").strip().lower() == "y"
                    except (EOFError, KeyboardInterrupt):
                        self.emit("SAFE_EXIT=YES")
                        return
                    if discover:
                        self.show_inventory(interactive=True)
            elif choice in {"r", "reconnect"}:
                if not (self.live_read_only or self.live_governed):
                    self.emit("RECONNECT_BLOCKED=offline console has no live adapter")
                    continue
                try:
                    approved = input("Approve reconnect of the CORA-owned session only? [y/N]: ").strip().lower() == "y"
                except (EOFError, KeyboardInterrupt):
                    self.emit("SAFE_EXIT=YES")
                    return
                result = self.connection.reconnect(approved=approved)
                self.emit(f"RECONNECT_STATUS={result.state.value}")
            elif choice in {"n", "namespaces", "namespace"}:
                if not (self.live_read_only or self.live_governed):
                    self.emit("NAMESPACE_DISCOVERY_BLOCKED=offline console has no live adapter")
                    continue
                try:
                    namespaces = self.connection.namespaces()
                except Exception as exc:
                    self.emit(f"NAMESPACE_DISCOVERY_BLOCKED={type(exc).__name__}:{exc}")
                    continue
                if not namespaces:
                    self.emit("NAMESPACE_DISCOVERY=NONE_AUTHORIZED_OR_OBSERVED")
                    continue
                self.emit("AUTHORIZED_NAMESPACE_SCOPE")
                for number, namespace in enumerate(namespaces, start=1):
                    marker = " (current)" if namespace == self.connection_config.namespace else ""
                    self.emit(f"  {number}. {namespace}{marker}")
                try:
                    selected_namespace = input("Select namespace [number or exact name, B=back]: ").strip()
                except (EOFError, KeyboardInterrupt):
                    return
                if selected_namespace.upper() in {"B", "BACK", ""}:
                    continue
                namespace = None
                if selected_namespace.isdigit() and 1 <= int(selected_namespace) <= len(namespaces):
                    namespace = namespaces[int(selected_namespace) - 1]
                elif selected_namespace in namespaces:
                    namespace = selected_namespace
                if namespace is None:
                    self.emit("NAMESPACE_SELECTION=BLOCKED: namespace was not in the verified authorized scope")
                    continue
                self.connection.select_namespace(namespace)
                self.connection_config = self.connection.config
                self.emit(f"NAMESPACE_SELECTED={namespace}; re-verification required before inventory")
                self.emit(f"RECONNECT_RESULT={result.detail}")
            elif choice in {"d", "disconnect", "stop"}:
                result = self.connection.stop()
                self.emit(f"DISCONNECT_STATUS={result.state.value}")
                self.emit(f"DISCONNECT_RESULT={result.detail}")
            elif choice in {"i", "inventory"}:
                self.show_inventory(interactive=True)
            elif choice in {"t", "troubleshoot", "?"}:
                self.emit("TROUBLESHOOT=check configuration, local port ownership, SSH host-key policy, API TLS CA, cluster identity, RBAC, and namespace access; no automatic repair is attempted")
            else:
                self.emit("UNKNOWN_CONNECTION_ACTION=use C/P/A/R/D/I/T/B/Q")

    def explain(self, descriptor: StageDescriptor, context: ConsoleContext) -> None:
        self.emit(f"EXPLAIN {descriptor.title}")
        self.emit(f"Purpose: {descriptor.purpose}")
        self.emit(f"Evidence required: {', '.join(descriptor.required_evidence) or 'none declared'}")
        self.emit(f"Risk: {descriptor.risk.value} | Environment: {descriptor.environment}")
        self.emit(f"Approval: {descriptor.required_approval}")
        self.emit(f"Why it can fail: missing, stale, mismatched or unverified evidence remains blocked.")
        self.emit(f"Next: {descriptor.next_action}")

    def _collect_stage_inputs(self, descriptor: StageDescriptor, context: ConsoleContext) -> bool:
        """Collect only missing, action-scoped live inputs.

        The values are kept in the run-scoped session context and are used by
        the registered command builders.  No approval is inferred; decisions
        are always entered explicitly for their individual action.
        """

        if context.mode != "NEW_GOVERNED_LIVE_EXECUTION":
            return True
        values = context.metadata.setdefault("operator_inputs", {})

        def ask(key: str, label: str, *, default: str | None = None, choices: tuple[str, ...] = ()) -> bool:
            if isinstance(values.get(key), str) and values.get(key):
                return True
            suffix = f" [{default}]" if default else ""
            if choices:
                suffix += " (" + "/".join(choices) + ")"
            try:
                answer = input(f"{label}{suffix}: ").strip()
            except (EOFError, KeyboardInterrupt):
                self.emit("SAFE_EXIT=YES")
                return False
            if answer.upper() in {"B", "BACK", "Q", "QUIT"}:
                return False
            answer = answer or (default or "")
            if choices and answer.upper() not in choices:
                self.emit(f"INPUT_BLOCKED={key}: expected one of {','.join(choices)}")
                return False
            if not answer:
                self.emit(f"INPUT_BLOCKED={key}: required")
                return False
            values[key] = answer
            return True

        stage_id = descriptor.stage_id
        if stage_id == "selection":
            return ask("candidate_id", "Candidate ID") and ask("selected_by", "Selected by") and ask("selection_reason", "Selection reason")
        if stage_id == "preparation-authorization":
            return ask("preparation_decision", "Preparation decision", choices=("APPROVED", "REJECTED")) and ask("preparation_authorized_by", "Authorized by") and ask("preparation_reason", "Authorization reason")
        if stage_id == "prepare-convert":
            return ask("conversion_binary", "Approved conversion binary", default=os.environ.get("CORA_LOCAL_SINGULARITY_BIN"))
        if stage_id == "prepare-verify":
            return ask("conversion_attempt_id", "Conversion attempt ID")
        if stage_id == "stage-request":
            return all((
                ask("conversion_attempt_id", "Conversion attempt ID"),
                ask("staging_request_id", "Staging request ID"),
                ask("ssh_host", "MN5 control host"),
                ask("ssh_user", "MN5 control user"),
                ask("transfer_host", "MN5 transfer host"),
                ask("transfer_user", "MN5 transfer user"),
                ask("destination", "Exact remote SIF destination"),
                ask("approved_target_root", "Approved MN5 target root"),
                ask("created_by", "Request created by"),
            ))
        if stage_id == "stage-authorize":
            return ask("staging_decision", "Staging decision", choices=("APPROVED", "REJECTED")) and ask("staging_authorized_by", "Authorized by") and ask("staging_reason", "Authorization reason")
        if stage_id in {"stage-transfer", "stage-verify"}:
            return ask("staging_attempt_id", "Staging attempt ID")
        if stage_id in {"post-staging-readiness", "intermediate-plan"}:
            return ask("conversion_attempt_id", "Conversion attempt ID") and ask("staging_attempt_id", "Staging attempt ID") and ask("walltime", "Reviewed walltime", default="02:00:00")
        if stage_id == "final-plan":
            return all((
                ask("conversion_attempt_id", "Conversion attempt ID"),
                ask("staging_attempt_id", "Staging attempt ID"),
                ask("walltime", "Reviewed walltime", default="02:00:00"),
                ask("walltime_reviewed_by", "Walltime reviewed by"),
                ask("walltime_source", "Walltime source"),
                ask("walltime_reason", "Walltime reason"),
                ask("hold_policy", "Hold policy", choices=("PRESERVE_OBSERVED", "DEMO_NO_HOLD")),
                ask("hold_selected_by", "Hold policy selected by"),
                ask("hold_reason", "Hold policy reason"),
            ))
        if stage_id == "output-request":
            return all((ask("output_request_id", "Output request ID"), ask("approved_project_root", "Approved project root"), ask("output_requested_by", "Output requested by"), ask("output_reason", "Output preparation reason")))
        if stage_id == "output-authorize":
            return ask("output_decision", "Output decision", choices=("APPROVED", "REJECTED")) and ask("output_authorized_by", "Authorized by") and ask("output_reason", "Authorization reason")
        if stage_id == "output-prepare":
            return ask("output_attempt_id", "Output preparation attempt ID")
        if stage_id == "execution-approval-request":
            return ask("execution_request_id", "Execution approval request ID") and ask("execution_requested_by", "Execution request created by") and ask("execution_request_reason", "Execution request reason")
        if stage_id == "execution-authorize":
            return ask("execution_authorization_id", "Execution authorization ID") and ask("execution_decision", "Execution decision", choices=("APPROVED", "REJECTED")) and ask("execution_authorized_by", "Authorized by") and ask("execution_reason", "Authorization reason")
        if stage_id in {"submission", "execute"}:
            return ask("submission_attempt_id", "Submission attempt ID")
        if stage_id == "results":
            return ask("result_id", "Scientific result ID")
        if stage_id == "artifact-verification":
            return ask("verification_id", "Artifact verification ID")
        return True

    def stage_screen(self, descriptor: StageDescriptor, context: ConsoleContext, *, previous: StageDescriptor | None = None) -> None:
        observation = descriptor.observation(context)
        stage_reports = context.metadata.get("stage_reports", {})
        report_values = observation.report_paths or (tuple(stage_reports.get(descriptor.stage_id, ())) if isinstance(stage_reports, dict) else ())
        self.emit("")
        self.emit(f" CORA > {context.fixture_family} > Run {context.run_id} > Stage {descriptor.phase:02d} — {descriptor.title}")
        workflow_mode = context.metadata.get("workflow_mode", "HISTORICAL_REPLAY" if context.mode == "HISTORICAL_REPLAY" else "OFFLINE_REHEARSAL")
        self.emit(f" MODE     {context.mode} | WORKFLOW={workflow_mode} | CAPABILITY={descriptor.availability}")
        self.emit(f" CONTEXT  source={context.namespace}/{context.controller_kind}/{context.workload_id} target={context.target_identity} candidate={context.candidate_id or 'UNKNOWN'}")
        session_evidence = {
            "HISTORICAL_REPLAY": "historical-session",
            "NEW_GOVERNED_LIVE_EXECUTION": "live-session",
            "OFFLINE_SIMULATION": "offline-session",
        }.get(context.mode, "session-start")
        self.emit(f" PREVIOUS {previous.title if previous else 'SESSION START'} · {previous.observation(context).status.value if previous else 'PENDING'} · evidence={previous.observation(context).evidence_id if previous else session_evidence}")
        self.emit(f" CURRENT  {descriptor.title} · operation={descriptor.purpose}")
        self.emit(f" PURPOSE  {descriptor.purpose}")
        self.emit(f" STATUS   {observation.status.value}")
        self.emit(f" WHAT     environment={descriptor.environment} risk={descriptor.risk.value} approval={descriptor.required_approval}")
        self.emit(f" COMMAND  {descriptor.command_line(context)}")
        self.emit(f" INPUT    {', '.join(descriptor.required_evidence) or 'none'} | last={context.last_evidence}")
        self.emit(f" RESULT   {observation.summary}")
        self.emit(f" REPORTS  {', '.join(report_values) if report_values else 'NOT_GENERATED / use Reports Center for existing evidence'}")
        if observation.findings:
            self.emit(" FINDINGS " + ", ".join(observation.findings))
        self.emit(f" NEXT     {descriptor.next_action}")
        self.emit(" CONTROLS [P]review [E]xecute-if-allowed [?]Explain [R]eports [H]istory [B]ack [Q]uit")

    def execute_stage(self, descriptor: StageDescriptor, context: ConsoleContext, dispatcher: CommandDispatcher) -> None:
        if not self._collect_stage_inputs(descriptor, context):
            self.emit("STAGE_INPUT_COLLECTION=BLOCKED_OR_CANCELLED")
            return
        result = dispatcher.execute(descriptor, context)
        self.log("stage-execute", stage=descriptor.stage_id, risk=descriptor.risk, argv=result.argv, outcome="PASS" if result.return_code == 0 else "BLOCKED_OR_FAILED")
        self.emit(f"EXECUTE return_code={result.return_code} executed={result.executed}")
        if result.stdout:
            self.emit("BACKEND_STDOUT:")
            self.emit("\n".join(result.stdout.strip().splitlines()[-12:]))
        if result.stderr:
            self.emit("BACKEND_STDERR:")
            self.emit("\n".join(result.stderr.strip().splitlines()[-12:]))
        self.emit("ACTUAL_RESULT_STATUS=" + ("BACKEND_EXIT_ZERO_REQUIRES_EVIDENCE_RECHECK" if result.return_code == 0 else "BLOCKED_OR_FAILED"))
        if not result.executed:
            self.emit("PROGRESSION=BLOCKED; later stages remain uncompleted until prerequisites are evidenced.")
        elif result.return_code != 0:
            self.emit("PROGRESSION=BLOCKED; backend failure did not advance the workflow.")
        else:
            self.emit("PROGRESSION=EVIDENCE_RECHECK_REQUIRED; exit code zero is not scientific or infrastructure verification.")
        self._record_stage_result(context, descriptor, result)

    def _record_stage_result(self, context: ConsoleContext, descriptor: StageDescriptor, result: Any) -> None:
        """Update only session state; immutable historical records are never changed."""

        if context.mode == "HISTORICAL_REPLAY":
            return
        statuses = context.metadata.setdefault("stage_statuses", {})
        self._persist_workflow_event(context, descriptor, result)
        if result.return_code != 0:
            statuses[descriptor.stage_id] = {
                "status": "BLOCKED" if not result.executed else "FAILED",
                "summary": (result.stderr or result.stdout or "backend operation failed").strip().splitlines()[-1],
                "evidence_id": "NOT_GENERATED",
            }
            return
        if descriptor.stage_id == "connect" and context.mode == "OFFLINE_SIMULATION":
            statuses[descriptor.stage_id] = {
                "status": "PASS",
                "summary": "Offline adapter completed; no live Kubernetes identity or namespace access was verified.",
                "evidence_id": "offline-connection-observation",
            }
            return
        if descriptor.stage_id == "connect" and context.mode == "NEW_GOVERNED_LIVE_EXECUTION":
            valid, summary, evidence_id = self._validated_connection_evidence(context)
            statuses[descriptor.stage_id] = {
                "status": "PASS" if valid else "UNVERIFIED",
                "summary": summary,
                "evidence_id": evidence_id,
                "findings": () if valid else (summary,),
            }
            return
        evidence_files = {
            "run-init": ("00-run.json",),
            "observe": ("01-source-snapshot.json", "01-source-facts.json"),
            "semantics": ("02-runtime-semantic-analysis.json", "03-application-semantic-descriptor.json", "04-semantic-analysis.json"),
            "mapping": ("08-architecture-candidates.json", "09-candidate-evaluations.json", "10-candidate-review-packet.json"),
            "selection": ("11-candidate-selection.json",),
            "blueprint": ("11-execution-blueprint.json",),
            "approval-request": ("12-approval-request.txt",),
            "preparation-authorization": ("12-preparation-authorization.json", "12-preparation-authorization-result.json"),
            "prepare-convert": (),
            "prepare-verify": (),
            "stage-request": ("13-staging-request.json",),
            "stage-authorize": ("13-staging-authorization.json", "13-staging-authorization-result.json"),
            "post-staging-readiness": ("15-post-staging-readiness.json",),
            "intermediate-plan": ("15-execution-specification.json", "15-slurm-script.sh"),
            "final-plan": ("16-execution-specification.json", "16-slurm-script.sh"),
            "output-request": ("16-output-preparation-request.json",),
            "output-authorize": ("16-output-preparation-authorization.json", "16-output-preparation-authorization-result.json"),
            "execution-approval-request": ("20-execution-approval-request.json",),
            "execution-authorize": ("20-execution-authorization.json", "20-execution-authorization-result.json"),
        }.get(descriptor.stage_id, ())
        if context.run_path is not None and evidence_files and all((context.run_path / name).is_file() for name in evidence_files):
            statuses[descriptor.stage_id] = {
                "status": "PASS",
                "summary": "Backend completed and required run-local evidence is present.",
                "evidence_id": evidence_files[-1],
            }
        elif not evidence_files and self._command_result_is_verified(result):
            statuses[descriptor.stage_id] = {
                "status": "PASS",
                "summary": "Backend returned a successful action-specific result; no separate record is generated by this inspection operation.",
                "evidence_id": "command-result",
            }
        else:
            statuses[descriptor.stage_id] = {
                "status": "UNVERIFIED",
                "summary": "Backend returned exit code zero; required evidence has not been validated by the workflow.",
                "evidence_id": "NOT_GENERATED",
            }

    @staticmethod
    def _command_result_is_verified(result: Any) -> bool:
        text = f"{result.stdout}\n{result.stderr}".upper()
        if result.return_code != 0 or "BLOCKED" in text or "FAIL" in text:
            return False
        return any(token in text for token in (
            "STATUS=PASS", "STATUS=READY", "STATUS=SUCCEEDED", "STATUS=AUTHORIZED",
            "_STATUS=PASS", "_STATUS=READY", "_STATUS=SUCCEEDED", "_STATUS=AUTHORIZED",
            "STATUS=SUBMITTED", "_STATUS=SUBMITTED", "STATE=COMPLETED", "_STATE=COMPLETED",
            "VERIFICATION_STATUS=PASS", "_VERIFICATION_STATUS=PASS",
            "ARTIFACT_VERIFICATION_STATUS=PASS", "_ARTIFACT_VERIFICATION_STATUS=PASS",
            "CERTIFICATION_STATUS=CERTIFIED",
        ))

    @staticmethod
    def _connection_evidence_files(context: ConsoleContext) -> tuple[Path, ...]:
        if context.run_path is None:
            return ()
        root = context.run_path / "connection-verification"
        if root.is_symlink() or not root.is_dir():
            return ()
        return tuple(sorted(
            item for item in root.glob("*.json")
            if item.is_file() and not item.is_symlink()
        ))

    def _validated_connection_evidence(self, context: ConsoleContext) -> tuple[bool, str, str]:
        files = self._connection_evidence_files(context)
        if not files:
            return False, "live connection evidence is missing; rerun the verified connect check", "NOT_GENERATED"
        path = files[-1]
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False, f"live connection evidence is malformed: {path.name}", str(path)
        observation = payload.get("observation", {}) if isinstance(payload, dict) else {}
        if not isinstance(observation, dict):
            observation = {}
        expected = context.metadata.get("connection_expectations", {})
        source = payload.get("source", {}) if isinstance(payload, dict) else {}
        source_matches = (
            isinstance(source, dict)
            and str(source.get("namespace")) == str(context.namespace)
            and str(source.get("kind")) == str(context.controller_kind)
            and str(source.get("name")) == str(context.workload_id)
            and (not context.controller_uid or str(source.get("uid")) == str(context.controller_uid))
        )
        expected_cluster = expected.get("cluster_name") if isinstance(expected, dict) else None
        expected_user = expected.get("authenticated_user") if isinstance(expected, dict) else None
        checks = {
            "run binding": payload.get("run_id") == context.run_id if isinstance(payload, dict) else False,
            "live mode": payload.get("mode") == "READ_ONLY_LIVE" if isinstance(payload, dict) else False,
            "connection state": observation.get("state") in {"DIRECT_CONNECTED", "TUNNELED_CONNECTED"},
            "TLS verification": observation.get("tls_verified") is True,
            "authentication verification": observation.get("authentication_verified") is True,
            "namespace access": observation.get("namespace_access") is True and str(observation.get("namespace")) == str(context.namespace),
            "cluster name": observation.get("kubeconfig_cluster_name") not in {None, "", "UNVERIFIED"} and (not expected_cluster or observation.get("kubeconfig_cluster_name") == expected_cluster),
            "authenticated user": observation.get("authenticated_user") not in {None, "", "UNVERIFIED"} and (not expected_user or observation.get("authenticated_user") == expected_user),
            "source binding": source_matches,
            "remote contact": observation.get("remote_contacted") is True,
            "record status": payload.get("verification_status") == "PASS" if isinstance(payload, dict) else False,
        }
        failed = tuple(name for name, passed in checks.items() if not passed)
        if failed:
            return False, "live connection evidence failed validation: " + ", ".join(failed), str(path)
        return True, "verified live Kubernetes connection, TLS, identity, namespace, and selected-source bindings", str(path)

    def _persist_workflow_event(self, context: ConsoleContext, descriptor: StageDescriptor, result: Any) -> None:
        if context.mode == "HISTORICAL_REPLAY" or context.run_path is None:
            return
        if not context.run_path.is_dir():
            return
        event = {
            "timestamp": _now(),
            "run_id": context.run_id,
            "stage_id": descriptor.stage_id,
            "risk": descriptor.risk.value,
            "argv": list(result.argv),
            "return_code": result.return_code,
            "executed": result.executed,
            "result_summary": self._result_summary(result),
        }
        with (context.run_path / "workflow-events.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event, sort_keys=True) + "\n")

    @staticmethod
    def _result_summary(result: Any) -> str:
        lines = (result.stdout or result.stderr or "").strip().splitlines()
        for line in reversed(lines):
            if any(line.startswith(prefix) for prefix in ("CHECK_STATUS=", "START_STATUS=", "CONNECTION_VERIFICATION_STATUS=", "OBSERVE_STATUS=", "ANALYZE_STATUS=", "PLAN_STATUS=")):
                return line[:500]
        return (lines[-1] if lines else "no backend result")[:500]

    def reports(self, *, run_id: str | None = None) -> None:
        roots = (self.root / "reports",)
        if (self.root / "reports").is_dir():
            self._catalog = catalog_reports(
                roots=roots,
                run_id=run_id,
                legacy_roots=(self.root / "evidence" / "cora06" / "20261027T170201Z" / "round2_generalization_gate",),
            )
        catalog = self._catalog or ReportCatalog(())
        self.emit(f"REPORTS & EVIDENCE CENTER · entries={len(catalog.entries)} · READ_ONLY")
        for entry in catalog.entries[:20]:
            self.emit(f"  {entry.run_id} / {entry.report_id}  revision={entry.revision or 'legacy'} formats={','.join(entry.formats) or 'NONE'} verification={entry.verification_status} certification={entry.certification_status}")
            self.emit(f"    proves: {entry.proves}")
            self.emit(f"    does not prove: {entry.does_not_prove}")
        if catalog.entries:
            entry = catalog.entries[-1]
            try:
                preview = catalog.preview(entry, format_name="md", limit=900)
                self.emit("  PREVIEW (bounded, controls stripped):")
                self.emit("\n".join(preview.splitlines()[:12]))
            except Exception as exc:
                self.emit(f"  PREVIEW=UNAVAILABLE:{type(exc).__name__}")
        self.log("reports-viewed")

    def evaluation(self) -> None:
        self.emit("EVALUATION PLANNING")
        self.emit("Track A/W3: PLANNED_NOT_IMPLEMENTED · controlled parity, no campaign launch")
        self.emit("Track B/W4: PLANNED_NOT_IMPLEMENTED · platform-native optimization, no campaign launch")
        self.emit("W5: PLANNED_NOT_IMPLEMENTED · no capacity provisioning")

    def walkthrough(self, family: str, *, run_id: str | None = None, execute_safe: bool = True) -> ConsoleContext:
        with tempfile.TemporaryDirectory(prefix="cora-console-") as temporary:
            temp_root = Path(temporary)
            context = self._context(family, run_id=run_id, temp_root=temp_root, fresh=self.offline_fresh)
            if family == "P0-A":
                paths = write_fixed_backend_fixture(temp_root)
                if self.offline_fixture is not None:
                    paths["fixture"] = self.offline_fixture
                context = ConsoleContext(**{**context.__dict__, "metadata": {**context.metadata, "fixed_observe_argv": [str(self.root / "demo" / "live" / "cora-live"), "indexed-observe", "--fixture", str(paths["fixture"]), "--run", context.run_id or "offline-fixed", "--namespace", "offline-fixed", "--name", "offline-indexed-job", "--cluster-identity", "offline-cluster", "--task-bindings", str(paths["bindings"]), "--container-reference", "/offline/container.sif", "--dataset-identity", "offline-dataset", "--model-identity", "offline-model", "--source-contract-hash", "a" * 64, "--output-root", "/offline/output", "--output", str(paths["output"])]}})
            stages = build_stage_registry(context)
            self.emit("")
            self.emit(f"GUIDED WORKFLOW · {family} · OFFLINE / SIMULATED · no remote side effects")
            self.emit("Scientific proof is never inferred from this walkthrough.")
            previous = None
            dispatcher = CommandDispatcher(cwd=self.root, runner=self.backend_runner)
            for descriptor in stages:
                self.stage_screen(descriptor, context, previous=previous)
                safe_replay_handlers = {"observe", "artifacts", "staging", "execution-plan", "scheduler", "prepare-verify", "prepare-inspect", "stage-inspect", "slurm-script", "final-readiness", "approval-packet", "execution-inspect", "report"}
                if execute_safe and (context.mode == "HISTORICAL_REPLAY" or family == "P0-A") and descriptor.stage_id in safe_replay_handlers and descriptor.execute_offline and descriptor.argv(context):
                    self.emit("ACTION  Offline demo executes the registered safe handler once:")
                    self.execute_stage(descriptor, context, dispatcher)
                elif descriptor.unsupported_reason:
                    if context.mode == "HISTORICAL_REPLAY" and descriptor.argv(context):
                        self.emit("ACTION  HISTORICAL_REPLAY: backend handler is bound; execution is suppressed to preserve immutable evidence.")
                        self.emit(f"         {descriptor.unsupported_reason}")
                    elif descriptor.availability in {"INTEGRATED", "IMPLEMENTED", "IMPLEMENTED_READ_ONLY", "IMPLEMENTED_OFFLINE"}:
                        self.emit(f"ACTION  BLOCKED_BY_EVIDENCE: {descriptor.unsupported_reason}")
                    elif descriptor.availability == "REQUIRES_AUTHORIZATION":
                        self.emit(f"ACTION  REQUIRES_AUTHORIZATION: {descriptor.unsupported_reason}")
                    else:
                        self.emit(f"ACTION  {StageStatus.INTEGRATION_REQUIRED.value}: {descriptor.unsupported_reason}")
                previous = descriptor
            if family == "P0-A":
                self.emit("P0-A TRUTH: Indexed shape observed; scientific task completion is UNKNOWN until result evidence is independently verified.")
            elif family == "P0-B":
                self.emit("P0-B TRUTH: NonIndexed Kubernetes completion does not establish a dynamic queue or 137-item contract; NEEDS_ADDITIONAL_EVIDENCE.")
            elif self.offline_fresh and family == "P0-C":
                self.emit("P0-C TRUTH: fresh offline workflow is a command-integrated readiness rehearsal; source observation, target validation, authorization, and execution remain blocked without their explicit live/evidence gates.")
            else:
                self.emit("P0-C TRUTH: certified reference is inspected read-only; no approval, submission, staging or report regeneration occurred.")
            return context

    def demo(self, *, family: str = "all", run_id: str | None = None) -> None:
        self.dashboard(family=None, run_id=None)
        self.emit("")
        self.connections()
        self.show_inventory()
        families = ["P0-A", "P0-B", "P0-C"] if family.lower() == "all" else [family.upper()]
        for selected in families:
            if selected not in {"P0-A", "P0-B", "P0-C"}:
                raise ValueError(f"unsupported offline family: {selected}")
            selected_context = self.walkthrough(selected, run_id=run_id if selected == "P0-C" else None)
            # Keep the Reports Center run-scoped.  An offline P0-A/P0-B
            # walkthrough must not display certified P0-C reports merely
            # because they happen to exist in the repository-wide catalog.
            self.reports(run_id=selected_context.run_id)
        self.evaluation()
        self.emit("DEMO_COMPLETE=OFFLINE_SIMULATED")
        self.emit("REMOTE_WRITES_PERFORMED=NO")
        self.emit("SLURM_SUBMISSION_ATTEMPTS=0")
        self.emit("KUBERNETES_MUTATIONS=0")

    def _select_family(self) -> str | None:
        try:
            value = input("Select family [P0-A/P0-B/P0-C] (B=back, Q=quit): ").strip().upper()
        except (EOFError, KeyboardInterrupt):
            return None
        if value in {"Q", "QUIT"}:
            return "QUIT"
        if value in {"B", "BACK", ""}:
            return None
        if value not in {"P0-A", "P0-B", "P0-C"}:
            self.emit("UNKNOWN_FAMILY=BLOCKED")
            return None
        return value

    def walkthrough_interactive(self, family: str, *, mode: str = "AUTO", run_id: str | None = None) -> bool:
        """Run one persistent workflow session over the registered backend stages."""

        if mode == "RESUME" and self._paused_workflow is not None:
            context, stages, index = self._paused_workflow
            self._paused_workflow = None
        else:
            fresh = mode in {"NEW_GOVERNED_EXECUTION", "NEW_GOVERNED_LIVE_EXECUTION"} or self.offline_fresh
            context = self._context(family, run_id=run_id, fresh=fresh, selected_workload=self.selected_workload if fresh else None)
            stages = build_stage_registry(context)
            if context.metadata.get("resumed_from_evidence"):
                index = next((number for number, item in enumerate(stages) if item.observation(context).status not in {StageStatus.PASS, StageStatus.AUTHORIZED, StageStatus.COMPLETED, StageStatus.CERTIFIED}), 0)
            else:
                index = 0
        dispatcher = CommandDispatcher(cwd=self.root, runner=self.backend_runner)
        while True:
            self.workflow_dashboard(context, stages, index)
            descriptor = stages[index]
            previous = stages[index - 1] if index else None
            self.stage_screen(descriptor, context, previous=previous)
            try:
                choice = input("\nCORA workflow [P]review [E]xecute [N]ext [D]ashboard [S]pause [?]Explain [R]eports [H]istory [V]iew [B]ack [M]ain [Q]uit: ").strip().lower()
            except (EOFError, KeyboardInterrupt):
                self.emit("SAFE_EXIT=YES")
                return True
            if choice in {"q", "quit"}:
                self.emit("SAFE_EXIT=YES")
                return True
            if choice in {"m", "main"}:
                self._paused_workflow = (context, stages, index)
                self.emit("WORKFLOW_PAUSED=YES; choose Start/Resume to continue this run")
                return False
            if choice in {"s", "pause"}:
                self._paused_workflow = (context, stages, index)
                self.emit("WORKFLOW_PAUSED=YES; no stage state was advanced")
                return False
            if choice in {"b", "back"}:
                if index == 0:
                    return False
                index -= 1
                continue
            if choice in {"p", "preview", "show"}:
                self.emit("COMMAND_PREVIEW=" + descriptor.command_line(context))
                self.emit(f"RISK={descriptor.risk.value} ENVIRONMENT={descriptor.environment} APPROVAL={descriptor.required_approval}")
                self.log("command-preview", stage=descriptor.stage_id, risk=descriptor.risk, argv=descriptor.argv(context) or ())
            elif choice in {"e", "execute"}:
                self.execute_stage(descriptor, context, dispatcher)
            elif choice in {"?", "help"}:
                self.explain(descriptor, context)
            elif choice in {"r", "reports"}:
                self.reports(run_id=context.run_id)
            elif choice in {"h", "history"}:
                self.emit("SESSION TIMELINE")
                for event in self.events[-20:]:
                    self.emit(f"  {event.at} {event.action} stage={event.stage_id or '-'} outcome={event.outcome} risk={event.risk.value}")
            elif choice in {"d", "dashboard"}:
                self.workflow_dashboard(context, stages, index)
            elif choice in {"n", "next"}:
                current = descriptor.observation(context).status
                historical_inspection = context.mode == "HISTORICAL_REPLAY"
                optional_recovery = descriptor.stage_id == "output-recovery" and descriptor.argv(context) is None
                if (historical_inspection or optional_recovery or current in {StageStatus.PASS, StageStatus.AUTHORIZED, StageStatus.COMPLETED, StageStatus.CERTIFIED}) and index < len(stages) - 1:
                    index += 1
                else:
                    self.emit(f"NEXT_BLOCKED=current status {current.value}; inspect evidence or resolve prerequisites before progressing")
            elif choice in {"v", "view"}:
                self.emit("LATER_STAGE_INSPECTION is available through the numbered stage registry; it does not change progression state.")
                for number, item in enumerate(stages):
                    self.emit(f"  {number:02d} {item.title} {item.observation(context).status.value}")
            else:
                self.emit("UNKNOWN_WORKFLOW_CONTROL; use E/N/D/P/?/R/H/V/B/M/Q")

    def interactive(self) -> None:
        first = True
        while True:
            self.dashboard(include_banner=first)
            first = False
            try:
                choice = input("\nCORA> ").strip().lower()
            except (EOFError, KeyboardInterrupt):
                self.emit("\nSAFE_EXIT=YES")
                return
            if choice in {"0", "q", "quit"}:
                self.emit("SAFE_EXIT=YES")
                return
            if choice == "2":
                self.connections(interactive=True)
            elif choice == "3":
                self.show_inventory(interactive=True)
            elif choice == "6":
                self.reports()
            elif choice == "8":
                self.evaluation()
            elif choice == "1":
                if self.live_governed and self.selected_workload is None:
                    if self.connection.observation.state not in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED}:
                        self.emit("LIVE_CONNECTION_REQUIRED=verify the configured Kubernetes connection before workload discovery")
                        self.connections(interactive=True)
                    if self.connection.observation.state not in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED}:
                        self.emit("LIVE_WORKLOAD_SELECTION_REQUIRED=discover and select a verified workload first")
                        self.emit("LIVE_DISCOVERY_BLOCKED=Kubernetes connection is not verified")
                        self.emit("LIVE_WORKFLOW_BLOCKED=Kubernetes connection is not verified; returning to main menu")
                        continue
                    self.emit("LIVE_WORKLOAD_SELECTION_REQUIRED=discover and select a verified workload first")
                    self.show_inventory(interactive=True)
                    if self.selected_workload is None:
                        self.emit("LIVE_WORKFLOW_BLOCKED=no verified workload was selected; returning to main menu")
                        continue
                if self.selected_workload is not None:
                    family_map = {
                        "FIXED_INDEPENDENT": "P0-A",
                        "DYNAMIC_INDEPENDENT": "P0-B",
                        "COORDINATED_MULTI_RANK": "P0-C",
                    }
                    family = family_map.get(self.selected_workload.semantic_family, "UNRESOLVED")
                    if family == "UNRESOLVED":
                        self.emit("WORKLOAD_BINDING=selected resource bound by namespace/kind/name/uid")
                        self.emit("SEMANTIC_FAMILY=PENDING_SOURCE_ANALYSIS; no family was guessed from names or controller type")
                    else:
                        self.emit(f"WORKLOAD_BINDING=selected inventory item mapped to {family}; no family was guessed")
                else:
                    family = self._select_family()
                if family == "QUIT":
                    self.emit("SAFE_EXIT=YES")
                    return
                if family:
                    if self._paused_workflow is not None:
                        try:
                            choice_mode = input("Paused workflow found. [R]esume it or [N]ew run? ").strip().lower()
                        except (EOFError, KeyboardInterrupt):
                            self.emit("SAFE_EXIT=YES")
                            return
                        session_mode = "RESUME" if choice_mode in {"r", "resume"} else ("NEW_GOVERNED_LIVE_EXECUTION" if self.live_governed else "NEW_GOVERNED_EXECUTION")
                    else:
                        session_mode = "NEW_GOVERNED_LIVE_EXECUTION" if self.live_governed else "NEW_GOVERNED_EXECUTION"
                    if self.walkthrough_interactive(family, mode=session_mode):
                        return
            elif choice == "5":
                family = self._select_family()
                if family == "QUIT":
                    self.emit("SAFE_EXIT=YES")
                    return
                if family:
                    try:
                        requested_run = input("Historical run ID (blank = catalog default, B=back): ").strip()
                    except (EOFError, KeyboardInterrupt):
                        self.emit("SAFE_EXIT=YES")
                        return
                    if requested_run.upper() in {"B", "BACK"}:
                        continue
                    try:
                        if self.walkthrough_interactive(family, mode="HISTORICAL_REPLAY", run_id=requested_run or None):
                            return
                    except RunResolutionError as exc:
                        self.emit(f"HISTORICAL_REPLAY_BLOCKED={exc}")
            elif choice == "4":
                self.inspect_selected_workload()
            elif choice in {"7", "9"}:
                family = self._select_family()
                if family == "QUIT":
                    self.emit("SAFE_EXIT=YES")
                    return
                if family:
                    if self.walkthrough_interactive(family, mode="NEW_GOVERNED_EXECUTION"):
                        return
            elif choice == "?":
                self.emit("CORA observes and translates execution semantics; it does not perform transparent process migration. All approvals remain explicit.")
            elif choice in {"b", "back"}:
                self.emit("MAIN_MENU_ALREADY_ACTIVE")
            else:
                self.emit("UNKNOWN_MENU_OPTION; use 0-9, ?, B, or Q")


def run_console(*, root: Path, demo: bool = False, family: str = "all", plain: bool = False, no_interactive: bool = False, json_output: bool = False, run_id: str | None = None, transcript: Path | None = None, offline_fixture: Path | None = None, offline_fresh: bool = False, live_read_only: bool = False, live_governed: bool = False) -> int:
    buffer = io.StringIO() if transcript else None
    console = GuidedConsole(root=root, plain=plain, output=buffer or sys.stdout, offline_fixture=offline_fixture, offline_fresh=offline_fresh, live_read_only=live_read_only, live_governed=live_governed)
    try:
        if json_output:
            payload = {"mode": "NEW_GOVERNED_LIVE_EXECUTION" if live_governed else "offline", "family": family, "run_id": run_id, "offline_fixture": str(offline_fixture) if offline_fixture else None, "remote_contacted": False, "mutations": {"kubernetes": 0, "remote_writes": 0, "slurm_submissions": 0}}
            text = json.dumps(payload, indent=2, sort_keys=True)
            (buffer or sys.stdout).write(text + "\n")
        elif demo:
            console.demo(family=family, run_id=run_id)
        elif no_interactive or not sys.stdin.isatty():
            console.dashboard()
            console.emit("NON_INTERACTIVE=YES; use --demo for deterministic offline walkthrough")
        else:
            console.interactive()
    except (KeyboardInterrupt, EOFError):
        console.emit("SAFE_EXIT=YES")
    except Exception as exc:
        console.emit(f"CONSOLE_ERROR={type(exc).__name__}:{exc}")
        return 2
    if buffer is not None:
        content = buffer.getvalue()
        sys.stdout.write(content)
        transcript = transcript.expanduser()
        if transcript.exists() or transcript.is_symlink():
            raise FileExistsError(f"transcript already exists: {transcript}")
        transcript.parent.mkdir(parents=True, exist_ok=True)
        transcript.write_text(_strip_control(content), encoding="utf-8", errors="strict")
    return 0

