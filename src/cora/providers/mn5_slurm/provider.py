"""MN5/Slurm provider with read-only discovery and no-op mutation boundary."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cora.capabilities.target import load_declared_target_profile, normalize_target_capability
from cora.capabilities.models import MemoryAllocationPolicy
from cora.core.models import ExecutionBlueprint, ExecutionRecord, TargetCapabilityPassport

from .artifacts import build_unresolved_artifact_plan
from .discovery import discover_live_capabilities, inspect_endpoint_visibility, reconcile_declared_and_live
from .models import (
    ArtifactMaterializationPlan,
    MN5ProviderConfig,
    ProviderExecutionPlan,
    ProviderRenderResult,
    ProviderValidationReport,
    ValidationStatus,
    WritablePathContract,
)
from .renderer import render_slurm_script
from .transport import CommandTransport, MN5SSHTransport
from .validation import validate_provider_execution_plan


class ProviderActionBlocked(RuntimeError):
    pass


class MN5SlurmProvider:
    """Provider boundary; CORA-05A never invokes mutation methods."""

    def __init__(
        self,
        declared_capabilities: TargetCapabilityPassport,
        *,
        config: MN5ProviderConfig | None = None,
        transport: CommandTransport | None = None,
    ) -> None:
        self.config = config or MN5ProviderConfig.from_environment()
        self._declared = declared_capabilities
        self._transport = transport or MN5SSHTransport(self.config)
        self._passport = declared_capabilities
        self._last_report: ProviderValidationReport | None = None

    @classmethod
    def from_profile(cls, profile_path: str | Path, *, config: MN5ProviderConfig | None = None, transport: CommandTransport | None = None) -> "MN5SlurmProvider":
        profile = load_declared_target_profile(profile_path)
        envelope = normalize_target_capability(profile)
        return cls(envelope.passport, config=config, transport=transport)

    def capabilities(self) -> TargetCapabilityPassport:
        return self._passport

    def discover_capabilities(self, *, captured_at: datetime | None = None) -> ProviderValidationReport:
        passport, report = discover_live_capabilities(
            self._declared,
            self.config,
            self._transport,
            captured_at=captured_at,
        )
        transfer_visibility = inspect_endpoint_visibility(
            endpoint=self.config.transfer_host,
            username=self.config.transfer_user,
            staging_root=self.config.target_staging_root,
            transport=MN5SSHTransport(self.config.model_copy(update={
                "host": self.config.transfer_host,
                "user": self.config.transfer_user,
            })),
        )
        report = report.model_copy(update={
            "transfer_endpoint": self.config.transfer_host,
            "transfer_user": self.config.transfer_user,
            "transfer_visibility": transfer_visibility,
        })
        if transfer_visibility.status is not ValidationStatus.PASS:
            report = report.model_copy(update={
                "status": ValidationStatus.PARTIAL,
                "unresolved_findings": tuple(sorted(set(
                    report.unresolved_findings + ("TRANSFER_STAGING_ROOT_UNVERIFIED",)
                )))
            })
        self._passport = reconcile_declared_and_live(self._declared, passport, report)
        self._last_report = report
        return report

    def validate_plan(self, blueprint: ExecutionBlueprint) -> ProviderValidationReport:
        report = self._last_report or self.discover_capabilities(captured_at=blueprint.created_at)
        return report

    def prepare(
        self,
        blueprint: ExecutionBlueprint,
        artifacts: ArtifactMaterializationPlan | None = None,
        *,
        validation_report: ProviderValidationReport | None = None,
    ) -> ProviderExecutionPlan:
        candidate = blueprint.selected_candidate
        if candidate.rank_count is None:
            raise ValueError("provider preparation requires a candidate rank count")
        artifact_plan = artifacts or build_unresolved_artifact_plan(
            target_id=self.config.target_id,
            target_staging_root=self.config.target_staging_root,
            created_at=blueprint.created_at,
        )
        unresolved = list(artifact_plan.unresolved_artifacts)
        report = validation_report or self._last_report or self.discover_capabilities(captured_at=blueprint.created_at)
        if report.status is not ValidationStatus.PASS:
            unresolved.extend(report.unresolved_findings)
            unresolved.append("TARGET_CAPABILITY_VALIDATION_NOT_PASS")
        account = self.config.account or report.account
        partition = self.config.partition or report.default_partition
        qos = self.config.qos or report.default_qos
        output_reference = self.config.output_reference or (
            f"{self.config.target_staging_root.rstrip('/')}/cora/executions/{blueprint.blueprint_id}/output"
            if self.config.target_staging_root else None
        )
        runtime = report.container_runtime
        container_reference = next(
            (
                item.target_reference
                for item in artifact_plan.items
                if item.action.value == "CONVERT_CONTAINER" and item.target_reference
            ),
            None,
        )
        input_references = tuple(
            item.target_reference
            for item in artifact_plan.items
            if item.target_reference and item.action.value != "CONVERT_CONTAINER"
        )
        if account is None:
            unresolved.append("ACCOUNT_UNRESOLVED")
        if partition is None:
            unresolved.append("PARTITION_UNRESOLVED")
        if self.config.target_staging_root is None:
            unresolved.append("TARGET_STAGING_ROOT_UNRESOLVED")
        if output_reference is None:
            unresolved.append("OUTPUT_REFERENCE_UNRESOLVED")
        if runtime is None:
            unresolved.append("CONTAINER_RUNTIME_UNVERIFIED")
        if container_reference is None:
            unresolved.append("TARGET_CONTAINER_REFERENCE_UNRESOLVED")
        policy_value = self._passport.memory.metadata.get(
            "allocation_policy", self.config.memory_policy.value
        )
        try:
            memory_policy = MemoryAllocationPolicy(policy_value)
        except ValueError:
            memory_policy = MemoryAllocationPolicy.UNRESOLVED
            unresolved.append("MEMORY_POLICY_UNRESOLVED")
        per_cpu_text = self._passport.memory.metadata.get(
            "memory_per_requested_cpu_gb", str(self.config.memory_per_requested_cpu_gb)
        )
        try:
            memory_per_cpu = None if per_cpu_text in {"", "unknown", "None"} else float(per_cpu_text)
        except ValueError:
            memory_per_cpu = None
        if memory_policy is MemoryAllocationPolicy.CPU_DERIVED:
            if memory_per_cpu is None or self.config.cpus_per_task is None or self.config.tasks is None:
                unresolved.append("CPU_DERIVED_MEMORY_POLICY_INCOMPLETE")
            derived_per_rank = (
                self.config.cpus_per_task * memory_per_cpu
                if memory_per_cpu is not None and self.config.cpus_per_task is not None else None
            )
            derived_per_node = (
                derived_per_rank * self.config.tasks_per_node
                if derived_per_rank is not None and self.config.tasks_per_node is not None else None
            )
            derived_aggregate = (
                derived_per_rank * self.config.tasks
                if derived_per_rank is not None and self.config.tasks is not None else None
            )
            slurm_memory = None
            explicit_memory_directive = None
            memory_semantics = (
                "CPU_DERIVED; MN5 operator-declared policy provides "
                f"{memory_per_cpu:g} GB per requested CPU; "
                "no explicit Slurm memory directive; "
                f"{derived_per_rank:g} GB per rank; "
                f"{derived_per_node:g} GB per node for {self.config.tasks_per_node} tasks per node; "
                f"{derived_aggregate:g} GB aggregate for {self.config.tasks} tasks"
                if memory_per_cpu is not None else "CPU_DERIVED_MEMORY_POLICY_UNRESOLVED"
            )
        else:
            derived_per_rank = None
            derived_per_node = None
            derived_aggregate = None
            slurm_memory = "6G" if self.config.memory == "6Gi" else self.config.memory
            explicit_memory_directive = slurm_memory
            memory_semantics = "SOURCE_DERIVED_BASELINE_EXPLICIT_TARGET_REQUEST"
        return ProviderExecutionPlan(
            target_id=self.config.target_id,
            candidate_id=candidate.candidate_id,
            execution_mode=blueprint.execution_mode,
            scheduler_shape=candidate.scheduler_shape or "coordinated allocation",
            nodes=self.config.requested_nodes,
            tasks=self.config.tasks or candidate.rank_count,
            tasks_per_node=self.config.tasks_per_node,
            cpus_per_task=self.config.cpus_per_task,
            memory=slurm_memory,
            memory_semantics=memory_semantics,
            memory_policy=memory_policy,
            memory_per_requested_cpu_gb=memory_per_cpu,
            derived_memory_per_rank_gb=derived_per_rank,
            derived_memory_per_node_gb=derived_per_node,
            derived_memory_aggregate_gb=derived_aggregate,
            source_memory_baseline=self.config.source_memory_baseline,
            explicit_memory_directive=explicit_memory_directive,
            rank_count=candidate.rank_count,
            application_launcher=candidate.application_launcher or "COORDINATED_RANK_LAUNCHER",
            container_runtime=runtime,
            container_runtime_version=report.container_runtime_version,
            container_runtime_binary=(
                self.config.singularity_binary
                if runtime == "SINGULARITY_CE"
                else runtime.lower() if runtime else None
            ),
            container_runtime_module=self.config.singularity_module if runtime == "SINGULARITY_CE" else None,
            container_reference=container_reference,
            input_references=input_references,
            writable_paths=(
                WritablePathContract(
                    container_path="/outputs",
                    host_path=output_reference,
                    access_mode="READ_WRITE",
                    purpose="SCIENTIFIC_OUTPUT",
                    required=True,
                    scope="EXECUTION",
                ),
            ) if output_reference else (),
            output_reference=output_reference,
            account=account,
            partition=partition,
            qos=qos,
            walltime=self.config.walltime,
            environment_mapping={
                "MASTER_ADDR": "first allocated hostname",
                "MASTER_PORT": str(self.config.master_port),
                "WORLD_SIZE": "SLURM_NTASKS",
                "RANK": "SLURM_PROCID",
                "LOCAL_RANK": "SLURM_LOCALID",
            },
            application_command=self.config.application_command,
            artifact_plan_id=artifact_plan.plan_id,
            provider_assumptions=(
                "source-derived baseline: 4 CPU and 6Gi memory per rank",
                "scheduler allocation and application ranks are distinct",
                f"target memory policy: {memory_policy.value}",
            ),
            validation_status=ValidationStatus.PASS if not unresolved else ValidationStatus.BLOCKED,
            unresolved_requirements=tuple(sorted(set(unresolved))),
            master_port=self.config.master_port,
            rendezvous_address_source="first allocated hostname via Slurm allocation",
            experiment_placement_policy=self.config.experiment_placement_policy,
            semantic_cross_node_requirement=self.config.semantic_cross_node_requirement,
            control_endpoint=self.config.host,
            transfer_endpoint=self.config.transfer_host,
            transfer_user=self.config.transfer_user,
            target_staging_root=self.config.target_staging_root,
        )

    def render(self, plan: ProviderExecutionPlan | ExecutionBlueprint) -> ProviderRenderResult:
        if isinstance(plan, ExecutionBlueprint):
            plan = self.prepare(plan)
        return render_slurm_script(plan)

    def submit(self, blueprint: ExecutionBlueprint) -> ExecutionRecord:
        raise ProviderActionBlocked("real submission is forbidden in CORA-05A")

    def status(self, execution_id: str) -> ExecutionRecord:
        raise ProviderActionBlocked("status access is not invoked in CORA-05A")

    def logs(self, execution_id: str) -> Any:
        raise ProviderActionBlocked("logs access is not invoked in CORA-05A")

    def cancel(self, execution_id: str) -> Any:
        raise ProviderActionBlocked("cancellation is forbidden in CORA-05A")

    def collect_results(self, execution_id: str) -> Any:
        raise ProviderActionBlocked("result collection is not invoked in CORA-05A")

    def collect_metrics(self, execution_id: str) -> Any:
        raise ProviderActionBlocked("metric collection is not invoked in CORA-05A")
