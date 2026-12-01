"""Data-driven stage registry bound to existing ``cora-live`` operations."""

from __future__ import annotations

import os
import json
import shlex
import subprocess
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Callable, Sequence

from .models import CommandResult, ConsoleContext, RiskClass, StageObservation, StageStatus


CommandBuilder = Callable[[ConsoleContext], tuple[str, ...] | None]


def _root(context: ConsoleContext) -> Path:
    return Path(__file__).resolve().parents[3]


def _launcher(context: ConsoleContext) -> str:
    # The launcher is the same installed executable an operator uses.  It is
    # invoked with shell=False, so workload names and paths cannot inject shell
    # syntax.
    return str(_root(context) / "demo" / "live" / "cora-live")


def _run_arg(context: ConsoleContext) -> tuple[str, ...]:
    return ("--run", context.run_id) if context.run_id else ()


def _connect(context: ConsoleContext) -> tuple[str, ...]:
    if context.mode == "HISTORICAL_REPLAY" and context.run_id:
        return (_launcher(context), "doctor", "--run", context.run_id)
    if context.mode == "NEW_GOVERNED_LIVE_EXECUTION":
        args = (_launcher(context), "connect", "check", "--live")
        if context.run_id:
            args += ("--run", context.run_id)
        if context.namespace:
            args += ("--namespace", context.namespace)
        return args
    return (_launcher(context), "connect", "check")


@dataclass(frozen=True)
class StageDescriptor:
    stage_id: str
    phase: int
    title: str
    purpose: str
    risk: RiskClass
    command_builder: CommandBuilder | None
    environment: str
    required_evidence: tuple[str, ...] = ()
    required_approval: str = "NONE"
    next_action: str = "Inspect the next evidence-backed stage."
    execute_offline: bool = False
    unsupported_reason: str | None = None
    availability: str = "IMPLEMENTED"

    def argv(self, context: ConsoleContext) -> tuple[str, ...] | None:
        if self.command_builder is None:
            return None
        return self.command_builder(context)

    def command_line(self, context: ConsoleContext) -> str:
        argv = self.argv(context)
        return shlex.join(argv) if argv else "command unavailable — missing handler"

    def observation(self, context: ConsoleContext) -> StageObservation:
        payload = context.metadata.get("stage_statuses", {})
        value = payload.get(self.stage_id, {}) if isinstance(payload, dict) else {}
        if isinstance(value, StageObservation):
            return value
        if not isinstance(value, dict):
            value = {}
        try:
            status = StageStatus(str(value.get("status", "NOT_RUN")))
        except ValueError:
            status = StageStatus.UNVERIFIED
        return StageObservation(
            stage_id=self.stage_id,
            status=status,
            evidence_id=str(value.get("evidence_id", "NOT_GENERATED")),
            evidence_hash=str(value.get("evidence_hash", "UNVERIFIED")),
            timestamp=str(value.get("timestamp", "UNKNOWN")),
            summary=str(value.get("summary", "No evidence has been observed.")),
            report_paths=tuple(str(item) for item in value.get("report_paths", ())),
            findings=tuple(str(item) for item in value.get("findings", ())),
        )


def _fixed_observe(context: ConsoleContext) -> tuple[str, ...] | None:
    command = context.metadata.get("fixed_observe_argv")
    return tuple(str(item) for item in command) if isinstance(command, (list, tuple)) else None


def _observe_command(context: ConsoleContext) -> tuple[str, ...] | None:
    if context.run_id is None:
        return None
    fixture = context.metadata.get("offline_observe_fixture")
    if context.mode == "OFFLINE_SIMULATION" and isinstance(fixture, str) and fixture:
        return _with_run(context, "observe", "--offline-fixture", fixture)
    return _with_run(context, "observe")


def _historical_report(context: ConsoleContext) -> tuple[str, ...] | None:
    if not context.run_id:
        return None
    return (_launcher(context), "report-inspect", "--run", context.run_id)


def _local(command: str, context: ConsoleContext) -> tuple[str, ...]:
    return (_launcher(context), command, *_run_arg(context))


def _run_json(context: ConsoleContext, name: str) -> dict[str, object] | None:
    """Read one run-local record for command binding; never invent values."""

    if context.run_path is None:
        return None
    path = context.run_path / name
    if path.is_symlink() or not path.is_file():
        return None
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) else None


def _operator_input(context: ConsoleContext, name: str) -> object | None:
    values = context.metadata.get("operator_inputs", {})
    return values.get(name) if isinstance(values, dict) else None


def _operator_string(context: ConsoleContext, name: str) -> str | None:
    value = _operator_input(context, name)
    return value if isinstance(value, str) and value else None


def _first_run_json(context: ConsoleContext, names: tuple[str, ...]) -> dict[str, object] | None:
    for name in names:
        value = _run_json(context, name)
        if value is not None:
            return value
    return None


def _nested_json(context: ConsoleContext, directory: str, name: str) -> dict[str, object] | None:
    if context.run_path is None:
        return None
    root = context.run_path / directory
    if root.is_symlink() or not root.is_dir():
        return None
    for path in sorted(root.glob(f"*/{name}")):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(value, dict):
            return value
    return None


def _nested_id(context: ConsoleContext, directory: str, filename: str) -> str | None:
    if context.run_path is None:
        return None
    root = context.run_path / directory
    if root.is_symlink() or not root.is_dir():
        return None
    values = [item.name for item in root.iterdir() if item.is_dir() and not item.is_symlink() and (item / filename).is_file()]
    return sorted(values)[-1] if values else None


def _with_run(context: ConsoleContext, command: str, *args: str) -> tuple[str, ...] | None:
    if not context.run_id:
        return None
    return (_launcher(context), command, "--run", context.run_id, *args)


def _run_init_command(context: ConsoleContext) -> tuple[str, ...] | None:
    if not context.run_id:
        return None
    if context.mode == "HISTORICAL_REPLAY":
        return _with_run(context, "show")
    argv = [_launcher(context), "start", "--run-id", context.run_id, "--workload", context.fixture_family or "UNKNOWN", "--namespace", context.namespace or "UNKNOWN", "--kind", context.controller_kind or "UNKNOWN", "--name", context.workload_id or "UNKNOWN"]
    uid = context.controller_uid or (context.metadata.get("live_selected_uid") if isinstance(context.metadata.get("live_selected_uid"), str) else None)
    if uid:
        argv.extend(("--uid", uid))
    argv.append("--no-activate")
    return tuple(argv)


def _selection_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _run_json(context, "11-candidate-selection.json")
    selection = value.get("selection") if isinstance(value, dict) else None
    if not isinstance(selection, dict):
        candidate = _operator_string(context, "candidate_id")
        selected_by = _operator_string(context, "selected_by")
        reason = _operator_string(context, "selection_reason")
    else:
        candidate = selection.get("selected_candidate_id")
        selected_by = selection.get("selected_by")
        reason = selection.get("reason")
    if not all(isinstance(item, str) and item for item in (candidate, selected_by, reason)):
        return None
    return _with_run(context, "select", "--candidate-id", candidate, "--selected-by", selected_by, "--reason", reason)


def _preparation_authorize_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _run_json(context, "12-preparation-authorization.json")
    authorization = value.get("authorization") if isinstance(value, dict) else None
    if not isinstance(authorization, dict):
        decision = _operator_string(context, "preparation_decision")
        authorized_by = _operator_string(context, "preparation_authorized_by")
        reason = _operator_string(context, "preparation_reason")
    else:
        decision = authorization.get("decision")
        authorized_by = authorization.get("authorized_by")
        reason = authorization.get("reason")
    if not all(isinstance(item, str) and item for item in (decision, authorized_by, reason)):
        return None
    return _with_run(context, "authorize-preparation", "--decision", decision, "--authorized-by", authorized_by, "--reason", reason)


def _conversion_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _nested_json(context, "artifact-preparation", "attempt-start.json")
    command = value.get("conversion_command") if isinstance(value, dict) else None
    binary = command[0] if isinstance(command, list) and command and all(isinstance(item, str) for item in command) else _operator_string(context, "conversion_binary")
    if not binary:
        return None
    attempt = _operator_string(context, "conversion_attempt_id")
    args = ["--conversion-binary", binary]
    if attempt:
        args.extend(("--attempt-id", attempt))
    return _with_run(context, "prepare-convert", *args)


def _prepare_verify_command(context: ConsoleContext) -> tuple[str, ...] | None:
    attempt = _nested_id(context, "artifact-preparation", "preparation-evidence.json")
    attempt = attempt or _operator_string(context, "conversion_attempt_id")
    return _with_run(context, "prepare-verify", "--attempt-id", attempt) if attempt else None


def _stage_request_json(context: ConsoleContext) -> dict[str, object] | None:
    value = _run_json(context, "13-staging-request.json")
    request = value.get("request") if isinstance(value, dict) else None
    if isinstance(request, dict):
        return request
    keys = ("staging_request_id", "ssh_host", "ssh_user", "transfer_host", "transfer_user", "destination", "approved_target_root", "created_by")
    values = {key: _operator_string(context, key) for key in keys}
    if not all(values.values()):
        return None
    return {
        "staging_request_id": values["staging_request_id"],
        "ssh_host": values["ssh_host"],
        "ssh_user": values["ssh_user"],
        "transfer_host": values["transfer_host"],
        "transfer_user": values["transfer_user"],
        "destination_path": values["destination"],
        "approved_target_root": values["approved_target_root"],
        "created_by": values["created_by"],
        "target_platform": _operator_string(context, "target_platform") or "mn5",
        "target_identity": _operator_string(context, "target_identity") or "mn5",
        "source_conversion_attempt_id": _operator_string(context, "conversion_attempt_id"),
    }


def _stage_preflight_command(context: ConsoleContext) -> tuple[str, ...] | None:
    request = _stage_request_json(context)
    conversion = _nested_id(context, "artifact-preparation", "preparation-evidence.json")
    if not request or not conversion:
        return None
    args = ["--conversion-attempt-id", conversion]
    if context.mode != "NEW_GOVERNED_LIVE_EXECUTION":
        args.append("--offline")
    return _with_run(context, "stage-preflight", *args)


def _stage_request_command(context: ConsoleContext) -> tuple[str, ...] | None:
    request = _stage_request_json(context)
    if not request:
        return None
    values = (request.get("source_conversion_attempt_id"), request.get("staging_request_id"), request.get("ssh_host"), request.get("ssh_user"), request.get("transfer_host"), request.get("transfer_user"), request.get("destination_path"), request.get("approved_target_root"), request.get("created_by"))
    if not all(isinstance(item, str) and item for item in values):
        return None
    conversion, request_id, host, user, transfer_host, transfer_user, destination, root, created_by = values
    return _with_run(context, "stage-request", "--conversion-attempt-id", conversion, "--request-id", request_id, "--ssh-host", host, "--ssh-user", user, "--transfer-host", transfer_host, "--transfer-user", transfer_user, "--destination", destination, "--approved-target-root", root, "--created-by", created_by)


def _stage_authorize_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _run_json(context, "13-staging-authorization.json")
    authorization = value.get("authorization") if isinstance(value, dict) else None
    request = _stage_request_json(context)
    conversion = request.get("source_conversion_attempt_id") if request else None
    if not isinstance(authorization, dict):
        values = (_operator_string(context, "staging_decision"), _operator_string(context, "staging_authorized_by"), _operator_string(context, "staging_reason"))
    else:
        values = (authorization.get("decision"), authorization.get("authorized_by"), authorization.get("reason"))
    conversion = conversion or _operator_string(context, "conversion_attempt_id")
    if not isinstance(conversion, str):
        return None
    if not all(isinstance(item, str) and item for item in values):
        return None
    decision, authorized_by, reason = values
    return _with_run(context, "stage-authorize", "--conversion-attempt-id", conversion, "--decision", decision, "--authorized-by", authorized_by, "--reason", reason)


def _stage_attempt_command(context: ConsoleContext, command: str) -> tuple[str, ...] | None:
    attempt = _nested_id(context, "artifact-staging", "staging-evidence.json")
    attempt = attempt or _operator_string(context, "staging_attempt_id")
    return _with_run(context, command, "--attempt-id", attempt) if attempt else None


def _readiness_attempts(context: ConsoleContext) -> tuple[str, str] | None:
    conversion = _nested_id(context, "artifact-preparation", "preparation-evidence.json")
    staging = _nested_id(context, "artifact-staging", "staging-evidence.json")
    if not conversion or not staging:
        return None
    return conversion, staging


def _post_staging_command(context: ConsoleContext, command: str) -> tuple[str, ...] | None:
    attempts = _readiness_attempts(context)
    specification = _first_run_json(context, ("16-execution-specification.json", "15-execution-specification.json"))
    walltime = None
    if isinstance(specification, dict):
        review = specification.get("walltime_review")
        if isinstance(review, dict):
            walltime = review.get("walltime")
    walltime = walltime or _operator_string(context, "walltime")
    if not attempts or not isinstance(walltime, str):
        return None
    conversion, staging = attempts
    return _with_run(context, command, "--conversion-attempt-id", conversion, "--staging-attempt-id", staging, "--walltime", walltime)


def _final_plan_command(context: ConsoleContext) -> tuple[str, ...] | None:
    specification = _first_run_json(context, ("16-execution-specification.json", "15-execution-specification.json"))
    if not specification:
        return None
    review = specification.get("walltime_review")
    hold = specification.get("hold_policy")
    attempts = _readiness_attempts(context)
    review = review if isinstance(review, dict) else {}
    hold = hold if isinstance(hold, dict) else {}
    if not attempts:
        return None
    values = (review.get("walltime"), review.get("reviewed_by"), review.get("source"), review.get("reason"), hold.get("policy"), hold.get("selected_by"), hold.get("reason"))
    operator_values = (
        review.get("walltime") or _operator_string(context, "walltime"),
        review.get("reviewed_by") or _operator_string(context, "walltime_reviewed_by"),
        review.get("source") or _operator_string(context, "walltime_source"),
        review.get("reason") or _operator_string(context, "walltime_reason"),
        hold.get("policy") or _operator_string(context, "hold_policy"),
        hold.get("selected_by") or _operator_string(context, "hold_selected_by"),
        hold.get("reason") or _operator_string(context, "hold_reason"),
    )
    if not all(isinstance(item, str) and item for item in operator_values):
        return None
    values = operator_values
    walltime, reviewed_by, source, reason, policy, selected_by, hold_reason = values
    return _with_run(context, "final-execution-plan", "--conversion-attempt-id", attempts[0], "--staging-attempt-id", attempts[1], "--revision", "16", "--walltime", walltime, "--walltime-reviewed-by", reviewed_by, "--walltime-source", source, "--walltime-reason", reason, "--hold-policy", policy, "--hold-selected-by", selected_by, "--hold-reason", hold_reason)


def _output_request_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _run_json(context, "16-output-preparation-request.json")
    if not value:
        value = {key: _operator_string(context, key) for key in ("output_request_id", "approved_project_root", "output_requested_by", "output_reason")}
        value = {"request_id": value.get("output_request_id"), "approved_project_root": value.get("approved_project_root"), "requested_by": value.get("output_requested_by"), "reason": value.get("output_reason")}
    values = (value.get("request_id"), value.get("approved_project_root"), value.get("requested_by"), value.get("reason"))
    if not all(isinstance(item, str) and item for item in values):
        return None
    request_id, root, requested_by, reason = values
    return _with_run(context, "output-request", "--request-id", request_id, "--approved-project-root", root, "--requested-by", requested_by, "--reason", reason)


def _output_authorize_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _run_json(context, "16-output-preparation-authorization.json")
    if not value:
        value = {
            "decision": _operator_string(context, "output_decision"),
            "authorized_by": _operator_string(context, "output_authorized_by"),
            "reason": _operator_string(context, "output_reason"),
        }
    authorization = value.get("authorization") if isinstance(value.get("authorization"), dict) else value
    if not isinstance(authorization, dict):
        authorization = {"decision": _operator_string(context, "output_decision"), "authorized_by": _operator_string(context, "output_authorized_by"), "reason": _operator_string(context, "output_reason")}
    values = (authorization.get("decision"), authorization.get("authorized_by"), authorization.get("reason"))
    if not all(isinstance(item, str) and item for item in values):
        return None
    decision, authorized_by, reason = values
    return _with_run(context, "output-authorize", "--decision", decision, "--authorized-by", authorized_by, "--reason", reason)


def _output_attempt_command(context: ConsoleContext) -> tuple[str, ...] | None:
    attempt = _nested_id(context, "output-preparation", "preparation-evidence.json")
    attempt = attempt or _operator_string(context, "output_attempt_id")
    return _with_run(context, "output-prepare", "--attempt-id", attempt) if attempt else None


def _output_recovery_command(context: ConsoleContext, command: str) -> tuple[str, ...] | None:
    value = _run_json(context, "17-output-recovery-request.json")
    if not value:
        return None
    values = (value.get("recovery_request_id"), value.get("failed_attempt_id"), value.get("expected_owner"), value.get("requested_by"), value.get("reason"))
    if not all(isinstance(item, str) and item for item in values):
        return None
    request_id, failed_attempt, owner, requested_by, reason = values
    if command == "output-recovery-request":
        return _with_run(context, command, "--request-id", request_id, "--failed-attempt-id", failed_attempt, "--expected-owner", owner, "--requested-by", requested_by, "--reason", reason)
    if command == "output-recover":
        attempt = _nested_id(context, "output-recovery", "recovery-evidence.json")
        return _with_run(context, command, "--attempt-id", attempt) if attempt else None
    authorization = _run_json(context, "17-output-recovery-authorization.json")
    auth = authorization.get("authorization") if isinstance(authorization, dict) and isinstance(authorization.get("authorization"), dict) else authorization
    if not isinstance(auth, dict):
        return None
    auth_values = (auth.get("decision"), auth.get("authorized_by"), auth.get("reason"))
    if not all(isinstance(item, str) and item for item in auth_values):
        return None
    decision, authorized_by, auth_reason = auth_values
    return _with_run(context, command, "--decision", decision, "--authorized-by", authorized_by, "--reason", auth_reason)


def _execution_approval_request_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _run_json(context, "20-execution-approval-request.json")
    if not value:
        value = {"request_id": _operator_string(context, "execution_request_id"), "requested_by": _operator_string(context, "execution_requested_by"), "reason": _operator_string(context, "execution_request_reason")}
    values = (value.get("request_id"), value.get("requested_by"), value.get("reason"))
    if not all(isinstance(item, str) and item for item in values):
        return None
    return _with_run(context, "execution-approval-request", "--request-id", values[0], "--requested-by", values[1], "--reason", values[2])


def _execution_authorize_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _run_json(context, "20-execution-authorization.json")
    if not value:
        value = {"authorization_id": _operator_string(context, "execution_authorization_id"), "decision": _operator_string(context, "execution_decision"), "authorized_by": _operator_string(context, "execution_authorized_by"), "reason": _operator_string(context, "execution_reason")}
    values = (value.get("authorization_id"), value.get("decision"), value.get("authorized_by"), value.get("reason"))
    if not all(isinstance(item, str) and item for item in values):
        return None
    return _with_run(context, "execution-authorize", "--authorization-id", values[0], "--decision", values[1], "--authorized-by", values[2], "--reason", values[3])


def _submission_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _nested_json(context, "execution-submission", "submission-evidence.json")
    attempt = value.get("attempt_id") if isinstance(value, dict) else None
    attempt = attempt or _operator_string(context, "submission_attempt_id")
    return _with_run(context, "execution-submit", "--attempt-id", attempt) if isinstance(attempt, str) and attempt else None


def _status_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _nested_json(context, "execution-submission", "submission-evidence.json")
    job_id = value.get("job_id") if isinstance(value, dict) else None
    if not isinstance(job_id, str) or not job_id:
        return None
    return _with_run(context, "execution-status", "--live", "--job-id", job_id)


def _results_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _nested_json(context, "execution-results", "result-evidence.json")
    result_id = value.get("result_id") if isinstance(value, dict) else None
    result_id = result_id or _operator_string(context, "result_id")
    return _with_run(context, "execution-results", "--live", "--result-id", result_id) if isinstance(result_id, str) and result_id else None


def _artifact_verify_command(context: ConsoleContext) -> tuple[str, ...] | None:
    value = _nested_json(context, "execution-artifact-verification", "artifact-verification.json")
    verification_id = value.get("verification_id") if isinstance(value, dict) else None
    verification_id = verification_id or _operator_string(context, "verification_id")
    return _with_run(context, "execution-artifact-verify", "--live", "--verification-id", verification_id) if isinstance(verification_id, str) and verification_id else None


def build_stage_registry(context: ConsoleContext) -> tuple[StageDescriptor, ...]:
    """Return the supported stages for a context.

    Every descriptor has one real CORA command (or explicitly says that no
    handler exists).  The registry is presentation metadata; it does not
    grant an approval or collapse governance stages.
    """

    live = context.mode == "NEW_GOVERNED_LIVE_EXECUTION"
    observe_builder = _fixed_observe if context.fixture_family == "P0-A" and context.metadata.get("fixed_observe_argv") else (_observe_command if (live or context.fixture_family == "P0-C") else None)
    stages = (
        StageDescriptor("connect", 0, "CONNECT AND VERIFY", "Inspect configured endpoints and identity without contacting live systems by default.", RiskClass.READ_ONLY_LOCAL, _connect, "LOCAL", ("operator configuration",), next_action="Explicitly check a connection through the approved adapter.", execute_offline=True, availability="IMPLEMENTED_OFFLINE"),
        StageDescriptor("observe", 1, "DISCOVER AND OBSERVE", "Capture a bounded Kubernetes source snapshot and controller evidence.", RiskClass.READ_ONLY_K8S, observe_builder, "K8S_READ_ONLY", ("source snapshot",), next_action="Review the observed workload and its evidence strength.", execute_offline=context.fixture_family == "P0-A" or (context.fixture_family == "P0-C" and bool(context.metadata.get("offline_observe_fixture"))), unsupported_reason="Live Kubernetes access is disabled; the explicit offline adapter is required." if context.fixture_family != "P0-B" else "P0-B queue and claim semantics require additional evidence.", availability="IMPLEMENTED_OFFLINE_FIXTURE" if context.fixture_family in {"P0-A", "P0-C"} and context.mode == "OFFLINE_SIMULATION" else ("ADDITIONAL_EVIDENCE" if context.fixture_family == "P0-B" else "IMPLEMENTED_READ_ONLY")),
        StageDescriptor("semantics", 2, "UNDERSTAND SEMANTICS", "Interpret task, rank, dependency and scientific completion semantics.", RiskClass.LOCAL_ARTIFACT_WRITE, lambda c: _with_run(c, "analyze") if c.fixture_family == "P0-C" else None, "LOCAL", ("source snapshot",), next_action="Inspect semantic classification before mapping.", execute_offline=context.mode == "OFFLINE_SIMULATION", unsupported_reason="The handler writes run-local semantic evidence; historical replay suppresses it to preserve evidence.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "INTEGRATION_MISSING"),
        StageDescriptor("mapping", 3, "MAP AND HUMAN REVIEW", "Compare candidate target architectures without selecting one automatically.", RiskClass.READ_ONLY_MN5, lambda c: _with_run(c, "plan") if c.fixture_family == "P0-C" else None, "LOCAL_AND_MN5_READ_ONLY", ("semantic evidence",), next_action="Review candidate alternatives and require explicit selection.", execute_offline=False, unsupported_reason="The handler writes planning evidence and performs target discovery; historical replay suppresses it.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "INTEGRATION_MISSING"),
        StageDescriptor("selection", 3, "HUMAN CANDIDATE SELECTION", "Bind an explicitly supplied candidate ID to the active run.", RiskClass.LOCAL_ARTIFACT_WRITE, _selection_command, "LOCAL", ("candidate review packet",), "HUMAN_SELECTION", next_action="Only a human-provided candidate can advance the run.", unsupported_reason="Selection is never automatic; command inputs are derived only from explicit evidence.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("blueprint", 4, "EXECUTION BLUEPRINT", "Validate the selected architecture and immutable identity bindings.", RiskClass.LOCAL_ARTIFACT_WRITE, lambda c: _with_run(c, "blueprint", "--execution-mode", "EXECUTION") if c.fixture_family == "P0-C" else None, "LOCAL", ("selection",), "PREPARATION_AUTHORIZATION", next_action="Review artifact and target preparation prerequisites.", unsupported_reason="The handler writes immutable blueprint evidence; historical replay suppresses regeneration.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "INTEGRATION_MISSING"),
        StageDescriptor("artifacts", 5, "PREPARE ARTIFACTS", "Verify and, only under separate authorization, prepare container artifacts.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "prepare-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("artifact manifest",), "CONVERT_CONTAINER", next_action="Review preflight and separate conversion authorization.", execute_offline=context.fixture_family == "P0-C", unsupported_reason="Conversion is authorized separately; replay executes only immutable inspection.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "REQUIRES_AUTHORIZATION"),
        StageDescriptor("staging", 6, "STAGE TO MN5", "Transfer and verify a private SIF only after separate staging authorization.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "stage-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("staging authorization",), "STAGE_PRIVATE", next_action="Review staging request, authorization, and target verification.", execute_offline=context.fixture_family == "P0-C", unsupported_reason="Transfer remains disabled; replay executes only local evidence inspection.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "REQUIRES_AUTHORIZATION"),
        StageDescriptor("execution-plan", 7, "BUILD EXECUTION PLAN", "Compile a target-specific plan and exact Slurm script from validated evidence.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "execution-plan-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("staged artifact", "target capability"), next_action="Inspect the exact script and scheduler validation.", execute_offline=context.fixture_family == "P0-C", unsupported_reason="Fresh compilation is a governed write; replay inspects the existing specification.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "INTEGRATION_MISSING"),
        StageDescriptor("scheduler", 8, "SCHEDULER AND APPROVAL", "Review scheduler eligibility and require a separately bound execution decision.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "final-readiness-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("script hash", "readiness"), "EXECUTION_AUTHORIZATION", next_action="Inspect scheduler evidence, then request explicit execution approval.", execute_offline=context.fixture_family == "P0-C", unsupported_reason="Live scheduler validation requires --live and is never contacted by offline replay.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "REQUIRES_AUTHORIZATION"),
        StageDescriptor("execute", 9, "EXECUTE AND OBSERVE", "Submit exactly one approved script and reconcile uncertain outcomes.", RiskClass.SLURM_SUBMISSION, _submission_command, "SLURM_SUBMISSION", ("execution authorization",), "EXECUTION_SUBMISSION", next_action="Submission is disabled in offline mode; use explicit execution authorization later.", unsupported_reason="Slurm submission is prohibited in this assignment.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("verify", 10, "VERIFY SCIENCE", "Validate terminal job evidence, scientific outputs and rank/task identity.", RiskClass.READ_ONLY_MN5, _results_command, "MN5_READ_ONLY", ("terminal scheduler evidence",), next_action="Inspect scientific verification and artifact hashes.", unsupported_reason="Result collection requires a run-bound terminal job and read-only target access.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
    )
    detailed = (
        StageDescriptor("run-init", 0, "RUN INITIALIZATION / RESUME", "Create or resume a run using the existing run handler.", RiskClass.LOCAL_ARTIFACT_WRITE, _run_init_command, "LOCAL", ("run metadata",), next_action="Use an explicit new run identity for a fresh workflow.", execute_offline=context.mode == "OFFLINE_SIMULATION", availability="INTEGRATED" if context.mode in {"OFFLINE_SIMULATION", "NEW_GOVERNED_LIVE_EXECUTION"} else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("approval-request", 4, "PREPARATION APPROVAL REQUEST", "Generate the existing artifact-preparation review request without approving it.", RiskClass.LOCAL_ARTIFACT_WRITE, lambda c: _with_run(c, "approval-request") if c.fixture_family == "P0-C" else None, "LOCAL", ("selected blueprint",), next_action="Human review is required before conversion authorization.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "REQUIRES_AUTHORIZATION"),
        StageDescriptor("preparation-authorization", 5, "ARTIFACT PREPARATION AUTHORIZATION", "Record and validate the explicit CONVERT_CONTAINER decision.", RiskClass.LOCAL_ARTIFACT_WRITE, _preparation_authorize_command, "LOCAL", ("blueprint", "approval request"), "CONVERT_CONTAINER", next_action="Do not treat this as staging or execution authorization.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("prepare-preflight", 5, "CONVERSION PREFLIGHT", "Perform read-only source, tool, and authorization checks before conversion.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "prepare-preflight") if c.fixture_family == "P0-C" else None, "LOCAL", ("preparation authorization",), next_action="Resolve all preflight blockers before operator-triggered conversion.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("prepare-convert", 5, "OCI TO SIF CONVERSION", "Invoke the existing authorized conversion handler exactly once.", RiskClass.LOCAL_ARTIFACT_WRITE, _conversion_command, "LOCAL_ARTIFACT_WRITE", ("authorized preparation", "verified OCI archive"), "CONVERT_CONTAINER", next_action="Verify the resulting SIF before staging.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("prepare-verify", 5, "SIF VERIFICATION", "Recompute and compare the recorded SIF integrity evidence.", RiskClass.READ_ONLY_LOCAL, _prepare_verify_command, "LOCAL", ("conversion evidence",), next_action="Proceed to staging preflight only after PASS.", execute_offline=context.fixture_family == "P0-C", unsupported_reason="No successful conversion evidence is available for this context.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("prepare-inspect", 5, "PREPARATION EVIDENCE", "Inspect immutable conversion attempts and failures.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "prepare-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("conversion attempts",), next_action="Review attempt history and verified SIF identity.", execute_offline=context.fixture_family == "P0-C", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("stage-preflight", 6, "MN5 STAGING PREFLIGHT", "Validate exact target identity, path confinement, and staging authorization without transfer.", RiskClass.READ_ONLY_MN5, _stage_preflight_command, "MN5_READ_ONLY", ("verified SIF", "staging request"), next_action="Require separate STAGE_PRIVATE authorization before transfer.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("stage-request", 6, "MN5 STAGING REQUEST", "Create a run-bound private-SIF staging request; it authorizes nothing.", RiskClass.LOCAL_ARTIFACT_WRITE, _stage_request_command, "LOCAL", ("conversion evidence", "target identity"), next_action="Human review must authorize exactly STAGE_PRIVATE.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("stage-authorize", 6, "MN5 STAGING AUTHORIZATION", "Record the separate human STAGE_PRIVATE decision.", RiskClass.LOCAL_ARTIFACT_WRITE, _stage_authorize_command, "LOCAL", ("staging request",), "STAGE_PRIVATE", next_action="Transfer remains disabled until this exact authorization is validated.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("stage-transfer", 6, "MN5 PRIVATE SIF TRANSFER", "Transfer only the authorized verified SIF with exclusive publication.", RiskClass.REMOTE_ARTIFACT_WRITE, lambda c: _stage_attempt_command(c, "stage-transfer") if c.fixture_family == "P0-C" else None, "REMOTE_WRITE", ("staging authorization",), "STAGE_PRIVATE", next_action="Do not transfer in offline mode.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("stage-verify", 6, "MN5 SIF VERIFICATION", "Independently verify remote SIF identity and permissions.", RiskClass.READ_ONLY_MN5, lambda c: _stage_attempt_command(c, "stage-verify") if c.fixture_family == "P0-C" else None, "MN5_READ_ONLY", ("staging evidence",), next_action="Use target verification as artifact evidence, not execution authorization.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("stage-inspect", 6, "STAGING EVIDENCE", "Inspect immutable staging attempts and target verification.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "stage-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("staging attempts",), next_action="Review target path and hash bindings.", execute_offline=context.fixture_family == "P0-C", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("post-staging-readiness", 7, "POST-STAGING READINESS", "Compile the intermediate Slurm readiness assessment from exact conversion/staging evidence.", RiskClass.READ_ONLY_LOCAL, lambda c: _post_staging_command(c, "post-staging-readiness") if c.fixture_family == "P0-C" else None, "LOCAL", ("conversion", "staging", "target capability"), next_action="Generate the versioned intermediate execution specification only after readiness validation.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("intermediate-plan", 7, "INTERMEDIATE EXECUTION PLAN", "Generate the non-final execution specification and script.", RiskClass.LOCAL_ARTIFACT_WRITE, lambda c: _post_staging_command(c, "execution-plan") if c.fixture_family == "P0-C" else None, "LOCAL", ("post-staging readiness",), next_action="Inspect the exact script; final hold policy remains a separate decision.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("slurm-script", 7, "SLURM SCRIPT INSPECTION", "Re-hash and inspect the exact generated script without executing it.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "slurm-script-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("execution specification",), next_action="Review resource, rank, path, and runtime guards.", execute_offline=context.fixture_family == "P0-C", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("final-plan", 7, "FINAL EXECUTION PLAN", "Compile the explicitly reviewed walltime and hold-policy specification.", RiskClass.LOCAL_ARTIFACT_WRITE, _final_plan_command, "LOCAL", ("intermediate specification", "operator-reviewed walltime", "hold policy"), next_action="Require fresh readiness and execution approval for submission.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("output-request", 7, "OUTPUT PREPARATION REQUEST", "Bind the exact private output directory to the final specification.", RiskClass.LOCAL_ARTIFACT_WRITE, _output_request_command, "LOCAL", ("final specification",), next_action="Authorize output preparation separately from Slurm execution.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("output-authorize", 7, "OUTPUT PREPARATION AUTHORIZATION", "Record explicit authorization for output-directory preparation only.", RiskClass.LOCAL_ARTIFACT_WRITE, _output_authorize_command, "LOCAL", ("output request",), "PREPARE_OUTPUT_DIRECTORY", next_action="Run read-only preflight before any remote mkdir/chmod.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("output-preflight", 7, "OUTPUT PREPARATION PREFLIGHT", "Check path confinement, ownership, mode, ACL uncertainty, and parent inheritance.", RiskClass.READ_ONLY_MN5, lambda c: _with_run(c, "output-preflight", "--live") if c.fixture_family == "P0-C" else None, "MN5_READ_ONLY", ("output authorization",), next_action="Do not create or normalize a directory without explicit authorization.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("output-prepare", 7, "OUTPUT DIRECTORY PREPARATION", "Create and verify the approved run-specific output directory.", RiskClass.REMOTE_ARTIFACT_WRITE, lambda c: _output_attempt_command(c) if c.fixture_family == "P0-C" else None, "REMOTE_WRITE", ("output authorization", "successful preflight"), "PREPARE_OUTPUT_DIRECTORY", next_action="Remote preparation is disabled in offline mode.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("output-recovery", 7, "OUTPUT RECOVERY", "Perform only the separately authorized narrow permission recovery.", RiskClass.REMOTE_ARTIFACT_WRITE, lambda c: _output_recovery_command(c, "output-recover") if c.fixture_family == "P0-C" else None, "REMOTE_WRITE", ("recovery authorization",), "RECOVER_OUTPUT_DIRECTORY", next_action="Do not expand recovery into deletion or replacement.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("final-readiness", 8, "FINAL READINESS", "Reconcile latest immutable output, scheduler, and runtime-guard evidence.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "final-readiness-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("final specification", "scheduler validation", "output evidence"), next_action="Request human execution approval only when eligibility is explicit.", execute_offline=context.fixture_family == "P0-C", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("approval-packet", 8, "EXECUTION APPROVAL PACKET", "Inspect the exact specification, readiness revision, script, artifact, and output bindings.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "final-approval-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("final readiness",), next_action="Human review must explicitly decide execution.", execute_offline=context.fixture_family == "P0-C", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("execution-approval-request", 8, "EXECUTION APPROVAL REQUEST", "Create an immutable human-review request; it does not authorize submission.", RiskClass.LOCAL_ARTIFACT_WRITE, _execution_approval_request_command, "LOCAL", ("final readiness", "approval packet"), next_action="Human decision is required and must acknowledge unresolved runtime risks.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("execution-authorize", 8, "EXECUTION AUTHORIZATION", "Evaluate and persist an explicit APPROVED or REJECTED execution decision.", RiskClass.LOCAL_ARTIFACT_WRITE, _execution_authorize_command, "LOCAL", ("approval request",), "EXECUTION_AUTHORIZATION", next_action="Authorization never submits a job automatically.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("execution-inspect", 9, "EXECUTION EVIDENCE", "Inspect authorization, submission, status, and result evidence.", RiskClass.READ_ONLY_LOCAL, lambda c: _with_run(c, "execution-inspect") if c.fixture_family == "P0-C" else None, "LOCAL", ("execution records",), next_action="Reconcile any uncertain submission outcome before retry.", execute_offline=context.fixture_family == "P0-C", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("submission", 9, "GOVERNED SLURM SUBMISSION", "Submit exactly the approved script once, with duplicate and uncertain-outcome protection.", RiskClass.SLURM_SUBMISSION, _submission_command, "SLURM_SUBMISSION", ("execution authorization",), "EXECUTION_SUBMISSION", next_action="Submission is disabled in offline mode.", availability="REQUIRES_AUTHORIZATION"),
        StageDescriptor("monitor", 9, "SLURM MONITORING", "Observe the authorized job through read-only scheduler queries.", RiskClass.READ_ONLY_MN5, _status_command, "MN5_READ_ONLY", ("submission evidence",), next_action="Wait for terminal evidence; do not cancel or mutate jobs automatically.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("results", 10, "SCIENTIFIC RESULTS", "Collect and validate terminal scientific result evidence through the existing handler.", RiskClass.READ_ONLY_MN5, _results_command, "MN5_READ_ONLY", ("completed job",), next_action="Verify individual artifacts and scientific invariants.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("artifact-verification", 10, "RESULT ARTIFACT VERIFICATION", "Hash and validate required result files without remote writes.", RiskClass.READ_ONLY_MN5, _artifact_verify_command, "MN5_READ_ONLY", ("scientific results",), next_action="Certification remains blocked until all required evidence passes.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("certify", 11, "CERTIFY RUN", "Generate an append-only report only when certification criteria are satisfied.", RiskClass.LOCAL_ARTIFACT_WRITE, lambda c: _with_run(c, "certify-run", "--visibility", "PRIVATE_INTERNAL") if c.fixture_family == "P0-C" else None, "LOCAL", ("execution and scientific evidence",), next_action="Inspect the report and evidence index; never overwrite prior revisions.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "BLOCKED_BY_EVIDENCE"),
        StageDescriptor("report", 11, "REPORT AND CERTIFY", "Inspect or explicitly generate append-only reports and certification evidence.", RiskClass.READ_ONLY_LOCAL, _historical_report if context.fixture_family == "P0-C" else None, "LOCAL", ("result evidence",), next_action="Open the Reports & Evidence Center and inspect lineage.", execute_offline=context.fixture_family == "P0-C", unsupported_reason="Report generation requires a complete run-local evidence chain.", availability="INTEGRATED" if context.fixture_family == "P0-C" else "ADDITIONAL_EVIDENCE"),
    )
    descriptors = {item.stage_id: item for item in (*stages, *detailed)}
    if live:
        live_builders: dict[str, CommandBuilder] = {
            "observe": _observe_command,
            "semantics": lambda c: _with_run(c, "analyze"),
            "mapping": lambda c: _with_run(c, "plan"),
            "blueprint": lambda c: _with_run(c, "blueprint", "--execution-mode", "EXECUTION"),
            "approval-request": lambda c: _with_run(c, "approval-request"),
            "prepare-preflight": lambda c: _with_run(c, "prepare-preflight"),
            "prepare-inspect": lambda c: _with_run(c, "prepare-inspect"),
            "stage-transfer": lambda c: _stage_attempt_command(c, "stage-transfer"),
            "stage-verify": lambda c: _stage_attempt_command(c, "stage-verify"),
            "stage-inspect": lambda c: _with_run(c, "stage-inspect"),
            "post-staging-readiness": lambda c: _post_staging_command(c, "post-staging-readiness"),
            "intermediate-plan": lambda c: _post_staging_command(c, "execution-plan"),
            "slurm-script": lambda c: _with_run(c, "slurm-script-inspect"),
            "output-preflight": lambda c: _with_run(c, "output-preflight", "--live"),
            "output-prepare": _output_attempt_command,
            "final-readiness": lambda c: _with_run(c, "final-readiness-inspect"),
            "scheduler": lambda c: _with_run(c, "scheduler-validate", "--live"),
            "approval-packet": lambda c: _with_run(c, "final-approval-inspect"),
            "execution-inspect": lambda c: _with_run(c, "execution-inspect"),
            "monitor": _status_command,
            "results": _results_command,
            "artifact-verification": _artifact_verify_command,
            "certify": lambda c: _with_run(c, "certify-run", "--visibility", "PRIVATE_INTERNAL"),
            "report": _historical_report,
        }
        for stage_id, builder in live_builders.items():
            if stage_id in descriptors:
                descriptors[stage_id] = replace(
                    descriptors[stage_id],
                    command_builder=builder,
                    availability="INTEGRATED" if descriptors[stage_id].availability != "ADDITIONAL_EVIDENCE" else descriptors[stage_id].availability,
                    unsupported_reason=descriptors[stage_id].unsupported_reason,
                )

    # This is a dependency order, not the historical filename order.  It is
    # shared by new live runs, offline rehearsals, and historical inspection.
    order = (
        "run-init", "connect", "observe", "semantics", "mapping", "selection",
        "blueprint", "approval-request", "preparation-authorization",
        "prepare-preflight", "prepare-convert", "prepare-verify", "prepare-inspect",
        *( ("artifacts",) if not live else () ),
        "stage-request", "stage-authorize", "stage-preflight", "stage-transfer",
        "stage-verify", "stage-inspect", *( ("staging",) if not live else () ), "post-staging-readiness", "intermediate-plan",
        *( ("execution-plan",) if not live else () ),
        "slurm-script", "final-plan", "output-request", "output-authorize",
        "output-preflight", "output-prepare", "output-recovery", "final-readiness",
        "scheduler", "approval-packet", "execution-approval-request",
        "execution-authorize", "execution-inspect", *( ("execute",) if not live else () ), "submission", "monitor", "results",
        *( ("verify",) if not live else () ), "artifact-verification", "certify", "report",
    )
    return tuple(descriptors[item] for item in order if item in descriptors)


def command_handler_coverage(context: ConsoleContext) -> tuple[dict[str, str], ...]:
    """Return an auditable command-to-handler matrix for one console context."""

    rows: list[dict[str, str]] = []
    for descriptor in build_stage_registry(context):
        argv = descriptor.argv(context)
        if argv:
            classification = "INTEGRATED" if descriptor.availability.startswith("IMPLEMENTED") or descriptor.availability == "INTEGRATED" else descriptor.availability
            handler = argv[1] if len(argv) > 1 else "UNKNOWN"
        else:
            classification = "BLOCKED_BY_EVIDENCE" if descriptor.availability not in {"INTEGRATION_MISSING", "ADDITIONAL_EVIDENCE"} else descriptor.availability
            handler = "UNAVAILABLE"
        rows.append({
            "stage_id": descriptor.stage_id,
            "handler": handler,
            "classification": classification,
            "risk": descriptor.risk.value,
            "approval": descriptor.required_approval,
            "command": descriptor.command_line(context),
        })
    return tuple(rows)


class CommandDispatcher:
    """Execute a displayed argv exactly once through the real CLI launcher."""

    def __init__(self, *, cwd: Path | None = None, runner: Callable[..., subprocess.CompletedProcess[str]] | None = None) -> None:
        self.cwd = cwd or Path(__file__).resolve().parents[3]
        self.runner = runner or subprocess.run

    def execute(self, descriptor: StageDescriptor, context: ConsoleContext) -> CommandResult:
        argv = descriptor.argv(context)
        if not argv:
            return CommandResult((), 2, stderr=descriptor.unsupported_reason or "COMMAND_UNAVAILABLE", executed=False)
        fixture_read = ("--fixture" in argv and "indexed-observe" in argv) or ("--offline-fixture" in argv and "observe" in argv)
        offline_local = descriptor.stage_id in {"run-init", "semantics"} and descriptor.risk is RiskClass.LOCAL_ARTIFACT_WRITE
        live_governed = context.mode == "NEW_GOVERNED_LIVE_EXECUTION"
        if not live_governed and (not descriptor.execute_offline or (descriptor.risk not in {RiskClass.READ_ONLY_LOCAL} and not fixture_read and not offline_local)):
            return CommandResult(argv, 2, stderr="OFFLINE_ACTION_BLOCKED:" + descriptor.risk.value, executed=False)
        completed = self.runner(list(argv), cwd=str(self.cwd), capture_output=True, text=True, check=False, shell=False)
        return CommandResult(tuple(argv), completed.returncode, completed.stdout or "", completed.stderr or "", True)

