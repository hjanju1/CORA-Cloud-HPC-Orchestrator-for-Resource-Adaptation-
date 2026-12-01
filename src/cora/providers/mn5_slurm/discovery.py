"""Read-only MN5 capability discovery and declared/live reconciliation."""

from __future__ import annotations

from datetime import datetime, timezone
import re

from cora.core.models import ResourceCapability, TargetCapabilityPassport

from .commands import build_association_command, build_home_metadata_commands, build_runtime_version_command
from .models import (
    CapabilityObservation,
    MN5ProviderConfig,
    ProviderValidationReport,
    RemoteCommandResult,
    EndpointVisibilityReport,
    ValidationStatus,
    VerificationLevel,
)
from .transport import CommandTransport, ProviderAccessUnavailable


def discover_live_capabilities(
    declared: TargetCapabilityPassport,
    config: MN5ProviderConfig,
    transport: CommandTransport,
    *,
    captured_at: datetime | None = None,
) -> tuple[TargetCapabilityPassport, ProviderValidationReport]:
    """Collect bounded read-only facts; unknown capabilities remain unresolved."""

    now = captured_at or datetime.now(timezone.utc)
    if not config.host:
        report = ProviderValidationReport(
            target_id=config.target_id,
            status=ValidationStatus.BLOCKED,
            connection_status="UNAVAILABLE",
            scheduler_status="UNVERIFIED",
            container_runtime_status="UNVERIFIED",
            storage_status="UNVERIFIED",
            coordinated_rank_status="UNVERIFIED",
            dry_validation_status="NOT_ATTEMPTED",
            unresolved_findings=(
                "MN5_ENDPOINT_UNAVAILABLE",
                "CORA_MN5_HOST_NOT_CONFIGURED",
                "ACCOUNT_UNRESOLVED",
                "PARTITION_UNRESOLVED",
                "TARGET_STAGING_ROOT_UNRESOLVED",
            ),
            staging_root_status="UNRESOLVED_NOT_CONFIGURED",
            validated_at=now,
        )
        return _unverified_passport(declared), report

    results: dict[tuple[str, ...], RemoteCommandResult] = {}

    def run(command: tuple[str, ...]) -> RemoteCommandResult:
        try:
            result = transport.run(command)
        except ProviderAccessUnavailable as error:
            result = RemoteCommandResult(
                argv=command,
                return_code=255,
                stderr=str(error),
                verification=VerificationLevel.UNVERIFIED,
            )
        results[command] = result
        return result

    hostname = run(("hostname",))
    user = run(("id", "-un"))
    home = run(("pwd",))
    slurm_version = run(("sinfo", "--version"))
    sinfo = run(("sinfo",))
    sbatch_version = run(("sbatch", "--version"))
    srun_version = run(("srun", "--version"))
    partition_query = run(("scontrol", "show", "partition"))
    run(("scontrol", "show", "config"))
    runtime_command = (
        build_runtime_version_command(config.singularity_binary)
        if config.singularity_binary
        else ("singularity", "--version")
    )
    singularity = run(runtime_command)
    apptainer = run(("apptainer", "--version")) if not config.singularity_binary else None

    username = user.stdout.strip() or None
    association = run(build_association_command(username)) if username else None
    home_reference = home.stdout.strip() or None
    home_queries: tuple[tuple[str, ...], ...] = ()
    if home_reference:
        home_queries = build_home_metadata_commands(home_reference)
        for command in home_queries:
            run(command)

    staging_queries: tuple[tuple[str, ...], ...] = ()
    if config.target_staging_root:
        staging_queries = build_home_metadata_commands(config.target_staging_root)
        for command in staging_queries:
            run(command)

    observations: list[CapabilityObservation] = []
    target_identity = hostname.stdout.strip() if hostname.return_code == 0 else None
    if target_identity:
        observations.append(CapabilityObservation(
            capability="target.identity",
            value=target_identity,
            verification=VerificationLevel.LIVE_READ_ONLY_VERIFIED,
            command=hostname.argv,
        ))
    if username:
        observations.append(CapabilityObservation(
            capability="target.authenticated_user",
            value=username,
            verification=VerificationLevel.LIVE_READ_ONLY_VERIFIED,
            command=user.argv,
        ))

    slurm_text = slurm_version.stdout.strip()
    slurm_ok = all(result.return_code == 0 for result in (slurm_version, sbatch_version, srun_version))
    if slurm_ok:
        observations.append(CapabilityObservation(
            capability="scheduler.kind",
            value="SLURM",
            verification=VerificationLevel.LIVE_READ_ONLY_VERIFIED,
            command=slurm_version.argv,
            evidence=slurm_text,
        ))

    partitions = tuple(sorted(set(re.findall(r"PartitionName=([^\s]+)", partition_query.stdout))))
    if partitions:
        observations.append(CapabilityObservation(
            capability="scheduler.partitions",
            value=",".join(partitions),
            verification=VerificationLevel.LIVE_READ_ONLY_VERIFIED,
            command=partition_query.argv,
        ))
    if sinfo.return_code != 0:
        observations.append(CapabilityObservation(
            capability="scheduler.sinfo",
            value="UNAVAILABLE_OR_PERMISSION_DENIED",
            verification=VerificationLevel.UNVERIFIED,
            command=sinfo.argv,
            evidence=sinfo.stderr.strip(),
        ))

    runtime_result = singularity if singularity.return_code == 0 else apptainer
    runtime_name = (
        "SINGULARITY_CE" if singularity.return_code == 0
        else "APPTAINER" if apptainer is not None and apptainer.return_code == 0
        else None
    )
    runtime_version = runtime_result.stdout.strip() if runtime_name else None
    if runtime_name:
        observations.append(CapabilityObservation(
            capability="container_runtime.executable",
            value=runtime_name,
            verification=VerificationLevel.LIVE_READ_ONLY_VERIFIED,
            command=runtime_result.argv,
            evidence=runtime_version or "",
        ))

    account, default_qos, qos_values, association_partition = _parse_association(
        association.stdout if association else ""
    )
    selected_partition = config.partition or _default_partition(partition_query.stdout)
    selected_qos = config.qos or default_qos
    qos_conflict = (
        selected_partition is not None
        and selected_qos is not None
        and _partition_denies_qos(partition_query.stdout, selected_partition, selected_qos)
    )
    if account:
        observations.append(CapabilityObservation(
            capability="scheduler.account",
            value=account,
            verification=VerificationLevel.LIVE_READ_ONLY_VERIFIED,
            command=association.argv if association else (),
        ))
    if default_qos:
        observations.append(CapabilityObservation(
            capability="scheduler.default_qos",
            value=default_qos,
            verification=VerificationLevel.LIVE_READ_ONLY_VERIFIED,
            command=association.argv if association else (),
        ))

    home_df = next((command for command in home_queries if command[:3] == ("df", "-P", "-h")), None)
    home_filesystem = _filesystem_name(results.get(home_df)) if home_df else None
    home_ok = bool(home_queries) and all(results[command].return_code == 0 for command in home_queries)
    staging_status = "UNRESOLVED_NOT_CONFIGURED"
    if staging_queries:
        staging_status = (
            "OBSERVED_EXISTS_READ_ONLY"
            if all(results[command].return_code == 0 for command in staging_queries)
            else "UNVERIFIED"
        )

    unresolved: list[str] = []
    if not target_identity:
        unresolved.append("TARGET_IDENTITY_UNVERIFIED")
    if not username:
        unresolved.append("AUTHENTICATED_USER_UNVERIFIED")
    if not slurm_ok:
        unresolved.append("SLURM_PRIMITIVES_UNVERIFIED")
    if not partitions:
        unresolved.append("PARTITION_UNRESOLVED")
    if not account:
        unresolved.append("ACCOUNT_UNRESOLVED")
    if not default_qos:
        unresolved.append("QOS_UNRESOLVED")
    if not runtime_name:
        unresolved.append("CONTAINER_RUNTIME_UNVERIFIED")
    if not home_ok:
        unresolved.append("HOME_FILESYSTEM_UNVERIFIED")
    if staging_status != "OBSERVED_EXISTS_READ_ONLY":
        unresolved.append("TARGET_STAGING_ROOT_UNRESOLVED")

    conflicts = ("QOS_PARTITION_CONFLICT",) if qos_conflict else ()
    if qos_conflict:
        unresolved.append("QOS_PARTITION_CONFLICT")
    status = ValidationStatus.PASS if not unresolved else ValidationStatus.PARTIAL
    passport = declared.model_copy(update={
        "scheduler": ("SLURM",) if slurm_ok else declared.scheduler,
        "container_runtime": (runtime_name,) if runtime_name else (),
        "storage": ResourceCapability(available=home_ok, metadata={"filesystem": home_filesystem or "unknown"}),
        "networking": ResourceCapability(
            available=True if slurm_ok else None,
            metadata={"inter_task_networking": "SUPPORTED_BY_SLURM_PRIMITIVES" if slurm_ok else "unknown"},
        ),
        "supported_parallelism": ("COORDINATED_MULTI_RANK",) if slurm_ok else (),
        "provenance": tuple(sorted(set(declared.provenance + ("live-read-only:mn5",)))),
        "verification_status": VerificationLevel.LIVE_READ_ONLY_VERIFIED.value if status is ValidationStatus.PASS else VerificationLevel.CONFLICTING.value,
        "provider_metadata": {
            **declared.provider_metadata,
            "live_target_identity": target_identity or "unknown",
            "live_authenticated_user": username or "unknown",
            "live_slurm_version": slurm_text or "unknown",
            "live_partitions": ",".join(partitions) or "unknown",
            "live_account": account or "unknown",
            "live_association_partition": association_partition or "unknown",
            "live_default_qos": default_qos or "unknown",
            "live_home_filesystem": home_filesystem or "unknown",
            "live_staging_root_status": staging_status,
            "live_singularity_module": config.singularity_module or "unknown",
            "live_singularity_binary": config.singularity_binary or "PATH_DISCOVERY",
        },
    })
    report = ProviderValidationReport(
        target_id=config.target_id,
        status=status,
        connection_status="CONNECTED_READ_ONLY" if target_identity else "PARTIAL",
        scheduler_status="VERIFIED" if slurm_ok else "UNVERIFIED",
        container_runtime_status="VERIFIED" if runtime_name else "UNVERIFIED",
        storage_status="VERIFIED" if home_ok else "UNVERIFIED",
        coordinated_rank_status="VERIFIED" if slurm_ok else "UNVERIFIED",
        dry_validation_status="NOT_ATTEMPTED",
        observations=tuple(observations),
        unresolved_findings=tuple(sorted(set(unresolved))),
        conflicts=conflicts,
        target_identity=target_identity,
        authenticated_user=username,
        slurm_version=slurm_text or None,
        container_runtime=runtime_name,
        container_runtime_version=runtime_version,
        partitions=partitions,
        default_partition=_default_partition(partition_query.stdout),
        account=account,
        default_qos=default_qos,
        qos=qos_values,
        home_reference=home_reference,
        home_filesystem=home_filesystem,
        staging_root_status=staging_status,
        control_endpoint=config.host,
        validated_at=now,
    )
    return passport, report


def reconcile_declared_and_live(
    declared: TargetCapabilityPassport,
    live: TargetCapabilityPassport,
    report: ProviderValidationReport,
) -> TargetCapabilityPassport:
    if report.status is ValidationStatus.BLOCKED:
        return _unverified_passport(declared)
    return live


def inspect_endpoint_visibility(
    *,
    endpoint: str | None,
    username: str | None,
    staging_root: str | None,
    transport: CommandTransport,
) -> EndpointVisibilityReport:
    """Verify a staging root from a distinct endpoint using read-only probes."""

    endpoint_name = endpoint or "UNCONFIGURED"
    if not endpoint or not staging_root:
        return EndpointVisibilityReport(
            endpoint=endpoint_name,
            authenticated_user=username,
            status=ValidationStatus.BLOCKED,
            staging_root=staging_root,
            findings=("TRANSFER_ENDPOINT_OR_STAGING_ROOT_UNRESOLVED",),
        )

    commands = (("hostname",), ("id", "-un"), *build_home_metadata_commands(staging_root))
    results: dict[tuple[str, ...], RemoteCommandResult] = {}
    for command in commands:
        try:
            results[command] = transport.run(command)
        except ProviderAccessUnavailable as error:
            return EndpointVisibilityReport(
                endpoint=endpoint,
                authenticated_user=username,
                status=ValidationStatus.BLOCKED,
                staging_root=staging_root,
                findings=(str(error),),
            )
    access_commands = build_home_metadata_commands(staging_root)
    access_ok = all(results[command].return_code == 0 for command in access_commands)
    identity = results[("id", "-un")].stdout.strip() or username
    filesystem_command = next(
        (command for command in access_commands if command[:3] == ("df", "-P", "-h")),
        None,
    )
    return EndpointVisibilityReport(
        endpoint=endpoint,
        authenticated_user=identity,
        status=ValidationStatus.PASS if access_ok else ValidationStatus.PARTIAL,
        staging_root=staging_root,
        staging_root_exists=results[("test", "-d", staging_root)].return_code == 0,
        staging_root_readable=results[("test", "-r", staging_root)].return_code == 0,
        staging_root_writable=results[("test", "-w", staging_root)].return_code == 0,
        staging_root_traversable=results[("test", "-x", staging_root)].return_code == 0,
        filesystem=_filesystem_name(results.get(filesystem_command)) if filesystem_command else None,
        findings=() if access_ok else ("STAGING_ROOT_READ_ONLY_CHECK_INCOMPLETE",),
    )


def _parse_association(value: str) -> tuple[str | None, str | None, tuple[str, ...], str | None]:
    line = next((line for line in value.splitlines() if line.strip()), "")
    fields = line.split("|")
    if len(fields) < 5:
        return None, None, (), None
    account = fields[1] or None
    partition = fields[2] or None
    default_qos = fields[3] or None
    qos = tuple(sorted(item for item in fields[4].split(",") if item))
    return account, default_qos, qos, partition


def _default_partition(value: str) -> str | None:
    for match in re.finditer(r"PartitionName=([^\s]+)(.*?)(?=PartitionName=|\Z)", value, re.S):
        if "Default=YES" in match.group(2):
            return match.group(1)
    return None


def _partition_denies_qos(value: str, partition: str, qos: str) -> bool:
    """Return whether observed Slurm metadata explicitly denies ``qos``."""

    for match in re.finditer(r"PartitionName=([^\s]+)(.*?)(?=PartitionName=|\Z)", value, re.S):
        if match.group(1) != partition:
            continue
        denied = re.search(r"DenyQos=([^\s]+)", match.group(2))
        if denied and qos in {item for item in denied.group(1).split(",") if item}:
            return True
    return False


def _filesystem_name(result: RemoteCommandResult | None) -> str | None:
    if result is None or result.return_code != 0:
        return None
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    if len(lines) < 2:
        return None
    return lines[1].split()[0]


def _unverified_passport(declared: TargetCapabilityPassport) -> TargetCapabilityPassport:
    return declared.model_copy(update={
        "verification_status": VerificationLevel.UNVERIFIED.value,
        "provenance": tuple(sorted(set(declared.provenance + ("declared-only:mn5",)))),
    })
