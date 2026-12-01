"""Explicit, approval-gated Kubernetes connection management.

The console remains offline unless a caller supplies the live adapter and an
explicit live-read-only gate. SSH and Kubernetes operations are isolated
behind small protocols so the lifecycle can be tested without opening
sockets, contacting a cluster, or starting a real process.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import Enum
import hashlib
import os
from pathlib import Path
import re
import socket
import subprocess
import time
from typing import Any, Callable, Mapping, Protocol
from urllib.parse import urlparse
import uuid


class ConnectionState(str, Enum):
    NOT_CHECKED = "NOT_CHECKED"
    DIRECT_CONNECTED = "DIRECT_CONNECTED"
    TUNNELED_CONNECTED = "TUNNELED_CONNECTED"
    DISCONNECTED = "DISCONNECTED"
    APPROVAL_REQUIRED = "APPROVAL_REQUIRED"
    AUTH_FAILED = "AUTH_FAILED"
    TLS_FAILED = "TLS_FAILED"
    WRONG_CLUSTER = "WRONG_CLUSTER"
    RBAC_LIMITED = "RBAC_LIMITED"
    STALE_TUNNEL = "STALE_TUNNEL"
    CONFIG_INVALID = "CONFIG_INVALID"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class KubernetesConnectionConfig:
    """Non-secret connection settings resolved from operator configuration."""

    api_server: str | None = None
    ssh_gateway: str | None = None
    local_bind_host: str = "127.0.0.1"
    local_bind_port: int | None = None
    remote_api_host: str | None = None
    remote_api_port: int = 6443
    kubeconfig: Path | None = None
    context: str | None = None
    expected_cluster: str | None = None
    expected_user: str | None = None
    namespace: str | None = None
    connect_timeout_seconds: float = 5.0
    startup_timeout_seconds: float = 8.0

    @classmethod
    def from_environment(cls, **overrides: Any) -> "KubernetesConnectionConfig":
        kubeconfig = Path(os.environ.get("KUBECONFIG", str(Path.home() / ".kube" / "config"))).expanduser()
        configured_context = os.environ.get("CORA_K8S_CONTEXT")
        values: dict[str, Any] = {
            "api_server": os.environ.get("CORA_K8S_API_SERVER") or _kubeconfig_server(kubeconfig, configured_context),
            "ssh_gateway": os.environ.get("CORA_K8S_SSH_GATEWAY"),
            "local_bind_host": os.environ.get("CORA_K8S_LOCAL_BIND_HOST", "127.0.0.1"),
            "local_bind_port": _optional_int(os.environ.get("CORA_K8S_LOCAL_BIND_PORT")),
            "remote_api_host": os.environ.get("CORA_K8S_REMOTE_API_HOST"),
            "remote_api_port": _int_or_default(os.environ.get("CORA_K8S_REMOTE_API_PORT"), 6443),
            "kubeconfig": kubeconfig,
            "context": configured_context,
            "expected_cluster": os.environ.get("CORA_K8S_EXPECTED_CLUSTER"),
            "expected_user": os.environ.get("CORA_K8S_EXPECTED_USER"),
            "namespace": os.environ.get("CORA_K8S_NAMESPACE"),
        }
        for key, value in overrides.items():
            if value is not None:
                values[key] = value
        if values["kubeconfig"] is not None:
            values["kubeconfig"] = Path(values["kubeconfig"]).expanduser()
        return cls(**values)

    @property
    def tunnel_configured(self) -> bool:
        return bool(self.ssh_gateway or self.local_bind_port or self.remote_api_host)

    @property
    def local_endpoint(self) -> str | None:
        if self.local_bind_port is None:
            return None
        return f"https://{self.local_bind_host}:{self.local_bind_port}"

    @property
    def forward_target(self) -> str | None:
        if not self.remote_api_host or not 1 <= self.remote_api_port <= 65535:
            return None
        return f"{self.remote_api_host}:{self.remote_api_port}"

    def validate(self) -> tuple[str, ...]:
        errors: list[str] = []
        if not self.api_server:
            errors.append("CORA_K8S_API_SERVER is not configured")
        if self.local_bind_host not in {"127.0.0.1", "::1", "localhost"}:
            errors.append("local bind host must be loopback")
        if self.tunnel_configured:
            if not self.ssh_gateway:
                errors.append("SSH gateway is required for tunnel configuration")
            if self.local_bind_port is None or not 1 <= self.local_bind_port <= 65535:
                errors.append("local bind port is missing or invalid")
            if self.forward_target is None:
                errors.append("remote API forwarding target is missing or invalid")
        if self.remote_api_port <= 0 or self.remote_api_port > 65535:
            errors.append("remote API port is invalid")
        if not self.kubeconfig:
            errors.append("kubeconfig path is missing")
        if self.tunnel_configured and not self.namespace:
            errors.append("namespace is required for bounded live inventory")
        return tuple(dict.fromkeys(errors))

    def summary(self) -> dict[str, str]:
        """Return display-safe fields; credentials are never loaded for display."""

        return {
            "api_server": self.api_server or "UNCONFIGURED",
            "ssh_gateway": self.ssh_gateway or "DIRECT_API",
            "local_endpoint": self.local_endpoint or "DIRECT_API",
            "forward_target": self.forward_target or "NONE",
            "kubeconfig": str(self.kubeconfig) if self.kubeconfig else "UNCONFIGURED",
            "context": self.context or "CURRENT_CONTEXT",
            "expected_cluster": self.expected_cluster or "UNCONFIGURED",
            "namespace": self.namespace or "UNCONFIGURED",
        }


@dataclass(frozen=True)
class ConnectionObservation:
    state: ConnectionState
    endpoint: str = "UNVERIFIED"
    cluster_identity: str = "UNVERIFIED"
    namespace: str = "UNVERIFIED"
    authenticated_user: str = "UNVERIFIED"
    detail: str = "No connection check has been requested."
    remote_contacted: bool = False
    mutations: int = 0
    command: tuple[str, ...] = ()
    tls_verified: bool = False
    authentication_verified: bool = False
    namespace_access: bool = False
    tunnel_reused: bool = False
    # This is the name of the cluster entry selected by the kubeconfig
    # context.  It is deliberately separate from ``cluster_identity``, which
    # is a diagnostic endpoint/version/CA fingerprint.
    kubeconfig_cluster_name: str = "UNVERIFIED"


def _safe_exception_detail(exc: BaseException) -> str:
    """Expose useful transport diagnostics without leaking credentials."""

    detail = str(exc).replace("\x00", " ").strip()
    detail = re.sub(r"(?i)(authorization|token|password|secret|client[_-]?key)\s*[=:]\s*[^\s,;]+", r"\1=<redacted>", detail)
    detail = re.sub(r"-----BEGIN [^-]+-----.*?-----END [^-]+-----", "<certificate-material-redacted>", detail, flags=re.IGNORECASE | re.DOTALL)
    detail = re.sub(r"(?i)(bearer\s+)[^\s]+", r"\1<redacted>", detail)
    return detail[:600] or "no exception detail"


def _safe_transport_summary(configuration: Any) -> str:
    """Describe the effective HTTPS transport without exposing secrets."""

    host = str(getattr(configuration, "host", "UNVERIFIED"))
    tls_name = str(getattr(configuration, "tls_server_name", None) or "DEFAULT_HOSTNAME")
    ca_source = "configured-ca" if (getattr(configuration, "ssl_ca_cert", None) or getattr(configuration, "ca_cert_data", None)) else "system-trust"
    if getattr(configuration, "api_key", None):
        auth_source = "api-key"
    elif getattr(configuration, "cert_file", None) and getattr(configuration, "key_file", None):
        auth_source = "client-certificate"
    else:
        auth_source = "unverified"
    return f"tcp={host} tls_server_name={tls_name} ca={ca_source} auth={auth_source} verify_ssl={bool(getattr(configuration, 'verify_ssl', False))}"


@dataclass(frozen=True)
class OwnedTunnelSession:
    session_id: str
    endpoint: str
    owner: str
    pid: int | None = None
    active: bool = False
    started_by_cora: bool = True


class ConnectionAdapter(Protocol):
    def check(self) -> ConnectionObservation: ...


class TunnelProcess(Protocol):
    pid: int

    def poll(self) -> int | None: ...

    def terminate(self) -> None: ...

    def kill(self) -> None: ...

    def wait(self, timeout: float | None = None) -> int | None: ...


class KubernetesIdentityProbe(Protocol):
    def verify(self, config: KubernetesConnectionConfig) -> ConnectionObservation: ...

    def inventory(self, config: KubernetesConnectionConfig) -> Mapping[str, Any]: ...

    def namespaces(self, config: KubernetesConnectionConfig) -> tuple[str, ...]: ...


class OfflineConnectionAdapter:
    """Deterministic fake adapter used by offline demos and tests."""

    def __init__(self, observation: ConnectionObservation | None = None) -> None:
        self.observation = observation or ConnectionObservation(
            state=ConnectionState.DISCONNECTED,
            detail="Offline fixture: no Kubernetes or MN5 endpoint was contacted.",
        )

    def check(self) -> ConnectionObservation:
        return self.observation


class OfficialKubernetesIdentityProbe:
    """Read-only identity and namespace probe using the official Python client."""

    def __init__(self) -> None:
        self._client: Any | None = None
        self._api_client: Any | None = None
        self._apps_api: Any | None = None
        self._batch_api: Any | None = None

    def _configuration(self, config: KubernetesConnectionConfig) -> Any:
        from kubernetes import client, config as kube_config

        if config.kubeconfig is None or not config.kubeconfig.is_file() or config.kubeconfig.is_symlink():
            raise FileNotFoundError("configured kubeconfig is missing or symlinked")
        configuration = client.Configuration()
        kube_config.load_kube_config(
            config_file=str(config.kubeconfig),
            context=config.context,
            client_configuration=configuration,
        )
        original_server = configuration.host
        # ``load_kube_config`` has already applied the selected cluster's
        # explicit tls-server-name.  Preserve it; replacing it with the API
        # URL hostname breaks tunneled configurations whose TCP endpoint is
        # loopback (and was the cause of the observed TLS failure).
        configured_tls_server_name = getattr(configuration, "tls_server_name", None)
        if config.local_endpoint and config.tunnel_configured:
            configuration.host = config.local_endpoint
            original_hostname = urlparse(str(original_server)).hostname
            tls_server_name = configured_tls_server_name or config.remote_api_host or original_hostname
            if not tls_server_name:
                raise ValueError("TLS_SERVER_NAME_UNRESOLVED_FOR_TUNNELED_API")
            # The TCP endpoint is loopback, but both SNI and certificate
            # hostname verification must use the validated API identity.
            configuration.tls_server_name = tls_server_name
            if hasattr(configuration, "assert_hostname"):
                configuration.assert_hostname = tls_server_name
        # Never accept an insecure TLS override from operator environment.
        configuration.verify_ssl = True
        return configuration

    def verify(self, config: KubernetesConnectionConfig) -> ConnectionObservation:
        try:
            from kubernetes import client

            configuration = self._configuration(config)
            api_client = client.ApiClient(configuration)
            # ApiClient.call_api does not accept generated-method keyword
            # arguments in the installed Kubernetes client. VersionApi is the
            # supported generated surface and fixes the observed TypeError.
            version = _read_kubernetes_version(client, api_client)
            core = client.CoreV1Api(api_client)
            if config.namespace:
                core.read_namespace(name=config.namespace)
                namespace = config.namespace
            else:
                core.list_namespace(limit=1)
                namespace = "UNVERIFIED"
            observed_identity = _cluster_identity(config, configuration, version)
            kubeconfig_cluster_name = _selected_kubeconfig_cluster_name(config.kubeconfig, config.context)
            if config.expected_cluster and config.expected_cluster != kubeconfig_cluster_name:
                observed_name = kubeconfig_cluster_name or "UNVERIFIED"
                return ConnectionObservation(
                    state=ConnectionState.WRONG_CLUSTER,
                    endpoint=configuration.host,
                    cluster_identity=observed_identity,
                    kubeconfig_cluster_name=observed_name,
                    namespace=namespace,
                    authenticated_user=config.expected_user or "UNVERIFIED",
                    detail=(
                        "kubeconfig cluster-name mismatch: "
                        f"expected {config.expected_cluster}, observed {observed_name}; "
                        f"diagnostic_fingerprint={observed_identity}"
                    ),
                    remote_contacted=True, tls_verified=True,
                    authentication_verified=True, namespace_access=bool(config.namespace),
                )
            self._client = core
            self._api_client = api_client
            self._apps_api = client.AppsV1Api(api_client)
            self._batch_api = client.BatchV1Api(api_client)
            return ConnectionObservation(
                state=ConnectionState.TUNNELED_CONNECTED if config.tunnel_configured else ConnectionState.DIRECT_CONNECTED,
                endpoint=configuration.host, cluster_identity=observed_identity,
                kubeconfig_cluster_name=kubeconfig_cluster_name or "UNVERIFIED",
                namespace=namespace, authenticated_user=config.expected_user or "UNVERIFIED",
                detail="Kubernetes API, TLS trust, authentication, and bounded namespace access verified; " + _safe_transport_summary(configuration),
                remote_contacted=True, tls_verified=True, authentication_verified=True,
                namespace_access=bool(config.namespace),
            )
        except Exception as exc:
            status = getattr(exc, "status", None)
            detail = _safe_exception_detail(exc)
            if status in {401, 403}:
                state = ConnectionState.RBAC_LIMITED if status == 403 else ConnectionState.AUTH_FAILED
                failure_class = "Kubernetes RBAC verification failed" if status == 403 else "Kubernetes authentication verification failed"
            elif any(token in detail.lower() for token in ("ssl", "certificate", "tls")):
                state = ConnectionState.TLS_FAILED
                failure_class = "Kubernetes TLS verification failed"
            else:
                state = ConnectionState.UNKNOWN
                failure_class = "Kubernetes API verification failed"
            transport = _safe_transport_summary(locals().get("configuration")) if "configuration" in locals() else "transport=unavailable"
            return ConnectionObservation(
                state=state,
                endpoint=config.local_endpoint or config.api_server or "UNVERIFIED",
                detail=f"{failure_class}: {type(exc).__name__}: {detail}; {transport}",
                remote_contacted=True,
            )

    def inventory(self, config: KubernetesConnectionConfig) -> Mapping[str, Any]:
        if self._client is None:
            raise RuntimeError("Kubernetes identity verification is required before inventory")
        if not config.namespace:
            raise ValueError("bounded inventory requires a namespace")
        from cora.sources.kubernetes.models import KubernetesWorkloadKind

        objects: list[Mapping[str, Any]] = []
        api_client = self._api_client
        if api_client is None or self._apps_api is None or self._batch_api is None:
            raise RuntimeError("Kubernetes API clients are not initialized")
        operations = (
            (KubernetesWorkloadKind.JOB.value, self._batch_api.list_namespaced_job),
            ("CronJob", self._batch_api.list_namespaced_cron_job),
            (KubernetesWorkloadKind.STATEFUL_SET.value, self._apps_api.list_namespaced_stateful_set),
            (KubernetesWorkloadKind.DEPLOYMENT.value, self._apps_api.list_namespaced_deployment),
        )
        for kind, operation in operations:
            result = operation(namespace=config.namespace)
            for item in result.items:
                serialized = api_client.sanitize_for_serialization(item)
                if not isinstance(serialized, Mapping):
                    continue
                # Kubernetes list responses contain typed objects, but their
                # sanitized representation is not required to retain the
                # Python class's resource kind.  Preserve the authoritative
                # kind from the operation rather than guessing from metadata.
                normalized = dict(serialized)
                normalized["kind"] = kind
                objects.append(normalized)
        pods = self._client.list_namespaced_pod(namespace=config.namespace)
        for item in pods.items:
            serialized = api_client.sanitize_for_serialization(item)
            if not isinstance(serialized, Mapping):
                continue
            normalized = dict(serialized)
            normalized["kind"] = KubernetesWorkloadKind.POD.value
            objects.append(normalized)
        return {"objects": objects}

    def namespaces(self, config: KubernetesConnectionConfig) -> tuple[str, ...]:
        if self._client is None:
            raise RuntimeError("Kubernetes identity verification is required before namespace discovery")
        result = self._client.list_namespace()
        names: list[str] = []
        for item in getattr(result, "items", ()):
            serialized = self._api_client.sanitize_for_serialization(item) if self._api_client is not None else {}
            metadata = serialized.get("metadata", {}) if isinstance(serialized, Mapping) else {}
            name = metadata.get("name") if isinstance(metadata, Mapping) else None
            if isinstance(name, str) and name:
                names.append(name)
        return tuple(sorted(set(names)))


class LiveKubernetesConnectionAdapter:
    """SSH forwarding plus Python-client verification, without shell use."""

    def __init__(
        self,
        config: KubernetesConnectionConfig,
        *,
        probe: KubernetesIdentityProbe | None = None,
        process_factory: Callable[[tuple[str, ...]], TunnelProcess] | None = None,
        port_probe: Callable[[str, int, float], bool] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        session_id_factory: Callable[[], str] | None = None,
    ) -> None:
        self.config = config
        self.probe = probe or OfficialKubernetesIdentityProbe()
        self.process_factory = process_factory or _start_ssh_process
        self.port_probe = port_probe or _port_is_open
        self.sleep = sleep
        self.session_id_factory = session_id_factory or (lambda: uuid.uuid4().hex)
        self._processes: dict[str, TunnelProcess] = {}

    def preview_command(self) -> tuple[str, ...]:
        return self._ssh_command()

    def check(self) -> ConnectionObservation:
        errors = self.config.validate()
        if errors:
            return ConnectionObservation(
                state=ConnectionState.CONFIG_INVALID,
                endpoint=self.config.local_endpoint or self.config.api_server or "UNVERIFIED",
                detail="; ".join(errors), command=self._safe_command(),
            )
        if self.config.tunnel_configured and not self.port_probe(
            self.config.local_bind_host, self.config.local_bind_port or 0,
            self.config.connect_timeout_seconds,
        ):
            return ConnectionObservation(
                state=ConnectionState.STALE_TUNNEL,
                endpoint=self.config.local_endpoint or "UNVERIFIED",
                detail="configured local forwarding endpoint is not accepting connections; no process was started",
                command=self._ssh_command(),
            )
        return self._verified_observation(tunnel_reused=self.config.tunnel_configured)

    def start_owned_session(self) -> tuple[OwnedTunnelSession | None, ConnectionObservation]:
        errors = self.config.validate()
        if errors:
            return None, ConnectionObservation(state=ConnectionState.CONFIG_INVALID, detail="; ".join(errors), command=self._safe_command())
        if not self.config.tunnel_configured:
            return None, self._verified_observation()
        if self.port_probe(self.config.local_bind_host, self.config.local_bind_port or 0, self.config.connect_timeout_seconds):
            observation = self._verified_observation(tunnel_reused=True)
            if observation.state is not ConnectionState.TUNNELED_CONNECTED:
                return None, replace(observation, state=ConnectionState.STALE_TUNNEL, detail="local endpoint is occupied but Kubernetes identity verification failed; no duplicate tunnel was started")
            return None, observation
        command = self._ssh_command()
        try:
            process = self.process_factory(command)
        except Exception as exc:
            return None, ConnectionObservation(state=ConnectionState.AUTH_FAILED, endpoint=self.config.local_endpoint or "UNVERIFIED", detail=f"SSH forwarding could not start: {type(exc).__name__}", command=command)
        deadline = time.monotonic() + self.config.startup_timeout_seconds
        while time.monotonic() < deadline:
            if process.poll() is not None:
                return None, ConnectionObservation(state=ConnectionState.AUTH_FAILED, endpoint=self.config.local_endpoint or "UNVERIFIED", detail="SSH forwarding exited before the local endpoint became ready", command=command)
            if self.port_probe(self.config.local_bind_host, self.config.local_bind_port or 0, self.config.connect_timeout_seconds):
                break
            self.sleep(0.05)
        else:
            _terminate_process(process)
            return None, ConnectionObservation(state=ConnectionState.STALE_TUNNEL, endpoint=self.config.local_endpoint or "UNVERIFIED", detail="SSH forwarding did not become ready before timeout", command=command)
        session_id = self.session_id_factory()
        observation = self._verified_observation(tunnel_reused=False)
        if observation.state is not ConnectionState.TUNNELED_CONNECTED:
            _terminate_process(process)
            return None, replace(observation, command=command, detail="forwarding started but Kubernetes identity verification failed; owned process was cleaned up")
        self._processes[session_id] = process
        session = OwnedTunnelSession(session_id=session_id, endpoint=self.config.local_endpoint or "UNVERIFIED", owner="cora", pid=getattr(process, "pid", None), active=True, started_by_cora=True)
        return session, replace(observation, command=command)

    def stop_owned_session(self, session: OwnedTunnelSession) -> ConnectionObservation:
        process = self._processes.pop(session.session_id, None)
        if process is None or not session.started_by_cora:
            return ConnectionObservation(state=ConnectionState.DISCONNECTED, detail="No matching CORA-owned forwarding process exists; unrelated SSH processes were not touched.")
        _terminate_process(process)
        return ConnectionObservation(state=ConnectionState.DISCONNECTED, endpoint=session.endpoint, detail="CORA-owned SSH forwarding session stopped.")

    def inventory(self) -> Mapping[str, Any]:
        return self.probe.inventory(self.config)

    def namespaces(self) -> tuple[str, ...]:
        return self.probe.namespaces(self.config)

    def _verified_observation(self, *, tunnel_reused: bool = False) -> ConnectionObservation:
        try:
            observation = self.probe.verify(self.config)
        except Exception as exc:
            return ConnectionObservation(state=ConnectionState.UNKNOWN, endpoint=self.config.local_endpoint or self.config.api_server or "UNVERIFIED", detail=f"identity probe failed: {type(exc).__name__}", remote_contacted=True)
        return replace(observation, tunnel_reused=tunnel_reused, command=self._safe_command())

    def _safe_command(self) -> tuple[str, ...]:
        try:
            return self._ssh_command()
        except ValueError:
            return ()

    def _ssh_command(self) -> tuple[str, ...]:
        if not self.config.ssh_gateway or not self.config.forward_target or self.config.local_bind_port is None:
            raise ValueError("SSH forwarding configuration is incomplete")
        forward = f"{self.config.local_bind_host}:{self.config.local_bind_port}:{self.config.remote_api_host}:{self.config.remote_api_port}"
        return (
            "ssh", "-N", "-T", "-o", "ExitOnForwardFailure=yes",
            "-o", "ServerAliveInterval=30", "-o", "ServerAliveCountMax=3",
            "-L", forward, self.config.ssh_gateway,
        )


class ConnectionManager:
    def __init__(self, *, adapter: ConnectionAdapter | None = None, config: KubernetesConnectionConfig | None = None) -> None:
        self._adapter = adapter
        self._config = config or getattr(adapter, "config", None) or KubernetesConnectionConfig()
        self._observation = ConnectionObservation(state=ConnectionState.NOT_CHECKED, detail="Startup is offline by default; explicit Check is required.")
        self._session: OwnedTunnelSession | None = None

    @property
    def adapter(self) -> ConnectionAdapter | None:
        return self._adapter

    @property
    def config(self) -> KubernetesConnectionConfig:
        return self._config

    @property
    def observation(self) -> ConnectionObservation:
        return self._observation

    def expected_endpoint(self, kubeconfig: str | Path | None = None) -> str:
        if kubeconfig is not None:
            return f"KUBECONFIG={Path(kubeconfig).expanduser()} (credentials not inspected)"
        return f"API={self._config.api_server or 'UNCONFIGURED'} LOCAL={self._config.local_endpoint or 'DIRECT'}"

    def preview(self) -> tuple[str, ...]:
        command = getattr(self._adapter, "preview_command", None)
        if command is not None:
            try:
                return tuple(command())
            except ValueError:
                return ()
        return ("connection-check", "EXPLICIT_ADAPTER_REQUIRED", "NO_NETWORK")

    @property
    def owned_session(self) -> OwnedTunnelSession | None:
        return self._session

    def start(self, *, approved: bool = False) -> ConnectionObservation:
        if not approved:
            self._observation = replace(self._observation, state=ConnectionState.APPROVAL_REQUIRED, detail="Explicit operator approval is required before starting or repairing SSH forwarding.")
            return self._observation
        starter = getattr(self._adapter, "start_owned_session", None)
        if starter is None:
            self._observation = ConnectionObservation(state=ConnectionState.UNKNOWN, detail="Tunnel start requires an explicit approved adapter; no process was started.")
            return self._observation
        session, observation = starter()
        if session is not None and (not isinstance(session, OwnedTunnelSession) or not session.started_by_cora):
            self._observation = ConnectionObservation(state=ConnectionState.UNKNOWN, detail="adapter returned an unowned tunnel session")
            return self._observation
        self._session = session
        self._observation = observation
        return observation

    def stop(self) -> ConnectionObservation:
        if self._session is None or not self._session.started_by_cora:
            self._observation = ConnectionObservation(state=ConnectionState.DISCONNECTED, detail="No CORA-owned tunnel session exists; unrelated processes were not touched.")
            return self._observation
        stopper = getattr(self._adapter, "stop_owned_session", None)
        if stopper is None:
            self._observation = ConnectionObservation(state=ConnectionState.UNKNOWN, detail="owned session cannot be stopped by the configured adapter")
            return self._observation
        self._observation = stopper(self._session)
        self._session = None
        return self._observation

    def reconnect(self, *, approved: bool = False) -> ConnectionObservation:
        if not approved:
            self._observation = replace(self._observation, state=ConnectionState.APPROVAL_REQUIRED, detail="Explicit operator approval is required before reconnecting SSH forwarding.")
            return self._observation
        if self._session is not None:
            self.stop()
        return self.start(approved=True)

    def namespaces(self) -> tuple[str, ...]:
        provider = getattr(self._adapter, "namespaces", None)
        if provider is None:
            raise RuntimeError("configured connection adapter does not expose namespace discovery")
        return tuple(str(item) for item in provider())

    def select_namespace(self, namespace: str) -> ConnectionObservation:
        value = str(namespace).strip()
        if not value or "/" in value or "\\" in value or ".." in value:
            raise ValueError("unsafe Kubernetes namespace")
        self._config = replace(self._config, namespace=value)
        if self._adapter is not None and hasattr(self._adapter, "config"):
            self._adapter.config = self._config
        self._observation = replace(
            self._observation,
            state=ConnectionState.NOT_CHECKED,
            namespace=value,
            namespace_access=False,
            detail=f"namespace scope changed to {value}; re-verification is required",
        )
        return self._observation

    def check(self, *, allow_live: bool = False, expected_cluster: str | None = None, expected_user: str | None = None) -> ConnectionObservation:
        if self._adapter is None:
            self._observation = ConnectionObservation(state=ConnectionState.DISCONNECTED, detail="No adapter configured. Offline console did not contact live infrastructure.")
            return self._observation
        if not allow_live and not isinstance(self._adapter, OfflineConnectionAdapter):
            self._observation = ConnectionObservation(state=ConnectionState.UNKNOWN, detail="Live adapter requires an explicit operator-approved read-only command.")
            return self._observation
        observed = self._adapter.check()
        # Only classify a verified connection as a kubeconfig cluster-name
        # mismatch.  A failed identity probe leaves the cluster name
        # unresolved; rewriting that failure as WRONG_CLUSTER discards the
        # actionable transport/TLS/authentication diagnosis (the recorded
        # P0-C live check exposed this exact failure mode).
        if (
            expected_cluster
            and observed.state in {ConnectionState.DIRECT_CONNECTED, ConnectionState.TUNNELED_CONNECTED}
            and observed.kubeconfig_cluster_name != expected_cluster
        ):
            observed_name = observed.kubeconfig_cluster_name or "UNVERIFIED"
            observed = replace(
                observed,
                state=ConnectionState.WRONG_CLUSTER,
                detail=(
                    "kubeconfig cluster-name mismatch: "
                    f"expected {expected_cluster}, observed {observed_name}; "
                    f"diagnostic_fingerprint={observed.cluster_identity}"
                ),
            )
        elif expected_user and observed.authenticated_user != expected_user:
            observed = replace(observed, state=ConnectionState.AUTH_FAILED, detail=f"authenticated user mismatch: expected {expected_user}, observed {observed.authenticated_user}")
        self._observation = observed
        return observed


def _optional_int(value: str | None) -> int | None:
    if value in {None, ""}:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _int_or_default(value: str | None, default: int) -> int:
    parsed = _optional_int(value)
    return default if parsed is None else parsed


def _kubeconfig_server(path: Path, context_name: str | None) -> str | None:
    """Read only the selected cluster server from kubeconfig metadata."""

    if path.is_symlink() or not path.is_file():
        return None
    try:
        import yaml

        payload = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(payload, Mapping):
            return None
        selected = context_name or payload.get("current-context")
        contexts = {str(item.get("name")): item.get("context", {}) for item in payload.get("contexts", ()) if isinstance(item, Mapping)}
        clusters = {str(item.get("name")): item.get("cluster", {}) for item in payload.get("clusters", ()) if isinstance(item, Mapping)}
        cluster_name = contexts.get(str(selected), {}).get("cluster")
        server = clusters.get(str(cluster_name), {}).get("server")
        return str(server) if server else None
    except Exception:
        return None


def _selected_kubeconfig_cluster_name(path: Path | None, context_name: str | None) -> str | None:
    """Return the selected kubeconfig cluster entry name.

    This is configuration provenance, not an assertion about the remote API
    identity.  The latter is represented separately by ``_cluster_identity``.
    """

    if path is None or path.is_symlink() or not path.is_file():
        return None
    try:
        import yaml

        payload = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(payload, Mapping):
            return None
        selected = context_name or payload.get("current-context")
        if not selected:
            return None
        for item in payload.get("contexts", ()):
            if not isinstance(item, Mapping) or str(item.get("name")) != str(selected):
                continue
            context = item.get("context")
            if not isinstance(context, Mapping):
                return None
            cluster_name = context.get("cluster")
            return str(cluster_name) if cluster_name else None
        return None
    except Exception:
        return None


def _certificate_content_digest(configuration: Any) -> str:
    """Hash CA certificate content, never a CA path string."""

    ca_data = getattr(configuration, "ca_cert_data", None)
    if ca_data:
        content = ca_data if isinstance(ca_data, bytes) else str(ca_data).encode("utf-8")
        return hashlib.sha256(content).hexdigest()[:16]

    ca_path = getattr(configuration, "ssl_ca_cert", None)
    if ca_path:
        try:
            path = Path(str(ca_path))
            if path.is_file() and not path.is_symlink():
                return hashlib.sha256(path.read_bytes()).hexdigest()[:16]
        except (OSError, ValueError, TypeError):
            pass
    return "CA_UNAVAILABLE"


def _cluster_identity(config: KubernetesConnectionConfig, configuration: Any, version: Any) -> str:
    server = str(getattr(configuration, "host", None) or config.api_server or "UNVERIFIED")
    if isinstance(version, Mapping):
        version_text = str(version.get("gitVersion", version.get("git_version", "UNKNOWN")))
    else:
        version_text = str(getattr(version, "git_version", "UNKNOWN"))
    ca_digest = _certificate_content_digest(configuration)
    return f"{server}|{version_text}|ca:{ca_digest}"


def _read_kubernetes_version(client_module: Any, api_client: Any) -> Any:
    """Read the API version through the generated client surface.

    The installed Kubernetes client does not expose the generated-method
    keyword arguments on ``ApiClient.call_api``.  Keeping this compatibility
    boundary small makes the behavior testable without importing or contacting
    a live cluster.
    """

    version_info = client_module.VersionApi(api_client).get_code(
        _return_http_data_only=True,
        _preload_content=True,
    )
    return version_info.to_dict() if hasattr(version_info, "to_dict") else version_info


def _port_is_open(host: str, port: int, timeout: float) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _start_ssh_process(command: tuple[str, ...]) -> TunnelProcess:
    # No shell, no host-key bypass, no command interpolation, and no secret
    # capture. Existing SSH configuration owns authentication and host-key policy.
    return subprocess.Popen(
        command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE, text=True, start_new_session=True,
    )


def _terminate_process(process: TunnelProcess) -> None:
    try:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=2.0)
    except Exception:
        try:
            process.kill()
            process.wait(timeout=2.0)
        except Exception:
            pass
