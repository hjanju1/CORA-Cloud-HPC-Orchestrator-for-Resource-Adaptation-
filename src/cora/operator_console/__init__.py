"""CORA's offline-first, backend-connected terminal operator console.

The console package is deliberately a presentation/controller layer.  It does
not contain a second orchestration engine: stage commands are represented as
argv and dispatched through the installed ``cora-live`` entry point, while
source discovery, report cataloguing and connection checks use small typed
adapters that are safe to replace with real providers later.
"""

from .connection import (
    ConnectionManager,
    ConnectionObservation,
    ConnectionState,
    KubernetesConnectionConfig,
    LiveKubernetesConnectionAdapter,
    OfflineConnectionAdapter,
    OwnedTunnelSession,
)
from .discovery import WorkloadInventoryItem, discover_fixture_inventory
from .models import ConsoleContext, RiskClass, StageStatus
from .reports import ReportCatalog, ReportEntry, catalog_reports
from .registry import StageDescriptor, build_stage_registry, command_handler_coverage
from .ui import GuidedConsole, run_console

__all__ = [
    "ConnectionManager",
    "ConnectionObservation",
    "ConnectionState",
    "KubernetesConnectionConfig",
    "LiveKubernetesConnectionAdapter",
    "OfflineConnectionAdapter",
    "OwnedTunnelSession",
    "ConsoleContext",
    "GuidedConsole",
    "ReportCatalog",
    "ReportEntry",
    "RiskClass",
    "StageDescriptor",
    "StageStatus",
    "WorkloadInventoryItem",
    "build_stage_registry",
    "command_handler_coverage",
    "catalog_reports",
    "discover_fixture_inventory",
    "run_console",
]
