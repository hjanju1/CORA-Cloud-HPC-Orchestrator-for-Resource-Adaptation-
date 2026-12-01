"""Bounded, append-only report catalog for the Reports & Evidence Center."""

from __future__ import annotations

import hashlib
import json
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class ReportCatalogError(ValueError):
    pass


@dataclass(frozen=True)
class ReportEntry:
    run_id: str
    report_id: str
    revision: int | None
    stage: str
    kind: str
    source: str
    visibility: str
    formats: tuple[str, ...]
    generated_at: str
    canonical_hash: str | None
    verification_status: str
    certification_status: str
    limitations: tuple[str, ...]
    path: Path
    proves: str
    does_not_prove: str


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _safe_root(root: Path) -> Path:
    root = root.expanduser()
    if root.is_symlink() or not root.is_dir():
        raise ReportCatalogError(f"unsafe or missing report root: {root}")
    return root.resolve()


def _bounded_text(path: Path, limit: int = 12000) -> str:
    raw = path.read_text(encoding="utf-8", errors="replace")[:limit]
    # Remove terminal controls and redact common credential-like values.
    raw = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", raw)
    raw = re.sub(r"(?i)(password|token|secret|credential)\s*[:=]\s*[^\s,]+", r"\1=<REDACTED>", raw)
    return "".join(char if char in "\n\t" or 32 <= ord(char) < 127 else "?" for char in raw)


def _entry(run_id: str, path: Path) -> ReportEntry:
    if path.is_file():
        return ReportEntry(
            run_id=run_id,
            report_id=path.stem,
            revision=None,
            stage="PLANNING/SEMANTIC ONLY",
            kind="legacy-evidence",
            source="narrow-legacy-evidence-root",
            visibility="UNKNOWN",
            formats=(path.suffix.lstrip("."),),
            generated_at="UNKNOWN",
            canonical_hash=None,
            verification_status="LEGACY_UNVERIFIED",
            certification_status="NOT_APPLICABLE",
            limitations=("Legacy evidence has no report manifest; it is not scientific certification.",),
            path=path,
            proves="The local legacy file exists and can be previewed; its content is not promoted to a certified report.",
            does_not_prove="It does not prove a completed Slurm execution or scientific certification.",
        )
    report_json = path / "report.json"
    manifest = path / "certification-manifest.json"
    data: dict[str, Any] = {}
    manifest_data: dict[str, Any] = {}
    if report_json.is_file() and not report_json.is_symlink():
        try:
            data = json.loads(report_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            data = {}
    if manifest.is_file() and not manifest.is_symlink():
        try:
            manifest_data = json.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            manifest_data = {}
    match = re.fullmatch(r"report-r(\d+)-([0-9a-f]+)", path.name)
    revision = int(match.group(1)) if match else None
    formats = tuple(sorted({item.suffix.lstrip(".") for item in path.iterdir() if item.is_file() and item.suffix in {".json", ".md", ".txt", ".pdf"}}))
    verified = "VERIFIED" if report_json.is_file() and manifest_data.get("status") in {"CERTIFIED", "PARTIAL", "FAILED", "UNVERIFIED"} else "LEGACY_UNVERIFIED"
    certification = str(manifest_data.get("status", data.get("certification_status", "UNVERIFIED")))
    limitations = tuple(str(item) for item in data.get("limitations", ())) if isinstance(data, dict) else ()
    return ReportEntry(
        run_id=run_id,
        report_id=str(data.get("report_id", path.name)),
        revision=revision,
        stage="FINAL" if certification in {"CERTIFIED", "PARTIAL"} else "PLANNING",
        kind="technical-report" if report_json.is_file() else "legacy-report",
        source="local-report-root",
        visibility=str(data.get("visibility", "UNKNOWN")),
        formats=formats,
        generated_at=str(data.get("generated_at", manifest_data.get("certified_at", "UNKNOWN"))),
        canonical_hash=data.get("canonical_hash") if isinstance(data.get("canonical_hash"), str) else None,
        verification_status=verified,
        certification_status=certification,
        limitations=limitations,
        path=path,
        proves="The claims and evidence indexed by this report revision, subject to its certification status.",
        does_not_prove="It does not prove unavailable runtime, scheduler, scientific, or private-artifact facts listed as limitations.",
    )


class ReportCatalog:
    def __init__(self, entries: tuple[ReportEntry, ...]) -> None:
        self.entries = entries

    def search(self, query: str = "") -> tuple[ReportEntry, ...]:
        query = query.lower().strip()
        if not query:
            return self.entries
        return tuple(item for item in self.entries if query in " ".join((item.run_id, item.report_id, item.stage, item.kind, item.certification_status)).lower())

    def preview(self, entry: ReportEntry, *, format_name: str = "md", limit: int = 12000) -> str:
        if entry.path.is_symlink():
            raise ReportCatalogError("report path is unsafe")
        candidate = entry.path if entry.path.is_file() else entry.path / f"report.{format_name}"
        if entry.path.is_dir() and format_name and candidate.name != f"report.{format_name}":
            raise ReportCatalogError("report format path is unsafe")
        if not candidate.is_file() or candidate.is_symlink():
            raise ReportCatalogError(f"format unavailable: {format_name}")
        return _bounded_text(candidate, limit=limit)

    def export_public(self, entry: ReportEntry, destination: Path) -> Path:
        if entry.visibility != "PUBLIC_REDACTED":
            raise ReportCatalogError("only an existing PUBLIC_REDACTED report may be exported")
        if destination.exists() or destination.is_symlink():
            raise ReportCatalogError("export destination already exists")
        ancestor = destination.parent
        while ancestor != ancestor.parent:
            if ancestor.is_symlink():
                raise ReportCatalogError("export destination has a symlinked ancestor")
            ancestor = ancestor.parent
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination = destination.resolve()
        if destination.exists():
            raise ReportCatalogError("export destination raced with another writer")
        shutil.copyfile(entry.path / "report.json", destination)
        return destination


def catalog_reports(*, roots: tuple[Path, ...], run_id: str | None = None, legacy_roots: tuple[Path, ...] = ()) -> ReportCatalog:
    entries: list[ReportEntry] = []
    for configured in roots:
        root = _safe_root(configured)
        candidates = [root / run_id] if run_id else [item for item in root.iterdir() if item.is_dir() and not item.is_symlink()]
        for run_root in candidates:
            if not run_root.is_dir() or run_root.is_symlink():
                continue
            for report_dir in sorted(run_root.iterdir()):
                if report_dir.is_dir() and not report_dir.is_symlink() and report_dir.name.startswith("report-"):
                    entries.append(_entry(run_root.name, report_dir))
    for configured in legacy_roots if run_id is None else ():
        root = _safe_root(configured)
        for path in sorted(root.rglob("*")):
            if path.is_symlink() or not path.is_file() or path.suffix not in {".json", ".md", ".txt"}:
                continue
            lowered = path.name.lower()
            if not any(token in lowered for token in ("report", "mapping", "semantic", "replay")):
                continue
            entries.append(_entry(f"LEGACY:{root.name}", path))
    return ReportCatalog(tuple(sorted(entries, key=lambda item: (item.run_id, item.revision or 0, item.report_id))))


def report_file_hash(path: Path) -> str:
    return _sha256(path)

