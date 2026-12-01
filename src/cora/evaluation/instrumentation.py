"""Minimal JSONL instrumentation helper for all benchmark semantic classes."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping

from .events import BenchmarkEvent, EventType


class BenchmarkEventRecorder:
    """Write normalized events without adding an observability dependency."""

    def __init__(self, path: str | Path, **context: Any) -> None:
        self._stream = Path(path).open("a", encoding="utf-8")
        self._context = dict(context)
        self._closed = False

    def emit(self, event_type: EventType | str, *, source: str, metadata: Mapping[str, Any] | None = None,
             **overrides: Any) -> BenchmarkEvent:
        if self._closed:
            raise ValueError("event recorder is closed")
        values = dict(self._context)
        values.update(overrides)
        values["event_type"] = event_type.value if isinstance(event_type, EventType) else event_type
        values["source"] = source
        values["metadata"] = dict(metadata or {})
        event = BenchmarkEvent.create(**values)
        self._stream.write(json.dumps(event.to_mapping(), sort_keys=True, separators=(",", ":")) + "\n")
        self._stream.flush()
        return event

    def application_started(self, **kwargs: Any) -> BenchmarkEvent:
        return self.emit(EventType.APPLICATION_STARTED, **kwargs)

    def application_ended(self, **kwargs: Any) -> BenchmarkEvent:
        return self.emit(EventType.APPLICATION_ENDED, **kwargs)

    def results_ready(self, **kwargs: Any) -> BenchmarkEvent:
        return self.emit(EventType.RESULTS_READY, **kwargs)

    def item_started(self, **kwargs: Any) -> BenchmarkEvent:
        return self.emit(EventType.ITEM_STARTED, **kwargs)

    def item_ended(self, **kwargs: Any) -> BenchmarkEvent:
        return self.emit(EventType.ITEM_ENDED, **kwargs)

    def step_started(self, **kwargs: Any) -> BenchmarkEvent:
        return self.emit(EventType.STEP_STARTED, **kwargs)

    def step_ended(self, **kwargs: Any) -> BenchmarkEvent:
        return self.emit(EventType.STEP_ENDED, **kwargs)

    def close(self) -> None:
        if not self._closed:
            self._stream.close()
            self._closed = True

    def __enter__(self) -> "BenchmarkEventRecorder":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
