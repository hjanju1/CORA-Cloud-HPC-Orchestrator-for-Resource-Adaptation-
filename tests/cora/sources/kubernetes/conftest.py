from __future__ import annotations

from pathlib import Path

import pytest

from .fixture_client import RecordingReadClient


@pytest.fixture
def p0c_client() -> RecordingReadClient:
    return RecordingReadClient.from_file("p0c_statefulset.json")


@pytest.fixture
def p0b_client() -> RecordingReadClient:
    return RecordingReadClient.from_file("p0b_job_7.json")
