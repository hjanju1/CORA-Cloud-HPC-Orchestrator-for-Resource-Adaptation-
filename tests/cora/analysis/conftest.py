from __future__ import annotations

import pytest

from tests.cora.sources.kubernetes.fixture_client import RecordingReadClient


@pytest.fixture
def p0c_client() -> RecordingReadClient:
    return RecordingReadClient.from_file("p0c_statefulset.json")
