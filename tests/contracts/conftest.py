from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml


ROOT = Path(__file__).parents[2]
CONTRACT_DIR = ROOT / "contracts" / "semantic" / "v1"
SCHEMA_PATH = CONTRACT_DIR / "semantic_contract.schema.json"
CONTRACT_PATHS = sorted(CONTRACT_DIR.glob("p0*.yaml"))


@pytest.fixture(scope="session")
def schema() -> dict:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def contracts() -> list[dict]:
    return [yaml.safe_load(path.read_text(encoding="utf-8")) for path in CONTRACT_PATHS]
