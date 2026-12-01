from __future__ import annotations

from pathlib import Path


def test_artifact_capability_and_partition_production_code_has_no_fixture_dispatch():
    root = Path(__file__).parents[4] / "src" / "cora"
    text = "\n".join(
        path.read_text(encoding="utf-8")
        for group in ("artifacts", "capabilities", "planning")
        for path in (root / group).rglob("*.py")
    )
    for forbidden in ("p0a", "p0b", "p0c", "MS MARCO", "MiniLM", "Qwen", "SmolLM"):
        assert forbidden.lower() not in text.lower()
    assert "contracts/semantic" not in text
