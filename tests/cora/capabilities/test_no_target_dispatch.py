from __future__ import annotations

from pathlib import Path


def test_capability_code_has_no_target_name_dispatch_or_performance_prediction():
    root = Path(__file__).parents[3] / "src" / "cora" / "capabilities"
    text = "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*.py"))
    assert 'target == "mn5"' not in text
    assert "queue time" not in text.lower()
    assert "throughput" not in text.lower()
    assert "speedup" not in text.lower()
