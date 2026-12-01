from __future__ import annotations

from pathlib import Path


def test_planning_has_no_target_or_execution_implementation():
    root = Path(__file__).parents[4] / "src" / "cora" / "planning"
    text = "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*.py"))
    for forbidden in ("kubectl", "subprocess", "os.system", "ssh", "sbatch", "srun", "mpirun", "torchrun"):
        assert forbidden not in text.lower()


def test_planning_is_not_ground_truth_driven():
    root = Path(__file__).parents[4] / "src" / "cora" / "planning"
    text = "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*.py"))
    assert "yaml" not in text.lower()
    assert "semantic_contract" not in text.lower()
