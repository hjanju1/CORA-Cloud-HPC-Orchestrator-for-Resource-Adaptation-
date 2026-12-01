from pathlib import Path


def test_governance_code_has_no_automatic_selection_or_approval():
    root = Path(__file__).parents[3] / "src" / "cora" / "governance"
    text = "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*.py"))
    assert "candidates[0]" not in text
    assert "candidate_options[0]" not in text
    assert "len(candidates) == 1" not in text
    assert "approve()" not in text
    assert "auto_select" not in text.lower()
    assert "contracts/semantic" not in text


def test_governance_code_has_no_external_execution():
    root = Path(__file__).parents[3] / "src" / "cora" / "governance"
    text = "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*.py"))
    forbidden = ("subprocess", "os.system", "paramiko", "ssh", "kubectl", "sbatch", "srun", "scancel", "mpirun", "torchrun")
    assert not any(value in text.lower() for value in forbidden)
