from pathlib import Path


def test_feasibility_has_no_external_execution_or_ground_truth_dependency():
    root = Path(__file__).parents[3] / "src" / "cora" / "feasibility"
    text = "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*.py"))
    forbidden = (
        "kubectl", "subprocess", "os.system", "paramiko", "ssh", "sbatch", "srun",
        "scancel", "mpirun", "torchrun", "contracts/semantic", "p0a", "p0b", "p0c",
    )
    assert not any(value in text.lower() for value in forbidden)
