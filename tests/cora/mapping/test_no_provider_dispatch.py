from pathlib import Path


def test_mapping_has_no_fixture_or_provider_dispatch_or_rendering():
    root = Path(__file__).parents[3] / "src" / "cora" / "mapping"
    text = "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*.py"))
    forbidden = (
        "p0a", "p0b", "p0c", "ms marco", "qwen", "smollm", "mn5",
        "sbatch", "srun", "mpirun", "torchrun", "kubectl", "subprocess",
        "contracts/semantic",
    )
    assert not any(value in text.lower() for value in forbidden)
