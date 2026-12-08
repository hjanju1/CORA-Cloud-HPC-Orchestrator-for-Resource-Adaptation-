#!/usr/bin/env python3
"""Independently verify one deterministic starter result."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys


def digest(path: Path) -> tuple[str, int]:
    data = path.read_bytes()
    lines = data.splitlines(keepends=True)
    return hashlib.sha256(data).hexdigest(), len(lines)


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print("usage: verify.py RESULT.json INPUT.txt", file=sys.stderr)
        return 2
    result_path, input_path = Path(argv[1]), Path(argv[2])
    expected_digest, expected_count = digest(input_path)
    result = json.loads(result_path.read_text(encoding="utf-8"))
    checks = {
        "schema_version": result.get("schema_version") == "cora.starter.result/v1",
        "record_count": result.get("record_count") == expected_count,
        "input_sha256": result.get("input_sha256") == expected_digest,
        "status": result.get("status") == "PASS",
    }
    for name, passed in checks.items():
        print(f"{name}={'PASS' if passed else 'FAIL'}")
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
