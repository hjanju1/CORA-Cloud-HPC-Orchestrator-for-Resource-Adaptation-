#!/usr/bin/env python3
"""List and rehearse the recovered P0-C webinar commands.

This utility deliberately does not execute the recovered live sequence.  The
sequence contains human approvals and remote-mutating operations; the
operator must copy a reviewed command into an approved terminal.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
MANIFEST = HERE / "WEBINAR_COMMANDS.json"


def load_manifest() -> dict:
    with MANIFEST.open(encoding="utf-8") as handle:
        value = json.load(handle)
    commands = value.get("commands")
    if not isinstance(commands, list) or value.get("command_count") != len(commands):
        raise SystemExit("invalid webinar manifest: command_count does not match commands")
    steps = [item.get("step") for item in commands]
    if steps != list(range(1, len(commands) + 1)):
        raise SystemExit("invalid webinar manifest: steps must be contiguous")
    return value


def step_text(item: dict) -> str:
    return (
        f"{item['step']:02d} {item['plane']:<22} {item['risk']:<25} "
        f"{item['label']}"
    )


def command_for(manifest: dict, step: int) -> dict:
    try:
        return manifest["commands"][step - 1]
    except (IndexError, TypeError):
        raise SystemExit(f"unknown step {step}; valid range is 1-{manifest['command_count']}")


def do_list(manifest: dict) -> None:
    print(f"SOURCE={manifest['source']}")
    print(f"EXACT_COMMAND_COUNT={manifest['command_count']}")
    print("COUNT_BASIS=" + manifest["count_basis"])
    for item in manifest["commands"]:
        print(step_text(item))


def do_inspect(manifest: dict, step: int) -> None:
    item = command_for(manifest, step)
    print(step_text(item))
    for key in ("approval", "purpose", "prerequisites", "evidence", "success", "blocker"):
        print(f"{key.upper()}={item[key]}")
    print("EXACT_COMMAND=")
    print(item["command"])


def do_dry_run(manifest: dict) -> None:
    print(f"DRY_RUN_ONLY=YES")
    print(f"EXACT_COMMAND_COUNT={manifest['command_count']}")
    print("No shell, Kubernetes, SSH, Slurm, registry, approval, or transfer operation will be started.")
    for item in manifest["commands"]:
        print(f"\nDRY_RUN_STEP={item['step']:02d}")
        print(f"PLANE={item['plane']}")
        print(f"RISK={item['risk']}")
        print(f"APPROVAL={item['approval']}")
        print(item["command"])


def do_render(manifest: dict) -> None:
    """Render a compact command index for human documentation."""
    print("| Step | Plane | Risk | Approval | Command |")
    print("|---:|---|---|---|---|")
    for item in manifest["commands"]:
        command = item["command"].replace("|", "\\|")
        print(
            f"| {item['step']:02d} | {item['plane']} | {item['risk']} | "
            f"{item['approval']} | `{command}` |"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("list", help="list all recovered commands")
    inspect = sub.add_parser("inspect", help="inspect one command without running it")
    inspect.add_argument("step", type=int)
    sub.add_parser("dry-run", help="print the full sequence without executing it")
    sub.add_parser("render-markdown", help="render the indexed command table")
    args = parser.parse_args(argv)
    manifest = load_manifest()
    if args.action == "list":
        do_list(manifest)
    elif args.action == "inspect":
        do_inspect(manifest, args.step)
    elif args.action == "dry-run":
        do_dry_run(manifest)
    elif args.action == "render-markdown":
        do_render(manifest)
    return 0


if __name__ == "__main__":
    sys.exit(main())
