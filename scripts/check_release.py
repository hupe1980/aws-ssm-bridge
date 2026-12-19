"""Verify the pushed tag against the version shared by Cargo and maturin."""

import sys
import tomllib
from pathlib import Path


def check_release(ref: str) -> None:
    root = Path(__file__).resolve().parents[1]
    package = tomllib.loads((root / "Cargo.toml").read_text())["package"]
    project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
    if project["name"] != package["name"] or "version" not in project["dynamic"]:
        raise SystemExit("Both packages must use Cargo's name and version")
    version = package["version"]
    first_release = next(
        line for line in (root / "CHANGELOG.md").read_text().splitlines()
        if line.startswith("## ")
    )
    if not first_release.startswith(f"## [{version}] "):
        raise SystemExit(f"First changelog entry must describe {version}")
    if ref != f"refs/tags/v{version}":
        raise SystemExit(f"Expected tag v{version}")


if __name__ == "__main__":
    check_release(sys.argv[1])
