"""Prints the release notes of a version, taken from CHANGELOG.md.

The section `## [X.Y.Z]` (until the next `## [`) is used. When it is missing,
the commit subjects since the previous tag are listed instead.
"""
import re
import subprocess
import sys
from pathlib import Path


def from_changelog(version: str) -> str:
    path = Path(__file__).resolve().parents[1] / "CHANGELOG.md"
    if not path.exists():
        return ""
    text = path.read_text(encoding="utf-8")
    match = re.search(rf"^## \[{re.escape(version)}\][^\n]*\n(.*?)(?=^## \[|\Z)", text, re.S | re.M)
    return match.group(1).strip() if match else ""


def from_git() -> str:
    try:
        previous = subprocess.run(
            ["git", "describe", "--tags", "--abbrev=0", "HEAD^"], capture_output=True, text=True, check=True
        ).stdout.strip()
        commits = subprocess.run(
            ["git", "log", f"{previous}..HEAD", "--pretty=format:- %s"], capture_output=True, text=True, check=True
        ).stdout
    except subprocess.CalledProcessError:
        commits = subprocess.run(["git", "log", "--pretty=format:- %s"], capture_output=True, text=True).stdout
    return commits.strip()


def main() -> None:
    version = sys.argv[1]
    notes = from_changelog(version) or from_git() or "Nouvelle version."
    sys.stdout.reconfigure(encoding="utf-8")
    print(notes)


if __name__ == "__main__":
    main()
