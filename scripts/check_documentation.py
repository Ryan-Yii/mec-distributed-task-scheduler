"""Verify local Markdown links and paired English/Chinese README section coverage."""

from __future__ import annotations

import re
import sys
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]
DOCUMENTS = [ROOT / "README.md", ROOT / "README.zh-CN.md", ROOT / "CHANGELOG.md"]
DOCUMENTS.extend(sorted((ROOT / "docs").rglob("*.md")))
LINK_PATTERN = re.compile(r"!?\[[^]]*]\(([^)]+)\)")
HEADING_PATTERN = re.compile(r"^#{1,6}\s+(.+?)\s*$", re.MULTILINE)
REQUIRED_HEADINGS = {
    ROOT / "README.md": {
        "Current Status",
        "Reliability Boundaries",
        "Quick Start",
        "Relationship to Downstream Research",
        "Maintenance Status",
    },
    ROOT / "README.zh-CN.md": {
        "当前状态",
        "可靠性边界",
        "快速启动",
        "与下游研究的关系",
        "维护状态",
    },
}
RELEASE_VERSION = "0.3.0"
VERSIONED_FILES = {
    ROOT / "pyproject.toml",
    ROOT / "CITATION.cff",
    ROOT / "CHANGELOG.md",
    ROOT / "README.md",
    ROOT / "README.zh-CN.md",
    ROOT / "docs" / "release-notes" / "v0.3.0.md",
}
VERSION_DECLARATIONS = {
    ROOT / "pyproject.toml": 'version = "0.3.0"',
    ROOT / "uv.lock": 'name = "mec-distributed-task-scheduler"\nversion = "0.3.0"',
    ROOT / "CITATION.cff": 'version: "0.3.0"',
    ROOT / "src" / "mec_scheduler" / "__init__.py": '__version__ = "0.3.0"',
}


def local_targets(document: Path) -> list[Path]:
    """Resolve file links only; web URLs and in-page anchors are intentionally skipped."""
    targets: list[Path] = []
    for target in LINK_PATTERN.findall(document.read_text(encoding="utf-8")):
        target = target.strip().strip("<>")
        if not target or target.startswith(("#", "http://", "https://", "mailto:")):
            continue
        path_text = unquote(target.split("#", maxsplit=1)[0])
        if path_text:
            targets.append((document.parent / path_text).resolve())
    return targets


def main() -> int:
    """Return nonzero for a broken local link or missing paired README core section."""
    errors: list[str] = []
    for document in DOCUMENTS:
        for target in local_targets(document):
            if not target.exists():
                errors.append(f"{document.relative_to(ROOT)}: missing local link target {target}")
    for document, expected in REQUIRED_HEADINGS.items():
        headings = set(HEADING_PATTERN.findall(document.read_text(encoding="utf-8")))
        for heading in sorted(expected - headings):
            errors.append(f"{document.relative_to(ROOT)}: missing required heading {heading!r}")
    for document in sorted(VERSIONED_FILES):
        if RELEASE_VERSION not in document.read_text(encoding="utf-8"):
            errors.append(
                f"{document.relative_to(ROOT)}: missing prepared version {RELEASE_VERSION}"
            )
    for document, declaration in VERSION_DECLARATIONS.items():
        if declaration not in document.read_text(encoding="utf-8"):
            errors.append(
                f"{document.relative_to(ROOT)}: missing version declaration {declaration!r}"
            )
    if errors:
        print("Documentation check failed:", *errors, sep="\n", file=sys.stderr)
        return 1
    print(f"Documentation check passed for {len(DOCUMENTS)} Markdown files.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
