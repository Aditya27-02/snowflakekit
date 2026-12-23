"""Run every fenced ``python`` block in README.md and docs/*.md.

Markers go after ``python`` in the fence info string:

* ``no-run``: the block is never executed.
* ``posix``: the block needs a POSIX OS (``SlotProvider``, ``fcntl``,
  ``os.fork``); it is skipped where ``os.name != "posix"``.
"""

from __future__ import annotations

import importlib.util
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
FENCE = re.compile(r"^```(?P<info>[^\n]*)\n(?P<body>.*?)^```[ \t]*$", re.M | re.S)
MISSING_MODULE = re.compile(r"No module named '(?P<name>[\w.]+)'")
# Blocks that need an extra are skipped, not failed, where it is not installed
# (the core-only free-threaded CI job).
OPTIONAL_MODULES = frozenset(
    {
        "asyncpg",
        "django",
        "etcd3gw",
        "fastapi",
        "httpx",
        "kazoo",
        "psycopg",
        "pydantic",
        "pydantic_settings",
        "pymysql",
        "redis",
        "rest_framework",
        "sqlalchemy",
        "tortoise",
    }
)


@dataclass(frozen=True)
class Block:
    """One runnable code block."""

    path: Path
    line: int
    code: str
    posix_only: bool = False

    @property
    def id(self) -> str:
        return f"{self.path.relative_to(ROOT)}:{self.line}"


def _blocks(path: Path) -> list[Block]:
    text = path.read_text(encoding="utf-8")
    found: list[Block] = []
    for match in FENCE.finditer(text):
        info = match.group("info").split()
        if info[:1] != ["python"] or "no-run" in info[1:]:
            continue
        line = text.count("\n", 0, match.start("body")) + 1
        found.append(Block(path, line, match.group("body"), "posix" in info[1:]))
    return found


def _collect() -> list[Block]:
    files = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]
    return [block for path in files if path.exists() for block in _blocks(path)]


BLOCKS = _collect()


@pytest.mark.parametrize("block", BLOCKS, ids=[b.id for b in BLOCKS])
def test_python_block_runs(block: Block, tmp_path: Path) -> None:
    if block.posix_only and os.name != "posix":
        pytest.skip("needs a POSIX OS")
    result = subprocess.run(
        [
            sys.executable,
            "-W",
            # A snippet must pass an explicit worker ID (or show the warning).
            "error:no worker ID was set:UserWarning",
            "-c",
            block.code,
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode != 0:
        missing = MISSING_MODULE.search(result.stderr)
        name = missing.group("name").split(".")[0] if missing else ""
        if name in OPTIONAL_MODULES and importlib.util.find_spec(name) is None:
            pytest.skip(f"needs {name}")
    assert result.returncode == 0, f"{block.id} failed:\n{result.stderr}"


def test_docs_have_front_matter() -> None:
    for path in sorted((ROOT / "docs").glob("*.md")):
        text = path.read_text(encoding="utf-8")
        assert text.startswith("---\n"), f"{path.name}: no front matter"
        head = text.split("\n---\n", 1)[0].splitlines()[1:]
        keys = [line.split(":", 1)[0] for line in head]
        assert keys == ["title", "description"], f"{path.name}: front matter {keys}"
