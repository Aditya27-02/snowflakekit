"""Command-line interface: ``snowflakekit`` / ``python -m snowflakekit``."""

from __future__ import annotations

from collections.abc import Sequence

__all__ = ["main"]


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return the exit code.

    Args:
        argv: Arguments without the program name; defaults to ``sys.argv[1:]``.
    """
    raise NotImplementedError("S4.01")
