"""Command-line interface: ``snowflakekit`` / ``python -m snowflakekit``."""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import json
import pathlib
import sqlite3
import sys
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING

from . import encoding, presets
from .core.config import SnowflakeConfig
from .core.info import parse
from .errors import SnowflakeError
from .runtime.generator import SnowflakeGenerator
from .runtime.lease import DEFAULT_MAX_FLOOR_AHEAD_MS as _SUSPECT_AHEAD_MS

if TYPE_CHECKING:
    from .providers.sql import SlotRow, SqlLeaseProvider

__all__ = ["main"]

_BIT_OPTIONS = ("time_bits", "node_bits", "worker_bits", "sequence_bits")
_LAYOUT_OPTIONS = (
    "epoch_ms",
    "time_unit_ms",
    "unsigned",
    *_BIT_OPTIONS,
)


class _Parser(argparse.ArgumentParser):
    """ArgumentParser that raises instead of exiting, so ``main`` returns codes."""

    def error(self, message: str) -> None:  # type: ignore[override]
        raise _UsageError(message)


class _UsageError(Exception):
    pass


def _add_layout_args(parser: argparse.ArgumentParser) -> None:
    group = parser.add_argument_group("layout")
    group.add_argument(
        "--preset",
        help="named preset (twitter, discord, ...) or 'default' for SnowflakeConfig()",
    )
    group.add_argument(
        "--from-env",
        nargs="?",
        const="SNOWFLAKEKIT_",
        metavar="PREFIX",
        help="read the config from PREFIX* environment variables "
        "(default prefix SNOWFLAKEKIT_)",
    )
    group.add_argument("--epoch-ms", type=int, help="custom epoch in Unix ms")
    group.add_argument("--time-unit-ms", type=int, help="length of a time unit in ms")
    group.add_argument("--time-bits", type=int)
    group.add_argument("--node-bits", type=int)
    group.add_argument("--worker-bits", type=int)
    group.add_argument("--sequence-bits", type=int)
    group.add_argument(
        "--unsigned", action="store_true", help="allow layouts wider than 63 bits"
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = _Parser(prog="snowflakekit", description="Snowflake ID tools.")
    sub = parser.add_subparsers(dest="command", required=True, parser_class=_Parser)

    p = sub.add_parser("inspect", help="decode IDs into their fields")
    p.add_argument("ids", nargs="+", metavar="ID")
    _add_layout_args(p)
    p.add_argument(
        "--codec",
        choices=sorted(encoding.CODECS),
        help="decode the IDs from this codec first",
    )
    p.add_argument("--json", action="store_true", help="print JSON")

    p = sub.add_parser("generate", help="generate IDs")
    p.add_argument("-n", type=int, default=1, help="how many IDs (default 1)")
    _add_layout_args(p)
    p.add_argument("--worker-id", type=int, default=0)
    p.add_argument("--node-id", type=int, default=0)
    p.add_argument("--encoding", choices=sorted(encoding.CODECS), help="output codec")
    p.add_argument("--json", action="store_true", help="print JSON")

    p = sub.add_parser("encode", help="encode an integer with a codec")
    p.add_argument("value", type=int)
    p.add_argument("--codec", required=True, choices=sorted(encoding.CODECS))
    p.add_argument("--width", default=None, help="fixed width or 'auto'")
    p.add_argument(
        "--bits",
        type=int,
        default=64,
        help="ID width in bits used by --width auto (default 64)",
    )

    p = sub.add_parser("decode", help="decode text with a codec")
    p.add_argument("text")
    p.add_argument("--codec", required=True, choices=sorted(encoding.CODECS))

    p = sub.add_parser("layout", help="describe a layout")
    _add_layout_args(p)
    p.add_argument("--json", action="store_true", help="print JSON")

    p = sub.add_parser("slots", help="list or reset worker-ID slots of a SQL table")
    slots = p.add_subparsers(dest="slots_command", required=True, parser_class=_Parser)
    s = slots.add_parser("list", help="list slots: owner, expiry, last timestamp")
    _add_slot_backend_args(s)
    s.add_argument("--json", action="store_true", help="print JSON")
    s = slots.add_parser(
        "reset",
        help="delete a free slot's row whose last timestamp is far in the future",
        description="Delete the row of a free (released or expired) slot, and "
        "with it the stored last timestamp, when that timestamp is more than "
        f"{_SUSPECT_AHEAD_MS // 1000} s ahead of this host's clock (a host with "
        "a wrong clock, or a bad write). The stored timestamp is the floor "
        "that keeps the next holder's IDs after the old ones: without it, a "
        "host whose clock is behind could issue duplicate IDs. So a slot "
        "with a plausible timestamp is refused unless --force is given, and "
        "a held slot is always refused.",
    )
    s.add_argument("slot", type=int)
    s.add_argument(
        "--force",
        action="store_true",
        help="reset even if the stored timestamp is not in the future "
        "(risks duplicate IDs from a host whose clock is behind)",
    )
    _add_slot_backend_args(s)
    return parser


def _add_slot_backend_args(parser: argparse.ArgumentParser) -> None:
    backend = parser.add_mutually_exclusive_group(required=True)
    backend.add_argument("--sqlite", metavar="PATH", help="SQLite database file")
    backend.add_argument(
        "--postgres", metavar="CONNINFO", help="libpq connection string or URL"
    )
    parser.add_argument("--table", default="snowflakekit_workers")
    parser.add_argument("--namespace", default="default")


_DEFAULT_PRESET = "default"


def _has_layout(args: argparse.Namespace) -> bool:
    if args.preset is not None or args.from_env is not None:
        return True
    return any(getattr(args, name) not in (None, False) for name in _LAYOUT_OPTIONS)


def _config_from_args(args: argparse.Namespace) -> SnowflakeConfig:
    overrides: dict[str, object] = {}
    for name in ("epoch_ms", "time_unit_ms", *_BIT_OPTIONS):
        value = getattr(args, name)
        if value is not None:
            overrides[name] = value
    if args.unsigned:
        overrides["signed"] = False
    if args.from_env is not None:
        if args.preset is not None:
            raise _UsageError("pass only one of --from-env or --preset")
        config = SnowflakeConfig.from_env(args.from_env)
        return dataclasses.replace(config, **overrides) if overrides else config  # type: ignore[arg-type]
    if args.preset is not None and args.preset.strip().lower() == _DEFAULT_PRESET:
        return SnowflakeConfig(**overrides)  # type: ignore[arg-type]
    if args.preset is not None:
        extra = {"epoch_ms": args.epoch_ms} if args.epoch_ms is not None else {}
        try:
            config = presets.get_preset(args.preset, **extra)
        except TypeError as exc:
            raise _UsageError(f"preset {args.preset!r} needs --epoch-ms") from exc
        overrides.pop("epoch_ms", None)
        return dataclasses.replace(config, **overrides) if overrides else config  # type: ignore[arg-type]
    return SnowflakeConfig(**overrides)  # type: ignore[arg-type]


def _dump(data: object) -> None:
    print(json.dumps(data, indent=2))


def _cmd_inspect(args: argparse.Namespace) -> int:
    if not _has_layout(args):
        raise _UsageError(
            "cannot detect layout from an ID; pass --preset NAME "
            "(--preset default for SnowflakeConfig()), --from-env [PREFIX], "
            "or the bit options"
        )
    config = _config_from_args(args)
    if args.codec:
        codec = encoding.get_codec(args.codec)
        values: list[int | str] = [codec.decode(text) for text in args.ids]
    else:
        values = list(args.ids)
    infos = [parse(value, config=config) for value in values]
    if args.json:
        _dump([info.as_dict() for info in infos])
        return 0
    for i, info in enumerate(infos):
        if i:
            print()
        for key, value in info.as_dict().items():
            print(f"{key}: {value}")
    return 0


def _cmd_generate(args: argparse.Namespace) -> int:
    if args.n < 1:
        raise _UsageError("-n must be at least 1")
    config = dataclasses.replace(
        _config_from_args(args), node_id=args.node_id, worker_id=args.worker_id
    )
    with SnowflakeGenerator(config) as gen:
        ids = [int(i) for i in gen.next_ids(args.n)]
    if args.encoding:
        codec = encoding.get_codec(args.encoding)
        text = [codec.encode(i, "auto", bits=config.total_bits) for i in ids]
    else:
        text = [str(i) for i in ids]
    if args.json:
        if args.encoding:
            _dump(
                [{"id": str(i), "encoded": t} for i, t in zip(ids, text, strict=True)]
            )
        else:
            _dump([{"id": t} for t in text])
    else:
        print("\n".join(text))
    return 0


def _cmd_encode(args: argparse.Namespace) -> int:
    width: int | str | None = args.width
    if width is not None and width != "auto":
        try:
            width = int(width)
        except ValueError:
            raise _UsageError("--width must be an integer or 'auto'") from None
    codec = encoding.get_codec(args.codec)
    print(codec.encode(args.value, width, bits=args.bits))  # type: ignore[arg-type]
    return 0


def _cmd_decode(args: argparse.Namespace) -> int:
    print(encoding.get_codec(args.codec).decode(args.text))
    return 0


def _cmd_layout(args: argparse.Namespace) -> int:
    report = _config_from_args(args).describe()
    if args.json:
        data = dataclasses.asdict(report)
        data["segments"] = [{"kind": s.kind, "bits": s.bits} for s in report.segments]
        data["lifetime"] = str(report.lifetime)
        data["remaining"] = str(report.remaining)
        for key in (
            "end_of_life",
            "int32_safe_until",
            "int64_safe_until",
            "js_safe_until",
        ):
            value = data[key]
            data[key] = value.isoformat() if value is not None else None
        data["warnings"] = list(report.warnings)
        _dump(data)
    else:
        print(report)
    return 0


def _slot_provider(args: argparse.Namespace) -> SqlLeaseProvider:
    from .providers.sql import SqlLeaseProvider

    if args.postgres is not None:
        from .providers.postgres import PostgresProvider

        return PostgresProvider(
            args.postgres,
            table=args.table,
            namespace=args.namespace,
            create_table=False,
        )
    # mode=rw: a mistyped path fails instead of creating an empty database.
    uri = f"{pathlib.Path(args.sqlite).absolute().as_uri()}?mode=rw"
    return SqlLeaseProvider(
        lambda: sqlite3.connect(uri, uri=True, isolation_level=None),
        table=args.table,
        namespace=args.namespace,
        create_table=False,
    )


def _iso_ms(ms: int | None) -> str | None:
    if ms is None:
        return None
    try:
        dt = datetime.datetime.fromtimestamp(ms / 1000, tz=datetime.UTC)
    except (OverflowError, OSError, ValueError):
        return None
    return dt.isoformat(timespec="milliseconds")


def _slot_dict(row: SlotRow) -> dict[str, object]:
    return {
        "slot": row.slot,
        "held": row.held,
        "owner": row.owner,
        "expires_at": None if row.expires_at is None else str(row.expires_at),
        "last_ts": row.last_ts,
        "last_ts_utc": _iso_ms(row.last_ts),
    }


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _cmd_reset(provider: SqlLeaseProvider, slot: int, force: bool) -> int:
    min_last_ts = None if force else _now_ms() + _SUSPECT_AHEAD_MS
    if provider.reset_slot(slot, min_last_ts=min_last_ts):
        print(f"slot {slot} reset")
        return 0
    row = next((r for r in provider.slots() if r.slot == slot), None)
    if row is None:
        reason = "has no row"
    elif row.held:
        reason = "is held"
    else:
        reason = (
            f"has last_ts={row.last_ts}, not more than "
            f"{_SUSPECT_AHEAD_MS // 1000} s ahead of this host's clock; the "
            "floor guards against duplicate IDs (use --force to reset anyway)"
        )
    print(
        f"snowflakekit: error: slot {slot} {reason}; nothing was reset",
        file=sys.stderr,
    )
    return 1


def _cmd_slots(args: argparse.Namespace) -> int:
    provider = _slot_provider(args)
    if args.slots_command == "reset":
        return _cmd_reset(provider, args.slot, args.force)
    rows = [_slot_dict(row) for row in provider.slots()]
    if args.json:
        _dump(rows)
        return 0
    for row in rows:
        state = "held" if row["held"] else "free"
        print(
            f"{row['slot']}\t{state}\towner={row['owner']}\t"
            f"expires_at={row['expires_at']}\tlast_ts={row['last_ts']}"
            f" ({row['last_ts_utc']})"
        )
    return 0


_COMMANDS = {
    "inspect": _cmd_inspect,
    "generate": _cmd_generate,
    "encode": _cmd_encode,
    "decode": _cmd_decode,
    "layout": _cmd_layout,
    "slots": _cmd_slots,
}


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return the exit code.

    Exit codes: 0 success, 1 value error (message on stderr), 2 usage error.

    Args:
        argv: Arguments without the program name; defaults to ``sys.argv[1:]``.
    """
    parser = _build_parser()
    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
    except _UsageError as exc:
        print(f"snowflakekit: error: {exc}", file=sys.stderr)
        return 2
    except SystemExit as exc:  # --help
        return int(exc.code) if isinstance(exc.code, int) else 0
    try:
        return _COMMANDS[args.command](args)
    except _UsageError as exc:
        print(f"snowflakekit: error: {exc}", file=sys.stderr)
        return 2
    except (SnowflakeError, ValueError) as exc:
        print(f"snowflakekit: error: {exc}", file=sys.stderr)
        return 1
