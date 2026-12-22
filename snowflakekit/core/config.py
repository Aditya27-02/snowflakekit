"""The flat, user-facing configuration of a generator."""

from __future__ import annotations

import time
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final, Literal, get_args

from ..errors import ConfigError, SnowflakeLayoutWarning
from .layout import Layout, SegmentKind

if TYPE_CHECKING:
    from .info import SnowflakeInfo
    from .report import LayoutReport

__all__ = [
    "DEFAULT_EPOCH_MS",
    "DEFAULT_ID",
    "DISCORD_EPOCH_MS",
    "INSTAGRAM_EPOCH_MS",
    "MASTODON_EPOCH_MS",
    "SONYFLAKE_EPOCH_MS",
    "SONYFLAKE_V1_EPOCH_MS",
    "TWITTER_EPOCH_MS",
    "ClockKind",
    "ClockPolicy",
    "SnowflakeConfig",
]

DEFAULT_EPOCH_MS: Final[int] = 1723323246031  # never change this value

# Preset default epochs. They live here (not in presets.py) so the
# SnowflakeConfig.<preset> classmethods can use them as defaults without a
# circular import; presets.py re-exports them.
TWITTER_EPOCH_MS: Final[int] = 1288834974657
DISCORD_EPOCH_MS: Final[int] = 1420070400000
# Sonyflake v2's default StartTime (2025-01-01 UTC). IDs minted by
# sony/sonyflake v1 used 2014-09-01 UTC: pass SONYFLAKE_V1_EPOCH_MS for those.
SONYFLAKE_EPOCH_MS: Final[int] = 1735689600000
SONYFLAKE_V1_EPOCH_MS: Final[int] = 1409529600000
# Epoch that decodes public Instagram IDs (2011-08-24 21:07:01.721 UTC).
INSTAGRAM_EPOCH_MS: Final[int] = 1314220021721
MASTODON_EPOCH_MS: Final[int] = 0


def _unix_us(ts: datetime | int) -> int:
    """Keep sub-millisecond precision until the range order is checked."""
    if isinstance(ts, int) and not isinstance(ts, bool):
        return ts * 1000
    if not isinstance(ts, datetime) or ts.utcoffset() is None:
        raise ConfigError(
            "expected Unix milliseconds or a timezone-aware datetime",
            field="timestamp_ms",
        )
    return (ts - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


class _DefaultId(int):
    """The value of a node or worker ID nobody set.

    It equals, hashes and prints as ``0``. It lets a config tell "left at the
    default" from "set to 0" (see :attr:`SnowflakeConfig.ids_defaulted`) and
    survives ``dataclasses.replace``, copy and pickle because it is stored
    as is.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "0"

    def __reduce__(self) -> tuple[type[_DefaultId], tuple[int]]:
        return (_DefaultId, (0,))


DEFAULT_ID: Final[int] = _DefaultId(0)

ClockPolicy = Literal["wait", "raise", "logical"]
ClockKind = Literal["system", "monotonic"]

_INT_FIELDS: Final[tuple[str, ...]] = (
    "epoch_ms",
    "time_unit_ms",
    "time_bits",
    "node_bits",
    "worker_bits",
    "sequence_bits",
    "node_id",
    "worker_id",
    "max_backwards_ms",
)
_YEAR_MS: Final[int] = 365 * 24 * 3600 * 1000


@dataclass(frozen=True, slots=True)
class SnowflakeConfig:
    """Layout, identity and clock behaviour of a generator.

    The default is the Twitter bit layout (41 time / 5 node / 5 worker /
    12 sequence bits, 1 ms units, signed 63-bit) with ``DEFAULT_EPOCH_MS``.

    Attributes:
        epoch_ms: Unix epoch of the time field, in ms.
        time_unit_ms: Length of one time unit in ms.
        time_bits: Width of the time segment.
        node_bits: Width of the node segment (0 drops it).
        worker_bits: Width of the worker segment (0 drops it).
        sequence_bits: Width of the sequence segment.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        signed: Whether IDs must fit a signed 64-bit integer.
        max_bits: Optional cap on the total layout width; a wider layout is
            rejected (``bits32`` sets 31 so IDs fit a signed 32-bit INT).
        order: Segment order, most significant first.
        clock_backwards: What to do when the clock moves backwards.
        max_backwards_ms: Largest backwards step (or logical lead) tolerated.
        clock: Which clock to use.
    """

    epoch_ms: int = DEFAULT_EPOCH_MS
    time_unit_ms: int = 1
    time_bits: int = 41
    node_bits: int = 5
    worker_bits: int = 5
    sequence_bits: int = 12
    node_id: int = DEFAULT_ID
    worker_id: int = DEFAULT_ID
    signed: bool = True
    order: tuple[SegmentKind, ...] = ("time", "node", "worker", "sequence")
    clock_backwards: ClockPolicy = "wait"
    max_backwards_ms: int = 10
    clock: ClockKind = "system"
    max_bits: int | None = None
    _layout: Layout = field(init=False, repr=False, compare=False, hash=False)

    def __post_init__(self) -> None:
        """Build the layout, then validate."""
        if isinstance(self.order, list):
            # A list would break equality with the tuple default and hashing.
            object.__setattr__(self, "order", tuple(self.order))
        self._check_types()
        layout = Layout.from_bits(
            time_bits=self.time_bits,
            node_bits=self.node_bits,
            worker_bits=self.worker_bits,
            sequence_bits=self.sequence_bits,
            order=self.order,
            time_unit_ms=self.time_unit_ms,
            signed=self.signed,
        )
        object.__setattr__(self, "_layout", layout)
        self._validate()

    def _check_types(self) -> None:
        """Reject bools and non-ints in integer fields."""
        for name in _INT_FIELDS:
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise ConfigError(f"{name} must be an int, got {value!r}", field=name)
        if not isinstance(self.signed, bool):
            raise ConfigError(
                f"signed must be a bool, got {self.signed!r}", field="signed"
            )
        if self.max_bits is not None and (
            isinstance(self.max_bits, bool) or not isinstance(self.max_bits, int)
        ):
            raise ConfigError(
                f"max_bits must be an int or None, got {self.max_bits!r}",
                field="max_bits",
            )

    def _validate(self) -> None:
        """Reject invalid configurations.

        Raises:
            ConfigError: A field is out of range or has the wrong type.
        """
        if self.sequence_bits < 1:
            raise ConfigError("sequence_bits must be >= 1", field="sequence_bits")
        if self.max_bits is not None:
            if self.max_bits < 1:
                raise ConfigError("max_bits must be >= 1", field="max_bits")
            if self.total_bits > self.max_bits:
                raise ConfigError(
                    f"layout is {self.total_bits} bits, wider than max_bits="
                    f"{self.max_bits}",
                    field="max_bits",
                )
        if not 0 <= self.node_id <= self.max_node_id:
            raise ConfigError(
                f"node_id {self.node_id} out of range 0..{self.max_node_id}",
                field="node_id",
            )
        if not 0 <= self.worker_id <= self.max_worker_id:
            raise ConfigError(
                f"worker_id {self.worker_id} out of range 0..{self.max_worker_id}",
                field="worker_id",
            )
        if self.clock_backwards not in get_args(ClockPolicy):
            raise ConfigError(
                f"clock_backwards must be one of {get_args(ClockPolicy)}, "
                f"got {self.clock_backwards!r}",
                field="clock_backwards",
            )
        if self.max_backwards_ms < 0:
            raise ConfigError("max_backwards_ms must be >= 0", field="max_backwards_ms")
        if self.clock not in get_args(ClockKind):
            raise ConfigError(
                f"clock must be one of {get_args(ClockKind)}, got {self.clock!r}",
                field="clock",
            )
        if self.epoch_ms < 0:
            raise ConfigError("epoch_ms must be >= 0", field="epoch_ms")
        now_ms = time.time_ns() // 1_000_000
        if self.epoch_ms > now_ms:
            raise ConfigError("epoch is in the future", field="epoch_ms")
        end_ms = self._end_ms()
        if end_ms <= now_ms:
            warnings.warn(
                f"layout is expired: time bits ran out on "
                f"{self.end_of_life:%Y-%m-%d}; IDs can be parsed but not generated",
                SnowflakeLayoutWarning,
                stacklevel=4,
            )
        elif end_ms - now_ms < _YEAR_MS:
            warnings.warn(
                f"time bits run out on {self.end_of_life:%Y-%m-%d}, "
                "less than a year from now",
                SnowflakeLayoutWarning,
                stacklevel=4,
            )

    def _end_ms(self) -> int:
        """Unix ms at which the time bits run out."""
        return self.epoch_ms + (1 << self.time_bits) * self.time_unit_ms

    @property
    def layout(self) -> Layout:
        """The :class:`Layout` built from the flat fields."""
        return self._layout

    @property
    def ids_defaulted(self) -> bool:
        """True if neither ``node_id`` nor ``worker_id`` was set.

        An explicit ``0`` counts as set. Every process built from such a
        config gets worker ID 0, so IDs collide across processes unless a
        ``worker_ids=`` argument or provider overrides them.
        """
        return isinstance(self.node_id, _DefaultId) and isinstance(
            self.worker_id, _DefaultId
        )

    @property
    def total_bits(self) -> int:
        """Width of the ID in bits."""
        return self._layout.total_bits

    @property
    def max_node_id(self) -> int:
        """Largest node ID (0 if the layout has no node segment)."""
        return self._layout.max_value("node")

    @property
    def max_worker_id(self) -> int:
        """Largest worker ID (0 if the layout has no worker segment)."""
        return self._layout.max_value("worker")

    @property
    def ids_per_unit(self) -> int:
        """IDs one generator can issue per time unit."""
        return self._layout.max_value("sequence") + 1

    @property
    def lifetime(self) -> timedelta:
        """How long the time bits last from the epoch."""
        return timedelta(milliseconds=(1 << self.time_bits) * self.time_unit_ms)

    @property
    def end_of_life(self) -> datetime:
        """When the time bits run out (UTC).

        Clamped to ``datetime.max`` (year 9999) for layouts that outlive it,
        as in :meth:`describe`.
        """
        from .report import _ms_to_dt

        return _ms_to_dt(self._end_ms())

    def describe(self, *, now_ms: int | None = None) -> LayoutReport:
        """Return a :class:`LayoutReport` for this config.

        Args:
            now_ms: Current time in Unix ms; defaults to the system clock.
        """
        return self.layout.describe(self.epoch_ms, now_ms=now_ms)

    def parse(self, snowflake_id: int) -> SnowflakeInfo:
        """Split an ID issued under this config into its fields."""
        from .info import parse_with

        return parse_with(self, snowflake_id)

    def compose(
        self,
        *,
        timestamp_ms: int,
        node_id: int = 0,
        worker_id: int = 0,
        sequence: int = 0,
    ) -> int:
        """Build the ID for the given fields (see :func:`snowflakekit.info.compose`).

        Args:
            timestamp_ms: Unix time in ms, floored to the time unit.
            node_id: Node ID.
            worker_id: Worker ID.
            sequence: Sequence number.
        """
        from .info import compose

        return compose(
            self,
            timestamp_ms=timestamp_ms,
            node_id=node_id,
            worker_id=worker_id,
            sequence=sequence,
        )

    def min_id_at(self, ts: datetime | int) -> int:
        """Return the first ID in the unit containing a Unix ms or aware datetime."""
        return self.compose(timestamp_ms=_unix_us(ts) // 1000)

    def max_id_at(self, ts: datetime | int) -> int:
        """Return the last ID in the unit containing a Unix ms or aware datetime."""
        return self.compose(
            timestamp_ms=_unix_us(ts) // 1000,
            node_id=self.max_node_id,
            worker_id=self.max_worker_id,
            sequence=self.layout.max_value("sequence"),
        )

    def id_range(self, start: datetime | int, end: datetime | int) -> tuple[int, int]:
        """Return inclusive ID bounds across all nodes and workers.

        Accept Unix milliseconds or timezone-aware datetimes. Both endpoint
        units are included in full, even for a layout coarser than 1 ms.

        Raises:
            ConfigError: An endpoint is invalid, outside the layout's lifetime,
                or the end precedes the start.
        """
        start_us, end_us = _unix_us(start), _unix_us(end)
        if end_us < start_us:
            raise ConfigError("end must not precede start", field="end")
        return self.min_id_at(start_us // 1000), self.max_id_at(end_us // 1000)

    @classmethod
    def from_layout(
        cls,
        layout: Layout,
        *,
        epoch_ms: int = DEFAULT_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
        max_bits: int | None = None,
    ) -> SnowflakeConfig:
        """Build a config from a :class:`Layout`.

        Args:
            layout: The bit layout.
            epoch_ms: Unix epoch of the time field, in ms.
            node_id: This generator's node ID.
            worker_id: This generator's worker ID.
            clock_backwards: Clock-backwards policy.
            max_backwards_ms: Largest backwards step tolerated.
            clock: Which clock to use.
            max_bits: Optional cap on the total width (see the field).

        Returns:
            A config whose ``layout`` equals ``layout``.
        """
        return cls(
            epoch_ms=epoch_ms,
            time_unit_ms=layout.time_unit_ms,
            time_bits=layout.bits("time"),
            node_bits=layout.bits("node"),
            worker_bits=layout.bits("worker"),
            sequence_bits=layout.bits("sequence"),
            node_id=node_id,
            worker_id=worker_id,
            signed=layout.signed,
            order=tuple(segment.kind for segment in layout.segments),
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
            max_bits=max_bits,
        )

    # -- presets (see snowflakekit.presets) ---------------------------------

    @classmethod
    def twitter(
        cls,
        *,
        epoch_ms: int = TWITTER_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """Twitter layout; see :func:`snowflakekit.presets.twitter`."""
        from .. import presets

        return presets.twitter(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def sonyflake(
        cls,
        *,
        epoch_ms: int = SONYFLAKE_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """Sonyflake layout; see :func:`snowflakekit.presets.sonyflake`."""
        from .. import presets

        return presets.sonyflake(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def discord(
        cls,
        *,
        epoch_ms: int = DISCORD_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """Discord layout; see :func:`snowflakekit.presets.discord`."""
        from .. import presets

        return presets.discord(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def instagram(
        cls,
        *,
        epoch_ms: int = INSTAGRAM_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """Instagram layout; see :func:`snowflakekit.presets.instagram`."""
        from .. import presets

        return presets.instagram(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def mastodon(
        cls,
        *,
        epoch_ms: int = MASTODON_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """Mastodon layout; see :func:`snowflakekit.presets.mastodon`."""
        from .. import presets

        return presets.mastodon(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def js_safe(
        cls,
        *,
        epoch_ms: int = DEFAULT_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """53-bit JavaScript-safe layout; see :func:`snowflakekit.presets.js_safe`."""
        from .. import presets

        return presets.js_safe(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def bits32(
        cls,
        *,
        epoch_ms: int,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """31-bit layout for a signed INT; see :func:`snowflakekit.presets.bits32`."""
        from .. import presets

        return presets.bits32(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def bits48(
        cls,
        *,
        epoch_ms: int = DEFAULT_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """48-bit layout; see :func:`snowflakekit.presets.bits48`."""
        from .. import presets

        return presets.bits48(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    @classmethod
    def bits96(
        cls,
        *,
        epoch_ms: int = DEFAULT_EPOCH_MS,
        node_id: int = DEFAULT_ID,
        worker_id: int = DEFAULT_ID,
        clock_backwards: ClockPolicy = "wait",
        max_backwards_ms: int = 10,
        clock: ClockKind = "system",
    ) -> SnowflakeConfig:
        """96-bit layout; see :func:`snowflakekit.presets.bits96`."""
        from .. import presets

        return presets.bits96(
            epoch_ms=epoch_ms,
            node_id=node_id,
            worker_id=worker_id,
            clock_backwards=clock_backwards,
            max_backwards_ms=max_backwards_ms,
            clock=clock,
        )

    # -- other sources -------------------------------------------------------

    @classmethod
    def from_env(
        cls,
        prefix: str = "SNOWFLAKEKIT_",
        environ: Mapping[str, str] | None = None,
        **overrides: int | str | bool,
    ) -> SnowflakeConfig:
        """Build a config from ``{prefix}*`` environment variables.

        Args:
            prefix: Variable name prefix.
            environ: Variables to read; defaults to ``os.environ``.
            **overrides: Field values that win over the environment.
        """
        from .sources import from_env

        return from_env(prefix, environ, **overrides)

    @classmethod
    def from_mapping(cls, data: Mapping[str, object] | object) -> SnowflakeConfig:
        """Build a config from a mapping or an object with matching attributes.

        Args:
            data: A mapping of field names (plus ``preset``), or any object.
        """
        from .sources import from_mapping

        return from_mapping(data)
