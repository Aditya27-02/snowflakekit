"""The pure, lock-free sequencer state machine shared by every generator path."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from ..errors import ClockMovedBackwardsError, EpochInFutureError, TimeExhaustedError

if TYPE_CHECKING:
    from ..core.config import ClockPolicy, SnowflakeConfig

__all__ = [
    "Issue",
    "SequencerState",
    "StepConfig",
    "Wait",
    "apply_floor",
    "skew_ms",
    "step",
    "step_batch",
]


@dataclass(slots=True)
class SequencerState:
    """Mutable sequencer state.

    Attributes:
        last_unit: Time units since the epoch of the last issued ID (-1 = none).
        sequence: Sequence number of the last issued ID.
        high_water_ms: Largest ``now_ms - epoch_ms`` seen by an issued ID
            (-1 = none). It tells a real backwards clock step apart from
            the lead the ``logical`` policy borrows on sequence exhaustion.
        floor_unit: The highest lease-handover floor applied (-1 = none).
            It tells a clock that is behind another host's last timestamp
            apart from a clock that stepped back on this host.
    """

    last_unit: int = -1
    sequence: int = 0
    high_water_ms: int = -1
    floor_unit: int = -1


@dataclass(frozen=True, slots=True)
class StepConfig:
    """The numbers :func:`step` needs, precomputed from a config."""

    epoch_ms: int
    time_unit_ms: int
    max_unit: int
    max_sequence: int
    policy: ClockPolicy
    max_backwards_ms: int

    @classmethod
    def from_config(cls, config: SnowflakeConfig) -> StepConfig:
        """Precompute the step parameters of ``config``."""
        layout = config.layout
        return cls(
            epoch_ms=config.epoch_ms,
            time_unit_ms=config.time_unit_ms,
            max_unit=layout.max_value("time"),
            max_sequence=layout.max_value("sequence"),
            policy=config.clock_backwards,
            max_backwards_ms=config.max_backwards_ms,
        )


@dataclass(frozen=True, slots=True)
class Issue:
    """Issue an ID at ``(unit, sequence)``.

    Attributes:
        unit: Time units since the epoch.
        sequence: Sequence number.
        backwards_ms: > 0 when issued under clock skew (``logical`` policy).
    """

    unit: int
    sequence: int
    backwards_ms: int = 0


@dataclass(frozen=True, slots=True)
class Wait:
    """Wait ``seconds`` and try again.

    Attributes:
        seconds: How long to wait.
        reason: Why: sequence exhausted, clock behind, or logical lead too big.
        backwards_ms: How far the clock is behind (for ``"backwards"``).
    """

    seconds: float
    reason: Literal["sequence", "backwards", "lead"]
    backwards_ms: int = 0


def _time_exhausted(unit: int, cfg: StepConfig) -> TimeExhaustedError:
    return TimeExhaustedError(
        f"Time bits exhausted: time unit {unit} exceeds the maximum "
        f"{cfg.max_unit} (epoch {cfg.epoch_ms} ms, unit {cfg.time_unit_ms} ms)"
    )


def _issue(state: SequencerState, unit: int, sequence: int, elapsed: int) -> None:
    state.last_unit = unit
    state.sequence = sequence
    if elapsed > state.high_water_ms:
        state.high_water_ms = elapsed


def _real_skew(state: SequencerState, elapsed: int) -> int:
    return max(0, state.high_water_ms - elapsed)


def _next_in_unit(
    state: SequencerState, elapsed: int, cfg: StepConfig, backwards_ms: int
) -> Issue | Wait:
    """Next ID in ``state.last_unit``, borrowing the next unit on overflow.

    Only for the ``logical`` policy (or same-unit ``logical`` exhaustion).
    """
    last = state.last_unit
    if state.sequence < cfg.max_sequence:
        seq = state.sequence + 1
        _issue(state, last, seq, elapsed)
        return Issue(last, seq, backwards_ms)
    nxt = last + 1
    if nxt > cfg.max_unit:
        raise _time_exhausted(nxt, cfg)
    lead = nxt * cfg.time_unit_ms - elapsed
    if lead > cfg.max_backwards_ms:
        return Wait((lead - cfg.max_backwards_ms) / 1000, "lead")
    _issue(state, nxt, 0, elapsed)
    return Issue(nxt, 0, backwards_ms)


def _from_floor(state: SequencerState, elapsed: int, cfg: StepConfig) -> bool:
    """Whether the lead over the clock comes from a handover floor.

    True when this host's clock never reached the floored unit (the floor is
    another host's timestamp) and this host's own backwards step, if any, is
    within the limit on its own.
    """
    floor = state.floor_unit
    if floor < 0 or floor * cfg.time_unit_ms <= state.high_water_ms:
        return False
    return _real_skew(state, elapsed) <= cfg.max_backwards_ms


def _backwards_error(
    state: SequencerState, elapsed: int, behind_ms: int, cfg: StepConfig
) -> ClockMovedBackwardsError:
    if not _from_floor(state, elapsed, cfg):
        return ClockMovedBackwardsError(behind_ms, limit_ms=cfg.max_backwards_ms)
    return ClockMovedBackwardsError(
        behind_ms,
        limit_ms=cfg.max_backwards_ms,
        handover=True,
        message=(
            f"The previous holder of this worker ID issued IDs up to "
            f"{behind_ms} ms ahead of this host's clock (limit "
            f"{cfg.max_backwards_ms} ms, policy {cfg.policy!r}); refusing to "
            "issue IDs. The two hosts' clocks disagree: sync both with NTP, "
            "or tolerate the skew with clock_backwards='wait' (waits it out) "
            "or 'logical' (issues ahead of the clock) and a max_backwards_ms "
            "above it."
        ),
    )


def step(state: SequencerState, now_ms: int, cfg: StepConfig) -> Issue | Wait:
    """Advance ``state`` by one ID, or say how long to wait.

    State is mutated only when an :class:`Issue` is returned.

    Args:
        state: The sequencer state; updated in place on :class:`Issue`.
        now_ms: Current wall-clock time in Unix ms.
        cfg: Precomputed step parameters.

    Returns:
        An :class:`Issue` with the ``(unit, sequence)`` to pack, or a
        :class:`Wait` saying how long to sleep before trying again.

    Raises:
        EpochInFutureError: ``now_ms`` is before the epoch and no ID was
            issued yet.
        TimeExhaustedError: The time unit no longer fits the time bits.
        ClockMovedBackwardsError: The clock is behind the last issued unit
            by more than the policy tolerates.
    """
    elapsed = now_ms - cfg.epoch_ms
    last = state.last_unit
    if elapsed < 0 and last == -1:
        raise EpochInFutureError(
            f"Current time {now_ms} ms is before the configured epoch "
            f"{cfg.epoch_ms} ms; check the epoch and the system clock"
        )
    now_unit = elapsed // cfg.time_unit_ms
    if now_unit > cfg.max_unit:
        raise _time_exhausted(now_unit, cfg)

    if now_unit > last:
        _issue(state, now_unit, 0, elapsed)
        return Issue(now_unit, 0)

    if now_unit == last:
        if state.sequence < cfg.max_sequence:
            seq = state.sequence + 1
            _issue(state, last, seq, elapsed)
            return Issue(last, seq)
        if cfg.policy == "logical":
            return _next_in_unit(state, elapsed, cfg, 0)
        return Wait(((last + 1) * cfg.time_unit_ms - elapsed) / 1000, "sequence")

    # The clock is behind the last issued unit.
    behind_ms = last * cfg.time_unit_ms - elapsed
    if behind_ms > cfg.max_backwards_ms or cfg.policy == "raise":
        raise _backwards_error(state, elapsed, behind_ms, cfg)
    if cfg.policy == "wait":
        return Wait(behind_ms / 1000, "backwards", behind_ms)
    return _next_in_unit(state, elapsed, cfg, _real_skew(state, elapsed))


def step_batch(
    state: SequencerState, now_ms: int, n: int, cfg: StepConfig
) -> tuple[list[tuple[int, int]], Wait | None]:
    """Issue up to ``n`` ``(unit, sequence)`` pairs without waiting.

    All pairs are issued at the same ``now_ms``. Under the ``logical``
    policy they all carry the same clock skew, :func:`skew_ms` read before
    the call. If a step raises, ``state`` is restored and nothing is issued.

    Args:
        state: The sequencer state; updated in place.
        now_ms: Current wall-clock time in Unix ms.
        n: Most pairs to issue (>= 1).
        cfg: Precomputed step parameters.

    Returns:
        The pairs, and a :class:`Wait` if the batch stopped early.

    Raises:
        ValueError: ``n`` is less than 1.
    """
    if n < 1:
        raise ValueError(f"n must be >= 1, got {n}")
    saved = (state.last_unit, state.sequence, state.high_water_ms)
    pairs: list[tuple[int, int]] = []
    try:
        while len(pairs) < n:
            result = step(state, now_ms, cfg)
            if isinstance(result, Wait):
                return pairs, result
            pairs.append((result.unit, result.sequence))
            # At a fixed now_ms every further step in this unit is
            # sequence + 1 until the unit is full: take that run at once.
            room = min(cfg.max_sequence - state.sequence, n - len(pairs))
            if room > 0:
                unit, seq = state.last_unit, state.sequence
                pairs.extend((unit, s) for s in range(seq + 1, seq + 1 + room))
                state.sequence = seq + room
    except BaseException:
        state.last_unit, state.sequence, state.high_water_ms = saved
        raise
    return pairs, None


def skew_ms(state: SequencerState, now_ms: int, cfg: StepConfig) -> int:
    """How far behind the clock is, as the next ``logical`` Issue reports it.

    Pure: ``state`` is not changed. It equals the ``backwards_ms`` that
    :func:`step` would put on an :class:`Issue` at ``now_ms`` (0 if the
    clock is not behind the last issued unit, or for the lead the
    ``logical`` policy borrows on its own). Use it for :func:`step_batch`,
    which returns bare pairs.
    """
    elapsed = now_ms - cfg.epoch_ms
    if state.last_unit == -1 or elapsed // cfg.time_unit_ms >= state.last_unit:
        return 0
    return _real_skew(state, elapsed)


def apply_floor(
    state: SequencerState, unit: int, cfg: StepConfig, *, handover: bool = True
) -> None:
    """Make the next ID land after ``unit`` (lease handover).

    If ``unit >= state.last_unit``, the state moves to the end of ``unit``
    (sequence exhausted), so the next ID is in a later unit. A lower floor
    changes nothing.

    Args:
        state: The sequencer state; updated in place.
        unit: The time unit the next ID must come after.
        cfg: Precomputed step parameters.
        handover: ``unit`` is another holder's last timestamp (recorded so a
            clock behind it is reported as cross-host skew). False when the
            floor is this generator's own last unit.
    """
    if unit >= state.last_unit:
        if handover:
            state.floor_unit = unit
        state.last_unit = unit
        state.sequence = cfg.max_sequence
