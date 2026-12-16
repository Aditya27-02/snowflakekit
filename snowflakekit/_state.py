"""The pure, lock-free sequencer state machine shared by every generator path."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from .config import ClockPolicy, SnowflakeConfig

__all__ = [
    "Issue",
    "SequencerState",
    "StepConfig",
    "Wait",
    "apply_floor",
    "step",
    "step_batch",
]


@dataclass(slots=True)
class SequencerState:
    """Mutable sequencer state.

    Attributes:
        last_unit: Time units since the epoch of the last issued ID (-1 = none).
        sequence: Sequence number of the last issued ID.
    """

    last_unit: int = -1
    sequence: int = 0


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


def step(state: SequencerState, now_ms: int, cfg: StepConfig) -> Issue | Wait:
    """Advance ``state`` by one ID, or say how long to wait.

    State is mutated only when an :class:`Issue` is returned.
    """
    raise NotImplementedError("S1.08")


def step_batch(
    state: SequencerState, now_ms: int, n: int, cfg: StepConfig
) -> tuple[list[tuple[int, int]], Wait | None]:
    """Issue up to ``n`` ``(unit, sequence)`` pairs without waiting.

    Returns:
        The pairs, and a :class:`Wait` if the batch stopped early.
    """
    raise NotImplementedError("S1.08")


def apply_floor(state: SequencerState, unit: int, cfg: StepConfig) -> None:
    """Make the next ID land after ``unit`` (lease handover)."""
    raise NotImplementedError("S1.08")
