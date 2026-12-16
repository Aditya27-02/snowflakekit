"""S1.08: the pure sequencer state machine and clock policies."""

from __future__ import annotations

import dataclasses
import math

import pytest
from hypothesis import given
from hypothesis import strategies as st

from snowflakekit import SnowflakeConfig
from snowflakekit.core.config import ClockPolicy
from snowflakekit.errors import (
    ClockMovedBackwardsError,
    EpochInFutureError,
    TimeExhaustedError,
)
from snowflakekit.runtime.sequencer import (
    Issue,
    SequencerState,
    StepConfig,
    Wait,
    apply_floor,
    skew_ms,
    step,
    step_batch,
)
from snowflakekit.testing import FakeClock

EPOCH = 1_000_000
POLICIES: tuple[ClockPolicy, ...] = ("wait", "raise", "logical")


def cfg(
    *,
    policy: ClockPolicy = "wait",
    unit_ms: int = 1,
    max_unit: int = 10_000,
    max_sequence: int = 3,
    max_backwards_ms: int = 10,
    epoch_ms: int = EPOCH,
) -> StepConfig:
    return StepConfig(
        epoch_ms=epoch_ms,
        time_unit_ms=unit_ms,
        max_unit=max_unit,
        max_sequence=max_sequence,
        policy=policy,
        max_backwards_ms=max_backwards_ms,
    )


def snap(state: SequencerState) -> tuple[int, int, int]:
    return (state.last_unit, state.sequence, state.high_water_ms)


# --------------------------------------------------------------------------
# StepConfig
# --------------------------------------------------------------------------


def test_step_config_from_default_config() -> None:
    c = StepConfig.from_config(SnowflakeConfig())
    assert c.time_unit_ms == 1
    assert c.max_unit == (1 << 41) - 1
    assert c.max_sequence == (1 << 12) - 1
    assert c.policy == "wait"
    assert c.max_backwards_ms == 10


# --------------------------------------------------------------------------
# step: one table-driven test per branch
# --------------------------------------------------------------------------


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("now_ms", [EPOCH - 1, EPOCH - 10_000, 0])
def test_epoch_in_future_before_first_id(policy: ClockPolicy, now_ms: int) -> None:
    state = SequencerState()
    with pytest.raises(EpochInFutureError, match="before the configured epoch"):
        step(state, now_ms, cfg(policy=policy))
    assert snap(state) == (-1, 0, -1)


@pytest.mark.parametrize(
    ("policy", "behind_ms", "expected"),
    [
        ("wait", 2, Wait(0.002, "backwards", 2)),
        ("logical", 2, Issue(0, 1, 2)),
        ("raise", 2, ClockMovedBackwardsError),
        ("wait", 11, ClockMovedBackwardsError),
        ("logical", 11, ClockMovedBackwardsError),
    ],
)
def test_before_epoch_after_ids_is_backwards(
    policy: ClockPolicy, behind_ms: int, expected: object
) -> None:
    c = cfg(policy=policy)
    state = SequencerState()
    assert step(state, EPOCH, c) == Issue(0, 0)
    now = EPOCH - behind_ms
    if isinstance(expected, type):
        before = snap(state)
        with pytest.raises(ClockMovedBackwardsError):
            step(state, now, c)
        assert snap(state) == before
    else:
        assert step(state, now, c) == expected


@pytest.mark.parametrize(
    ("unit_ms", "max_unit", "now_ms", "ok"),
    [
        (1, 100, EPOCH + 100, True),
        (1, 100, EPOCH + 101, False),
        (10, 100, EPOCH + 1009, True),
        (10, 100, EPOCH + 1010, False),
    ],
)
def test_time_exhausted(unit_ms: int, max_unit: int, now_ms: int, ok: bool) -> None:
    c = cfg(unit_ms=unit_ms, max_unit=max_unit)
    state = SequencerState()
    if ok:
        assert step(state, now_ms, c) == Issue(max_unit, 0)
    else:
        with pytest.raises(TimeExhaustedError, match=r"^Time bits exhausted"):
            step(state, now_ms, c)
        assert snap(state) == (-1, 0, -1)


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize(
    ("unit_ms", "start", "later", "expected"),
    [
        (1, None, 0, Issue(0, 0)),
        (1, (3, 2), 7, Issue(7, 0)),
        (10, (3, 2), 45, Issue(4, 0)),
        (10, (3, 3), 49, Issue(4, 0)),
    ],
)
def test_new_unit_resets_sequence(
    policy: ClockPolicy,
    unit_ms: int,
    start: tuple[int, int] | None,
    later: int,
    expected: Issue,
) -> None:
    state = SequencerState()
    if start is not None:
        state = SequencerState(last_unit=start[0], sequence=start[1], high_water_ms=0)
    result = step(state, EPOCH + later, cfg(policy=policy, unit_ms=unit_ms))
    assert result == expected
    assert (state.last_unit, state.sequence) == (expected.unit, expected.sequence)


@pytest.mark.parametrize("policy", POLICIES)
def test_same_unit_increments_sequence(policy: ClockPolicy) -> None:
    c = cfg(policy=policy, unit_ms=10)
    state = SequencerState()
    got = [step(state, EPOCH + 50 + i, c) for i in range(4)]
    assert got == [Issue(5, 0), Issue(5, 1), Issue(5, 2), Issue(5, 3)]


@pytest.mark.parametrize("policy", ["wait", "raise"])
@pytest.mark.parametrize(
    ("unit_ms", "offset", "seconds"),
    [(1, 0, 0.001), (10, 0, 0.010), (10, 3, 0.007), (10, 9, 0.001)],
)
def test_sequence_exhausted_waits_to_next_unit(
    policy: ClockPolicy, unit_ms: int, offset: int, seconds: float
) -> None:
    c = cfg(policy=policy, unit_ms=unit_ms, max_sequence=1)
    state = SequencerState()
    base = EPOCH + 5 * unit_ms
    assert step(state, base, c) == Issue(5, 0)
    assert step(state, base, c) == Issue(5, 1)
    before = snap(state)
    result = step(state, base + offset, c)
    assert isinstance(result, Wait)
    assert result.reason == "sequence"
    assert result.seconds == pytest.approx(seconds)
    assert result.backwards_ms == 0
    assert snap(state) == before


@pytest.mark.parametrize(
    ("unit_ms", "max_back", "offset", "expected"),
    [
        # lead = (last+1)*unit - elapsed
        (1, 10, 0, Issue(6, 0)),  # lead 1
        (10, 10, 0, Issue(6, 0)),  # lead 10 == limit: borrow
        (10, 9, 0, Wait(0.001, "lead")),  # lead 10 > 9
        (10, 1, 9, Issue(6, 0)),  # lead 1 == limit
        (10, 0, 9, Wait(0.001, "lead")),  # lead 1 > 0
        (10, 3, 2, Wait(0.005, "lead")),  # lead 8 > 3
    ],
)
def test_sequence_exhausted_logical_borrows(
    unit_ms: int, max_back: int, offset: int, expected: Issue | Wait
) -> None:
    c = cfg(
        policy="logical", unit_ms=unit_ms, max_sequence=0, max_backwards_ms=max_back
    )
    state = SequencerState()
    base = EPOCH + 5 * unit_ms
    assert step(state, base, c) == Issue(5, 0)
    before = snap(state)
    result = step(state, base + offset, c)
    if isinstance(expected, Wait):
        assert isinstance(result, Wait)
        assert result.reason == "lead"
        assert result.seconds == pytest.approx(expected.seconds)
        assert snap(state) == before
    else:
        assert result == expected


def test_logical_borrow_chain_then_lead_wait() -> None:
    c = cfg(policy="logical", max_sequence=0, max_backwards_ms=3)
    state = SequencerState()
    now = EPOCH + 100
    issued = [step(state, now, c) for _ in range(4)]
    # Issued at units 100 (on time), 101, 102, 103 (lead 3 == limit).
    assert issued == [Issue(100, 0), Issue(101, 0), Issue(102, 0), Issue(103, 0)]
    # A borrow is not a clock skew: backwards_ms stays 0.
    assert all(i.backwards_ms == 0 for i in issued)
    result = step(state, now, c)
    assert result == Wait(0.001, "lead")
    # After waiting the lead off, it borrows again.
    assert step(state, now + 1, c) == Issue(104, 0)


def test_logical_borrow_past_max_unit_raises() -> None:
    c = cfg(policy="logical", max_unit=5, max_sequence=0, max_backwards_ms=10)
    state = SequencerState()
    assert step(state, EPOCH + 5, c) == Issue(5, 0)
    before = snap(state)
    with pytest.raises(TimeExhaustedError, match=r"^Time bits exhausted"):
        step(state, EPOCH + 5, c)
    assert snap(state) == before


@pytest.mark.parametrize("policy", ["wait", "raise"])
def test_sequence_exhausted_in_last_unit_waits_then_raises(policy: ClockPolicy) -> None:
    c = cfg(policy=policy, max_unit=5, max_sequence=0)
    state = SequencerState()
    assert step(state, EPOCH + 5, c) == Issue(5, 0)
    assert step(state, EPOCH + 5, c) == Wait(0.001, "sequence")
    with pytest.raises(TimeExhaustedError):
        step(state, EPOCH + 6, c)


@pytest.mark.parametrize(
    ("policy", "unit_ms", "back", "expected"),
    [
        # last unit 50; behind_ms = 50*unit - elapsed
        ("raise", 1, 1, ClockMovedBackwardsError),
        ("raise", 1, 0, Issue(50, 1)),  # not backwards
        ("wait", 1, 1, Wait(0.001, "backwards", 1)),
        ("wait", 1, 10, Wait(0.010, "backwards", 10)),
        ("wait", 1, 11, ClockMovedBackwardsError),
        ("wait", 10, 1, Wait(0.001, "backwards", 1)),
        ("wait", 10, 10, Wait(0.010, "backwards", 10)),
        ("wait", 10, 11, ClockMovedBackwardsError),
        ("logical", 1, 1, Issue(50, 1, 1)),
        ("logical", 1, 10, Issue(50, 1, 10)),
        ("logical", 1, 11, ClockMovedBackwardsError),
        ("logical", 10, 10, Issue(50, 1, 10)),
        ("logical", 10, 11, ClockMovedBackwardsError),
    ],
)
def test_backwards_policies(
    policy: ClockPolicy, unit_ms: int, back: int, expected: object
) -> None:
    c = cfg(policy=policy, unit_ms=unit_ms)
    state = SequencerState()
    start = EPOCH + 50 * unit_ms
    assert step(state, start, c) == Issue(50, 0)
    before = snap(state)
    if isinstance(expected, type):
        with pytest.raises(ClockMovedBackwardsError) as info:
            step(state, start - back, c)
        assert info.value.behind_ms == back
        assert info.value.limit_ms == 10
        assert snap(state) == before
        return
    result = step(state, start - back, c)
    assert result == expected
    if isinstance(result, Wait):
        assert snap(state) == before


def test_backwards_logical_borrows_on_overflow() -> None:
    c = cfg(policy="logical", max_sequence=1, max_backwards_ms=5)
    state = SequencerState()
    assert step(state, EPOCH + 50, c) == Issue(50, 0)
    now = EPOCH + 47  # 3 ms behind
    assert step(state, now, c) == Issue(50, 1, 3)
    # Unit 50 full: borrow 51 (lead 4 <= 5), still 3 ms of real skew.
    assert step(state, now, c) == Issue(51, 0, 3)
    assert step(state, now, c) == Issue(51, 1, 3)
    # Borrowing 52 would lead by 5: allowed; 53 would lead by 6: wait 1 ms.
    assert step(state, now, c) == Issue(52, 0, 3)
    assert step(state, now, c) == Issue(52, 1, 3)
    assert step(state, now, c) == Wait(0.001, "lead")


def test_logical_skew_is_real_skew_not_lead() -> None:
    c = cfg(policy="logical", max_sequence=0, max_backwards_ms=10)
    state = SequencerState()
    assert step(state, EPOCH + 100, c) == Issue(100, 0)
    assert step(state, EPOCH + 100, c) == Issue(101, 0, 0)  # borrow, no skew
    assert step(state, EPOCH + 100, c) == Issue(102, 0, 0)
    # The clock now really goes back 4 ms; behind the issued unit by 6.
    assert step(state, EPOCH + 96, c) == Issue(103, 0, 4)
    # Clock catches up past everything: back to normal.
    assert step(state, EPOCH + 200, c) == Issue(200, 0, 0)


@pytest.mark.parametrize("policy", POLICIES)
def test_raise_and_wait_leave_state_unchanged(policy: ClockPolicy) -> None:
    c = cfg(policy=policy, max_sequence=0, max_backwards_ms=0)
    state = SequencerState()
    step(state, EPOCH + 10, c)
    before = snap(state)
    for now in (EPOCH + 10, EPOCH + 9, EPOCH - 5):
        try:
            result = step(state, now, c)
        except ClockMovedBackwardsError:
            assert snap(state) == before
        else:
            assert isinstance(result, Wait)
            assert snap(state) == before


# --------------------------------------------------------------------------
# skew_ms
# --------------------------------------------------------------------------


def test_skew_ms_matches_step() -> None:
    c = cfg(policy="logical", max_sequence=0, max_backwards_ms=10)
    state = SequencerState()
    assert skew_ms(state, EPOCH + 100, c) == 0
    step(state, EPOCH + 100, c)
    step(state, EPOCH + 100, c)  # borrowed unit 101
    assert skew_ms(state, EPOCH + 100, c) == 0
    assert skew_ms(state, EPOCH + 97, c) == 3
    assert skew_ms(state, EPOCH + 101, c) == 0
    before = snap(state)
    result = step(state, EPOCH + 97, c)
    assert isinstance(result, Issue)
    assert result.backwards_ms == 3
    assert before != snap(state)


# --------------------------------------------------------------------------
# step_batch
# --------------------------------------------------------------------------


def test_step_batch_rejects_n_below_one() -> None:
    with pytest.raises(ValueError, match="n must be >= 1"):
        step_batch(SequencerState(), EPOCH, 0, cfg())


def test_step_batch_fills_unit_then_waits() -> None:
    c = cfg(max_sequence=3)
    state = SequencerState()
    pairs, wait = step_batch(state, EPOCH + 7, 10, c)
    assert pairs == [(7, 0), (7, 1), (7, 2), (7, 3)]
    assert wait == Wait(0.001, "sequence")
    pairs2, wait2 = step_batch(state, EPOCH + 8, 2, c)
    assert pairs2 == [(8, 0), (8, 1)]
    assert wait2 is None
    pairs3, _ = step_batch(state, EPOCH + 8, 10, c)
    assert pairs3 == [(8, 2), (8, 3)]


def test_step_batch_logical_spans_units() -> None:
    c = cfg(policy="logical", max_sequence=1, max_backwards_ms=2)
    state = SequencerState()
    pairs, wait = step_batch(state, EPOCH + 7, 100, c)
    assert pairs == [(7, 0), (7, 1), (8, 0), (8, 1), (9, 0), (9, 1)]
    assert wait == Wait(0.001, "lead")


def test_step_batch_returns_wait_on_backwards() -> None:
    c = cfg(policy="wait")
    state = SequencerState()
    step(state, EPOCH + 50, c)
    before = snap(state)
    pairs, wait = step_batch(state, EPOCH + 45, 5, c)
    assert pairs == []
    assert wait == Wait(0.005, "backwards", 5)
    assert snap(state) == before


def test_step_batch_restores_state_on_raise() -> None:
    c = cfg(policy="logical", max_unit=8, max_sequence=1, max_backwards_ms=100)
    state = SequencerState()
    step(state, EPOCH + 5, c)
    before = snap(state)
    with pytest.raises(TimeExhaustedError):
        step_batch(state, EPOCH + 5, 100, c)
    assert snap(state) == before
    with pytest.raises(ClockMovedBackwardsError):
        step_batch(state, EPOCH - 500, 3, c)
    assert snap(state) == before


def test_step_batch_large() -> None:
    c = StepConfig.from_config(SnowflakeConfig())
    state = SequencerState()
    pairs, wait = step_batch(state, c.epoch_ms + 1_000, 10_000, c)
    assert len(pairs) == 4096
    assert wait is not None and wait.reason == "sequence"
    assert pairs == sorted(set(pairs))


# --------------------------------------------------------------------------
# apply_floor
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("start", "floor", "expected"),
    [
        ((-1, 0), 10, (10, 3)),
        ((5, 1), 10, (10, 3)),
        ((10, 1), 10, (10, 3)),
        ((10, 1), 9, (10, 1)),
        ((-1, 0), -1, (-1, 3)),
    ],
)
def test_apply_floor(
    start: tuple[int, int], floor: int, expected: tuple[int, int]
) -> None:
    c = cfg(max_sequence=3)
    state = SequencerState(last_unit=start[0], sequence=start[1])
    apply_floor(state, floor, c)
    assert (state.last_unit, state.sequence) == expected


@pytest.mark.parametrize("policy", POLICIES)
def test_apply_floor_next_id_is_later(policy: ClockPolicy) -> None:
    c = cfg(policy=policy, max_sequence=3)
    state = SequencerState()
    apply_floor(state, 20, c)
    # Clock in the floor unit: the next ID must be in unit 21 or later.
    result = step(state, EPOCH + 20, c)
    if policy == "logical":
        assert result == Issue(21, 0)
    else:
        assert result == Wait(0.001, "sequence")
        assert step(state, EPOCH + 21, c) == Issue(21, 0)


# --------------------------------------------------------------------------
# Driving step with a FakeClock (how the generator will use it)
# --------------------------------------------------------------------------


def drive(
    clock: FakeClock, state: SequencerState, c: StepConfig, n: int
) -> list[Issue]:
    out: list[Issue] = []
    while len(out) < n:
        result = step(state, clock.now_ms(), c)
        if isinstance(result, Wait):
            clock.sleep(result.seconds)
        else:
            out.append(result)
    return out


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("unit_ms", [1, 10])
def test_fake_clock_sequence_exhaustion(policy: ClockPolicy, unit_ms: int) -> None:
    clock = FakeClock(now_ms=EPOCH + 1_000)
    c = cfg(policy=policy, unit_ms=unit_ms, max_sequence=7, max_backwards_ms=5)
    state = SequencerState()
    issued: list[Issue] = []
    while len(issued) < 100:
        result = step(state, clock.now_ms(), c)
        if isinstance(result, Wait):
            clock.sleep(result.seconds)
            continue
        assert result.unit * unit_ms - (clock.now_ms() - EPOCH) <= 5
        issued.append(result)
    pairs = [(i.unit, i.sequence) for i in issued]
    assert pairs == sorted(set(pairs))
    # 100 IDs need 13 units; only `logical` may borrow up to 5 ms of them.
    assert pairs[-1][0] - pairs[0][0] == 12
    assert clock.sleeps
    if policy != "logical":
        assert len(clock.sleeps) == 12


def test_fake_clock_backwards_wait_recovers() -> None:
    clock = FakeClock(now_ms=EPOCH + 1_000)
    c = cfg(policy="wait", max_sequence=3)
    state = SequencerState()
    drive(clock, state, c, 3)
    clock.set_ms(EPOCH + 995)
    nxt = drive(clock, state, c, 1)
    assert nxt[0].unit >= 1_000
    assert clock.sleeps == [pytest.approx(0.005)]


# --------------------------------------------------------------------------
# Properties
# --------------------------------------------------------------------------

configs = st.builds(
    cfg,
    policy=st.sampled_from(POLICIES),
    unit_ms=st.sampled_from([1, 2, 3, 10]),
    max_unit=st.integers(min_value=50, max_value=400),
    max_sequence=st.sampled_from([0, 1, 3, 7]),
    max_backwards_ms=st.integers(min_value=0, max_value=25),
)

# ("tick", delta_ms) moves the clock (incl. backwards); ("step",) issues one
# ID; ("batch", n) calls step_batch; ("floor", back) applies a lease floor
# ``back`` units below the last issued unit or above it (negative back).
ops = st.lists(
    st.one_of(
        st.tuples(st.just("tick"), st.integers(min_value=-40, max_value=40)),
        st.tuples(st.just("step"), st.just(0)),
        st.tuples(st.just("batch"), st.integers(min_value=1, max_value=12)),
    ),
    max_size=120,
)


def run_ops(c: StepConfig, start: int, program: list[tuple[str, int]]) -> None:
    now = EPOCH + start
    state = SequencerState()
    issued: list[tuple[int, int]] = []
    for op, arg in program:
        if op == "tick":
            now += arg
            continue
        elapsed = now - EPOCH
        before = snap(state)
        hw_before = state.high_water_ms
        skew = skew_ms(state, now, c)
        try:
            if op == "step":
                result = step(state, now, c)
                if isinstance(result, Wait):
                    assert snap(state) == before
                    assert result.seconds > 0
                    if result.reason == "backwards":
                        assert c.policy == "wait"
                        assert 0 < result.backwards_ms <= c.max_backwards_ms
                    continue
                new = [(result.unit, result.sequence)]
                assert result.backwards_ms == skew
                assert 0 <= result.backwards_ms <= max(0, hw_before - elapsed)
                if result.backwards_ms:
                    assert c.policy == "logical"
            else:
                new, wait = step_batch(state, now, arg, c)
                assert len(new) <= arg
                assert (wait is None) == (len(new) == arg)
                if not new:
                    assert snap(state) == before
        except (ClockMovedBackwardsError, TimeExhaustedError, EpochInFutureError):
            assert snap(state) == before
            continue
        for unit, seq in new:
            assert 0 <= seq <= c.max_sequence
            assert 0 <= unit <= c.max_unit
            ahead = unit * c.time_unit_ms - elapsed
            if c.policy == "logical":
                assert ahead <= c.max_backwards_ms
            else:
                # wait/raise never issue ahead of the clock's unit.
                assert unit == elapsed // c.time_unit_ms
        issued.extend(new)
        if new:
            assert (state.last_unit, state.sequence) == new[-1]
    assert issued == sorted(set(issued)), "pairs must be strictly increasing"


@given(c=configs, start=st.integers(min_value=-5, max_value=200), program=ops)
def test_property_strictly_increasing_and_bounded(
    c: StepConfig, start: int, program: list[tuple[str, int]]
) -> None:
    run_ops(c, start, program)


@given(
    c=configs,
    start=st.integers(min_value=0, max_value=100),
    warmup=st.integers(min_value=0, max_value=20),
    jump=st.integers(min_value=-30, max_value=5),
    n=st.integers(min_value=1, max_value=40),
)
def test_property_batch_equals_repeated_step(
    c: StepConfig, start: int, warmup: int, jump: int, n: int
) -> None:
    a = SequencerState()
    now = EPOCH + start
    for _ in range(warmup):
        try:
            step(a, now, c)
        except TimeExhaustedError:
            break
    b = dataclasses.replace(a)
    now += jump
    try:
        pairs, wait = step_batch(a, now, n, c)
    except (ClockMovedBackwardsError, TimeExhaustedError, EpochInFutureError) as exc:
        before = snap(b)
        with pytest.raises(type(exc)):
            for _ in range(n):
                if isinstance(step(b, now, c), Wait):
                    break
        assert snap(a) == before
        return
    expected: list[tuple[int, int]] = []
    expected_wait: Wait | None = None
    for _ in range(n):
        r = step(b, now, c)
        if isinstance(r, Wait):
            expected_wait = r
            break
        expected.append((r.unit, r.sequence))
    assert pairs == expected
    assert wait == expected_wait
    assert snap(a) == snap(b)


@given(
    c=configs,
    start=st.integers(min_value=0, max_value=100),
    program=st.lists(st.integers(min_value=-30, max_value=30), max_size=60),
)
def test_property_wait_makes_progress(
    c: StepConfig, start: int, program: list[int]
) -> None:
    """Sleeping what a Wait says leads to an Issue within two more steps."""
    now = EPOCH + start
    state = SequencerState()
    for delta in program:
        now = max(EPOCH, now + delta)
        try:
            result = step(state, now, c)
            for _ in range(2):
                if isinstance(result, Issue):
                    break
                now += math.ceil(result.seconds * 1000 - 1e-9)
                result = step(state, now, c)
            assert isinstance(result, Issue)
        except (ClockMovedBackwardsError, TimeExhaustedError):
            continue


@given(
    c=configs,
    start=st.integers(min_value=0, max_value=100),
    floors=st.lists(
        st.tuples(st.integers(min_value=-10, max_value=10), st.integers(0, 5)),
        max_size=30,
    ),
)
def test_property_floor_keeps_ids_unique(
    c: StepConfig, start: int, floors: list[tuple[int, int]]
) -> None:
    """Lease handovers never make a later ID repeat or precede an earlier one."""
    now = EPOCH + start
    state = SequencerState()
    issued: list[tuple[int, int]] = []
    for offset, steps in floors:
        floor: int | None = None
        if state.last_unit >= 0:
            target = state.last_unit + offset
            if target >= state.last_unit:
                floor = target
            apply_floor(state, target, c)
        for _ in range(steps):
            try:
                result = step(state, now, c)
            except (ClockMovedBackwardsError, TimeExhaustedError):
                now += 3
                continue
            if isinstance(result, Wait):
                now += math.ceil(result.seconds * 1000 - 1e-9)
                continue
            if floor is not None:
                assert result.unit > floor
                floor = None
            issued.append((result.unit, result.sequence))
    assert issued == sorted(set(issued))


# --------------------------------------------------------------------------
# Handover floor ahead of this host's clock
# --------------------------------------------------------------------------


@pytest.mark.parametrize("policy", POLICIES)
def test_floor_ahead_beyond_limit_says_cross_host_skew(policy: ClockPolicy) -> None:
    c = cfg(policy=policy)
    state = SequencerState()
    apply_floor(state, 50, c)
    assert state.floor_unit == 50
    before = snap(state)
    with pytest.raises(ClockMovedBackwardsError) as info:
        step(state, EPOCH, c)
    msg = str(info.value)
    assert "previous holder of this worker ID" in msg
    assert "50 ms ahead of this host's clock" in msg
    assert "NTP" in msg and "max_backwards_ms" in msg and "clock_backwards" in msg
    assert info.value.behind_ms == 50
    assert info.value.limit_ms == 10
    assert info.value.handover is True
    assert snap(state) == before


def test_own_floor_is_not_reported_as_handover() -> None:
    c = cfg()
    state = SequencerState()
    step(state, EPOCH + 100, c)
    apply_floor(state, state.last_unit, c, handover=False)
    assert state.floor_unit == -1
    with pytest.raises(ClockMovedBackwardsError, match="Clock moved backwards"):
        step(state, EPOCH + 50, c)


def test_backwards_step_after_reaching_floor_keeps_plain_message() -> None:
    c = cfg()
    state = SequencerState()
    apply_floor(state, 50, c)
    step(state, EPOCH + 60, c)  # our clock passed the floor
    with pytest.raises(ClockMovedBackwardsError, match="Clock moved backwards") as info:
        step(state, EPOCH + 20, c)
    assert info.value.handover is False


def test_lower_floor_is_not_recorded() -> None:
    c = cfg()
    state = SequencerState()
    step(state, EPOCH + 100, c)
    apply_floor(state, 40, c)
    assert state.floor_unit == -1


def test_floor_ahead_within_limit_still_waits() -> None:
    c = cfg(policy="wait")
    state = SequencerState()
    apply_floor(state, 5, c)
    assert step(state, EPOCH, c) == Wait(0.005, "backwards", 5)
