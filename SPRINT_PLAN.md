# snowflakekit 1.0.0 — sprint plan

Execution plan for the 1.0.0 rewrite on branch `feat/v1`, written for many coding agents
working in parallel, one batch at a time. 1.0.0 is one major breaking release: no
compatibility code for 0.1.x, no aliases, no legacy preset.

The design background lives in `PLAN.local.md` (owner's local file, gitignored). **Agents in
other clones do not have it.** This file holds every contract and acceptance criterion a
sprint needs. If the two files disagree, this file wins for implementation details.

---

## Owner decisions (confirmed 2026-12-17)

| # | Assumption | Why |
|---|---|---|
| a | `SnowflakeConfig()` default = **Twitter bit layout** (41 time / 5 node / 5 worker / 12 seq, 1 ms, signed 63-bit) with `epoch_ms = DEFAULT_EPOCH_MS = 1723323246031` (value unchanged from 0.1.x). It is not Twitter's 2010 epoch. Time bits run out on 2094-04-17. | The 0.1.x default (39/7/5/13, 64 bits) passes 2^63 on 2033-04-27 and stops fitting a signed `BIGINT`. |
| b | Env var prefix is **`SNOWFLAKEKIT_`** (`from_env` and `[settings]`). | `SNOWFLAKE_*` clashes with the Snowflake data-warehouse tools (`SNOWFLAKE_ACCOUNT`, ...). |
| c | `requires-python = ">=3.11"`. | 3.10 is EOL; 3.11 is also what the `[etcd]` extra (`etcd3gw`) needs. |
| d | API names: `next_id()` / `anext_id()` / `next_ids(n)` / `anext_ids(n)`. 0.1.x `generate()` is removed. | Mirrors `next`/`anext`. It is the API every user touches. |

Decisions I made in this plan (flag any you disagree with):
1. `SnowflakeConfig`'s segment-order field is named **`order`**, not `layout`, because `.layout` is the property that returns the `Layout` object.
2. Layouts wider than 63 bits must set `signed=False`. That affects the `discord()`, `instagram()` and `mastodon()` presets (64 bits each). `LayoutReport.int64_safe_until` shows when their IDs pass 2^63−1 (Discord: 2084-09-06).
3. `instagram()` and `bits32()` have no default epoch, so the caller must pass `epoch_ms`. `bits32` has a ~24-day lifespan and is for demos only.
4. Static IDs (ints, tuples, `() -> int` callables, `EnvProvider`, `HostnameHashProvider`, `K8sOrdinalProvider`, `PrivateIPProvider`, and a `CompositeProvider` whose `is_static` is True because both parts are static) are **not** re-acquired after `fork()`. The child raises `ForkedGeneratorError`. Only lease providers (slots, SQL, registries, and composites with at least one lease part) re-acquire. Re-reading an env var, the hostname, the pod ordinal or the host's IP in the child would return the parent's ID again, so `as_provider` classifies those providers as static (S2.10).
5. Under the `logical` policy, sequence exhaustion borrows up to `max_backwards_ms` of future time and then **waits**. It raises only when the clock goes backwards beyond the bound.
6. New in 1.0: a `[mysql]` extra (same SQL lease engine as Postgres) and a `[zookeeper]` extra (`kazoo`). Consul moves to "after 1.0" and gets a docs recipe for a custom provider.
7. The generic SQL lease engine (stdlib DB-API, with a SQLite dialect) goes in Batch 2. It needs only the provider protocol, and SQLite gives the lease logic real tests with no infrastructure.
8. The lease/fencing engine (`runtime/lease.py`) goes in **Batch 2**, in parallel with the generator, because both code against a Batch 0 interface. Wiring them end to end (failover, fork) is one Opus sprint in Batch 3.
9. Encoders are **one** sprint. All alphabets share one generic positional codec; per-alphabet sprints would be ~20 lines each.
10. `[settings]` wires only the core worker-ID strategies (`static`, `env`, `k8s`, `ip`, `slot`, `hostname`). Registry providers are built in code; a `registry_url` setting comes after 1.0.
11. Integration tests use env-var URLs plus a `compose.test.yml` and CI service containers. There is **no** `testcontainers` dependency.
12. The release gate (tag `v1.0.0`) is at the end of Batch 5, before benchmarks (Batch 6), as requested. Benchmark numbers then go into the docs after 1.0.0. If you want numbers in the 1.0.0 announcement, run Batch 6 before S5.20. It changes no library code.

---

## Batch overview

| Batch | Sprints | Parallel agents | Gate before next batch |
|---|---|---|---|
| 0 Foundation | S0.01 → S0.02 | 1, then 1 (sequential) | `make test` and `make lint` green; every public name in §C importable; owner reviews contracts |
| 1 Core pieces | S1.01–S1.10, then S1.11 | 10, then 1 | All merged; `make test` + `make lint` green after S1.11 |
| 2 Generator + core providers | S2.01–S2.09, then S2.10 | 9, then 1 | Same, plus `make test` green 3× in a row (flake check) |
| 3 Integration + extras providers | S3.01–S3.07, then S3.08 | 7, then 1 | Same, plus `make test-integration` green against `compose.test.yml` (owner runs it locally once) |
| 4 Tools, docs, CI, release plumbing, asyncpg provider | S4.01–S4.12 | 12 | CI workflow green on the PR into `feat/v1`; README/CHANGELOG reviewed by owner |
| 5 Reviews, fixes, release gate | S5.01–S5.05 → S5.11–S5.15 → S5.20 | 5 → ≤5 → 1 | Every review finding is fixed or waived by the owner; S5.20 checklist done; owner tags `v1.0.0` |
| 6 Benchmarks | S6.01, S6.02 | 2 | Comparison table published in `docs/benchmarks.md`; regression job green on `main` |

Totals: **56 sprints** (2 + 11 + 10 + 8 + 12 + 11 + 2; Batch 5 counts all 5 fix slots, some may be skipped).
Opus sprints are listed in §K.

---

## A. How to run a batch (agents read this first)

Git flow (confirmed by the owner).

1. Before a batch starts, `feat/v1` holds the merged previous batch and its gate is green.
2. One branch per sprint, off the current `feat/v1`: `sprint/S1.04-presets`. Use a worktree
   per agent: `git worktree add ../sfk-S1.04 -b sprint/S1.04-presets feat/v1`.
3. An agent edits **only its owned files**. If it finds that it needs a change in a file it
   does not own, it stops and reports this in its hand-off; it does not edit the file. The
   integration sprint, or a later batch, handles it.
4. An agent never commits and never merges. It leaves its work uncommitted in its own
   worktree on its sprint branch. The owner reviews, commits (plain imperative messages, no
   trailers, no mention of tools or assistants) and merges into `feat/v1`.
5. Done = the sprint's verify command passes, `make lint` passes on the owned files, and the
   hand-off lists changed files, tests added, and any open question.
6. The owner merges the sprint branches into `feat/v1` (merge commit or rebase; owner's choice).
   The batch's integration sprint then runs **alone** on the merged result.
7. Credit: the timestamp-overflow fix is already committed (`2b31693`) with
   `Co-authored-by: mutharasu <mutharasu39@gmail.com>`. Nothing more is needed. Do not rewrite
   or squash that commit.

Rules for every sprint:
- The core (`snowflakekit/` minus `settings.py`, `integrations/`, and providers marked as extras) is
  **stdlib only**. Extras import their dependency inside the module. On `ImportError` they raise
  `MissingExtraError("... pip install 'snowflakekit[<extra>]'")`.
- **stdlib `dataclasses` everywhere.** pydantic appears only in `snowflakekit/settings.py` and
  `snowflakekit/integrations/pydantic.py`.
- Public API: full type hints, no `Any` in public signatures, Google-style docstrings (ruff `D`
  rules are on for `snowflakekit/`), `mypy --strict` clean.
- Tests are written first. Use pytest; `asyncio_mode = "auto"`; use `hypothesis` where a sprint
  says "property". Never sleep on the real clock in unit tests: use `snowflakekit.testing.FakeClock`.
  Real-time tests carry `@pytest.mark.slow` and take < 2 s each.
- Markers: `integration` (needs real infra; deselected by default), `posix` (skipped on
  Windows), `slow`.
- The sprint's verify command is `make sprint T="<test paths>" F="<owned source paths>"`. It
  runs pytest on T, then ruff check, ruff format --check and mypy --strict on F.
- Do not edit `__init__.py`, `pyproject.toml`, `Makefile`, `README.md`, `CHANGELOG.md` or
  `tests/conftest.py` unless the sprint owns them.
- Stubs left by Batch 0 raise `NotImplementedError("<sprint id>")`. Replace only your own.

---

## B. Module layout (final; created by S0.01)

```
snowflakekit/
  __init__.py        public names (§C.1), lazy __getattr__ for settings     [B0 final; integration sprints only]
  __main__.py, cli.py  argparse CLI                                           [S4.01]
  py.typed
  errors.py          exceptions and warnings                                  [B0 final]
  encoding.py        Codec + BASE62, BASE58, BASE36, BASE32 (Crockford), HEX, DECIMAL  [S1.06]  (public)
  presets.py         preset functions, PRESETS, get_preset                     [S1.04]  (public)
  settings.py        SnowflakeOptions, SnowflakeSettings      [settings]       [S3.07]  (public)
  core/              pure data + arithmetic, no I/O (internal; import via snowflakekit)
    __init__.py      (docstring only)
    layout.py        Segment, Layout                                          [S0.02 arithmetic, S1.01 validation]
    report.py        LayoutReport, build_report                               [S1.02]
    config.py        DEFAULT_EPOCH_MS, SnowflakeConfig                         [S0.02 core, S1.03 validation]
    info.py          SnowflakeID (NewType), SnowflakeInfo, parse, compose      [S0.02 core, S1.07, S2.10]
    sources.py       from_env, from_mapping                 [S1.05]
  runtime/           ID generation machinery (internal)
    __init__.py      (docstring only)
    clock.py         Clock protocol, SystemClock, MonotonicClock, make_clock  [B0 System, S1.09]
    sequencer.py     pure sequencer state machine + clock policies [S1.08]
    stats.py         GeneratorStats                                            [B0 final]
    generator.py     SnowflakeGenerator                                        [S2.01]
    fork.py          at-fork registry                           [S2.02]
    lease.py         StaticLeaseManager (B0), LeaseManager (heartbeat + fencing) [S2.03]
  providers/
    __init__.py      lazy re-exports                                           [B0 final]
    base.py          Lease, protocols, StaticProvider, CallableProvider, as_provider, slot helpers [B0 final]
    env.py           EnvProvider                                               [S2.04]
    hostname.py      HostnameHashProvider                                      [S2.04]
    k8s.py           K8sOrdinalProvider                                        [S2.05]
    ip.py            PrivateIPProvider                                         [S2.06]
    slots.py         SlotProvider (fcntl.flock)                                [S2.07]
    sql.py           SqlLeaseProvider + SqlDialect protocol + SQLITE dialect   [S2.08]
    composite.py     CompositeProvider                                         [S2.09]
    redis.py         RedisProvider, AsyncRedisProvider        [redis]          [S3.02]
    postgres.py      POSTGRES dialect, PostgresProvider       [postgres]       [S3.03]
    mysql.py         MYSQL dialect, MySQLProvider             [mysql]          [S3.04]
    zookeeper.py     ZooKeeperProvider                        [zookeeper]      [S3.05]
    etcd.py          EtcdProvider                             [etcd]           [S3.06]
    asyncpg.py       AsyncPostgresProvider                    [asyncpg]        [S4.12]
  integrations/      optional third-party integrations
    __init__.py      (docstring only)
    pydantic.py      SnowflakeIDStr annotated type          [pydantic]       [S4.02]
    sqlalchemy.py    snowflake_column helpers              [sqlalchemy]     [S4.03]
    django.py        SnowflakeField (BigIntegerField)      [django]         [S4.10]
    tortoise.py      SnowflakeField (BigIntField)          [tortoise]       [S4.11]
  testing/           public test helpers (__init__ re-exports the public names)
    __init__.py      FakeClock, MemoryRegistry, MemoryProvider, provider_conformance, aprovider_conformance
    clock.py         FakeClock                                                 [B0 final]
    registry.py      MemoryRegistry, MemoryProvider                            [S1.10]
    conformance.py   provider_conformance, aprovider_conformance               [S1.10]
tests/
  conftest.py        shared fixtures (B0 final)
  fakes/             per-backend fakes, one file per owning sprint
  core/              tests for snowflakekit/core (test_core_arithmetic, test_layout_validation, test_report, test_config, test_info, test_sources)
  runtime/           tests for snowflakekit/runtime (test_clock, test_sequencer, test_generator*, test_fork_registry, test_lease_manager, test_failover, test_fork_e2e)
  providers/         provider tests, one file per owning sprint
  integrations/      test_pydantic.py, test_sqlalchemy.py, test_django.py, test_tortoise.py
  testing/           test_testing.py
  (top level)        test_contracts, test_encoding, test_presets, test_settings, test_cli, test_docs_examples, test_integration_b*.py, golden_vectors.json
  each subdirectory has an empty __init__.py; pytest rootdir is the repo root
docs/                plain Markdown guides (S4.04, S4.05, S4.06)
examples/            fastapi_app.py, sqlalchemy_app.py, django_models.py, tortoise_app.py (S4.02, S4.03, S4.10, S4.11)
compose.test.yml     redis, postgres, mysql, zookeeper, etcd for integration tests (B0)
```

---

## C. Batch 0 contracts (signatures every later sprint relies on)

S0.01 creates all of these. Bodies marked *impl* are fully implemented in Batch 0; every
other body raises `NotImplementedError("<owner sprint>")`. Signatures may change after
Batch 0 only through an integration sprint, which must update this section.

### C.1 `snowflakekit/__init__.py` (final in B0)

```python
__version__: str  # importlib.metadata.version("snowflakekit")
from .config import DEFAULT_EPOCH_MS, SnowflakeConfig
from .layout import Layout, Segment
from .report import LayoutReport
from .info import SnowflakeID, SnowflakeInfo, parse   # SnowflakeID = NewType("SnowflakeID", int)
from .generator import SnowflakeGenerator
from .stats import GeneratorStats
from .clock import Clock, SystemClock, MonotonicClock
from .providers.base import Lease, WorkerIdProvider, AsyncWorkerIdProvider
from .errors import *  # every name in C.2
from . import encoding, presets
# lazy via module __getattr__: SnowflakeSettings, SnowflakeOptions -> snowflakekit.settings
__all__ = [...]  # exactly the names above
```

### C.2 `errors.py` (impl, final)

```python
class SnowflakeError(Exception): ...
class ConfigError(SnowflakeError, ValueError):
    def __init__(self, message: str, *, field: str | None = None) -> None  # .field
class DecodeError(SnowflakeError, ValueError):
    def __init__(self, message: str, *, position: int | None = None, char: str | None = None) -> None
class EpochInFutureError(SnowflakeError, ValueError): ...      # message contains "before the configured epoch"
class TimeExhaustedError(SnowflakeError, OverflowError): ...   # message starts "Time bits exhausted"
class ClockError(SnowflakeError): ...
class ClockMovedBackwardsError(ClockError):
    def __init__(self, behind_ms: int, *, limit_ms: int) -> None  # .behind_ms .limit_ms
class ForkedGeneratorError(SnowflakeError): ...
class LeaseError(SnowflakeError): ...
class LeaseExpiredError(LeaseError): ...       # fenced: no IDs until renewed/reacquired
class LeaseLostError(LeaseError): ...          # renew found another owner or no key
class NoWorkerIdAvailableError(LeaseError): ...# all slots taken
class ProviderError(LeaseError): ...           # backend failure; wraps cause via `raise ... from`
class MissingExtraError(SnowflakeError, ImportError):
    def __init__(self, extra: str, package: str) -> None  # message has: pip install 'snowflakekit[<extra>]'
class SnowflakeLayoutWarning(UserWarning): ...
class InsecureWorkerIdWarning(UserWarning): ...
```

### C.3 `core/layout.py`

```python
SegmentKind = Literal["time", "node", "worker", "sequence"]
SEGMENT_KINDS: tuple[SegmentKind, ...] = ("time", "node", "worker", "sequence")

@dataclass(frozen=True, slots=True)
class Segment:
    kind: SegmentKind
    bits: int

@dataclass(frozen=True, slots=True)
class Layout:
    segments: tuple[Segment, ...]       # most significant first; time first
    time_unit_ms: int = 1
    signed: bool = True                  # True => total_bits <= 63
    # private init=False fields: precomputed shifts/masks, set in __post_init__

    def __post_init__(self) -> None       # S0.02: precompute; calls self._validate() (S1.01)
    @classmethod
    def from_bits(cls, *, time_bits: int, node_bits: int, worker_bits: int, sequence_bits: int,
                  order: tuple[SegmentKind, ...] = SEGMENT_KINDS, time_unit_ms: int = 1,
                  signed: bool = True) -> Layout   # drops 0-bit node/worker; S0.02 impl
    @property
    def total_bits(self) -> int                     # S0.02
    def bits(self, kind: SegmentKind) -> int        # 0 if absent; S0.02
    def shift(self, kind: SegmentKind) -> int       # 0 if absent; S0.02
    def max_value(self, kind: SegmentKind) -> int   # (1<<bits)-1, 0 if absent; S0.02
    def pack(self, *, time: int, node: int = 0, worker: int = 0, sequence: int = 0) -> int
        # S0.02; ConfigError(field=kind) if a value is < 0 or > max_value
    def unpack(self, value: int) -> dict[SegmentKind, int]   # all 4 keys; S0.02; DecodeError if value < 0 or >= 2**total_bits
    def describe(self, epoch_ms: int, *, now_ms: int | None = None) -> LayoutReport  # delegates to report.build_report
    def _validate(self) -> None                     # S1.01 (B0: no-op)
```

### C.4 `core/report.py`

```python
@dataclass(frozen=True, slots=True)
class LayoutReport:
    total_bits: int
    segments: tuple[Segment, ...]
    time_unit_ms: int
    epoch_ms: int
    max_node_id: int
    max_worker_id: int
    max_generators: int            # (max_node_id+1) * (max_worker_id+1)
    ids_per_unit: int              # per generator
    ids_per_second: int            # per generator
    lifetime: timedelta            # 2**time_bits * time_unit_ms
    end_of_life: datetime          # UTC aware
    remaining: timedelta           # end_of_life - now (may be negative)
    fits_int64_signed: bool        # total_bits <= 63
    int64_safe_until: datetime | None  # None if fits_int64_signed; else when IDs pass 2**63-1 (None if never)
    js_safe: bool                  # total_bits <= 53
    js_safe_until: datetime | None # same idea for 2**53-1
    warnings: tuple[str, ...]
    def __str__(self) -> str       # aligned two-column table, used by the CLI

def build_report(layout: Layout, epoch_ms: int, *, now_ms: int | None = None, warn: bool = False) -> LayoutReport  # S1.02
```

### C.5 `core/config.py`

```python
DEFAULT_EPOCH_MS: Final[int] = 1723323246031      # never change this value
ClockPolicy = Literal["wait", "raise", "logical"]
ClockKind = Literal["system", "monotonic"]

@dataclass(frozen=True, slots=True)
class SnowflakeConfig:
    epoch_ms: int = DEFAULT_EPOCH_MS
    time_unit_ms: int = 1
    time_bits: int = 41
    node_bits: int = 5
    worker_bits: int = 5
    sequence_bits: int = 12
    node_id: int = 0
    worker_id: int = 0
    signed: bool = True
    order: tuple[SegmentKind, ...] = ("time", "node", "worker", "sequence")
    clock_backwards: ClockPolicy = "wait"
    max_backwards_ms: int = 10
    clock: ClockKind = "system"
    # _layout: Layout = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None    # S0.02: build _layout (order filtered to non-zero kinds); then self._validate()
    def _validate(self) -> None        # S1.03 (B0: no-op)
    @property
    def layout(self) -> Layout         # S0.02
    @property total_bits -> int; max_node_id -> int; max_worker_id -> int; ids_per_unit -> int   # S0.02
    @property lifetime -> timedelta; end_of_life -> datetime                                    # S1.03
    def describe(self, *, now_ms: int | None = None) -> LayoutReport    # S0.02 delegates to layout.describe
    def parse(self, snowflake_id: int) -> SnowflakeInfo                 # S0.02 impl (info.parse_with)
    def compose(self, *, timestamp_ms: int, node_id: int = 0, worker_id: int = 0, sequence: int = 0) -> int  # delegates info.compose
    @classmethod
    def from_layout(cls, layout: Layout, *, epoch_ms: int = DEFAULT_EPOCH_MS, node_id: int = 0, worker_id: int = 0,
                    clock_backwards: ClockPolicy = "wait", max_backwards_ms: int = 10, clock: ClockKind = "system") -> SnowflakeConfig  # S0.02
    @classmethod twitter / sonyflake / discord / instagram / mastodon / js_safe / bits32 / bits48 / bits96
        # each: same keyword params as the presets.py function; body: `from . import presets; return presets.<name>(...)`
    @classmethod
    def from_env(cls, prefix: str = "SNOWFLAKEKIT_", environ: Mapping[str, str] | None = None,
                 **overrides: int | str | bool) -> SnowflakeConfig     # delegates core/sources.py:from_env
    @classmethod
    def from_mapping(cls, data: Mapping[str, object] | object) -> SnowflakeConfig  # delegates core/sources.py:from_mapping
```

### C.6 `presets.py` (signatures; bodies S1.04)

```python
PresetName = Literal["twitter", "sonyflake", "discord", "instagram", "mastodon",
                     "js_safe", "bits32", "bits48", "bits96"]
TWITTER_EPOCH_MS = 1288834974657; DISCORD_EPOCH_MS = 1420070400000; SONYFLAKE_EPOCH_MS = 1735689600000  # 2025-01-01 UTC
def twitter(*, epoch_ms: int = TWITTER_EPOCH_MS, node_id: int = 0, worker_id: int = 0,
            clock_backwards: ClockPolicy = "wait", max_backwards_ms: int = 10, clock: ClockKind = "system") -> SnowflakeConfig
# sonyflake/discord/js_safe/bits48/bits96/mastodon: same params, own default epoch
# instagram(*, epoch_ms: int, ...) and bits32(*, epoch_ms: int, ...): epoch_ms required
PRESETS: Mapping[PresetName, Callable[..., SnowflakeConfig]]   # B0 impl (maps to the functions)
def get_preset(name: str, **overrides: int | str) -> SnowflakeConfig  # B0 impl: ConfigError(field="preset") listing valid names
```

### C.7 `core/info.py`

```python
SnowflakeID = NewType("SnowflakeID", int)   # S2.10; public as snowflakekit.SnowflakeID; a plain int at runtime

@dataclass(frozen=True, slots=True)
class SnowflakeInfo:
    id: SnowflakeID
    timestamp_ms: int          # Unix ms at the start of the ID's time unit
    node_id: int
    worker_id: int
    sequence: int
    config: SnowflakeConfig = field(repr=False, compare=False)
    @property
    def datetime(self) -> datetime.datetime    # UTC aware; S0.02
    def as_dict(self) -> dict[str, int | str]   # S1.07: id as str, timestamp_ms, iso datetime, node_id, worker_id, sequence

def parse_with(config: SnowflakeConfig, snowflake_id: int) -> SnowflakeInfo   # S0.02 impl
def parse(value: int | str, *, preset: str | None = None, config: SnowflakeConfig | None = None) -> SnowflakeInfo  # S1.07
def compose(config: SnowflakeConfig, *, timestamp_ms: int, node_id: int = 0, worker_id: int = 0, sequence: int = 0) -> int  # S1.07
```

### C.8 `runtime/clock.py` and `testing.FakeClock` (`testing/clock.py`)

```python
class Clock(Protocol):
    def now_ms(self) -> int            # Unix epoch ms (int)
    def monotonic(self) -> float       # seconds; used for lease deadlines only
    def sleep(self, seconds: float) -> None
    async def asleep(self, seconds: float) -> None

class SystemClock:                     # B0 impl: time.time_ns()//1_000_000, time.monotonic, time.sleep, asyncio.sleep
class MonotonicClock:                  # S1.09
    def __init__(self, *, base: Clock | None = None) -> None
def make_clock(kind: ClockKind) -> Clock   # S1.09 (B0: returns SystemClock for "system", stub for "monotonic")

# snowflakekit/testing/clock.py (B0 impl for FakeClock; re-exported by snowflakekit.testing)
class FakeClock:
    def __init__(self, now_ms: int = 1_767_225_600_000, monotonic: float = 1000.0) -> None  # 2026-01-01 UTC
    def now_ms(self) -> int; def monotonic(self) -> float
    def set_ms(self, value: int) -> None          # wall clock may go backwards; monotonic unchanged
    def advance(self, ms: float) -> None          # moves wall and monotonic forward
    def sleep(self, seconds: float) -> None       # advance(seconds*1000); records in .sleeps
    async def asleep(self, seconds: float) -> None
    sleeps: list[float]
    # thread-safe (internal threading.Lock)
```

### C.9 `runtime/sequencer.py` (dataclasses B0, functions S1.08)

```python
@dataclass(slots=True)
class SequencerState:
    last_unit: int = -1        # time units since epoch of the last issued ID
    sequence: int = 0

@dataclass(frozen=True, slots=True)
class StepConfig:
    epoch_ms: int
    time_unit_ms: int
    max_unit: int              # layout.max_value("time")
    max_sequence: int          # layout.max_value("sequence")
    policy: ClockPolicy
    max_backwards_ms: int
    @classmethod
    def from_config(cls, config: SnowflakeConfig) -> StepConfig   # B0 impl

@dataclass(frozen=True, slots=True)
class Issue:
    unit: int; sequence: int; backwards_ms: int = 0   # backwards_ms > 0 when issued under clock skew (logical)
@dataclass(frozen=True, slots=True)
class Wait:
    seconds: float; reason: Literal["sequence", "backwards", "lead"]; backwards_ms: int = 0

def step(state: SequencerState, now_ms: int, cfg: StepConfig) -> Issue | Wait
def step_batch(state: SequencerState, now_ms: int, n: int, cfg: StepConfig) -> tuple[list[tuple[int, int]], Wait | None]
def apply_floor(state: SequencerState, unit: int, cfg: StepConfig) -> None   # lease handover
```

### C.10 `runtime/stats.py` (impl, final)

```python
@dataclass(frozen=True, slots=True)
class GeneratorStats:
    ids_generated: int = 0
    sequence_waits: int = 0
    clock_backwards_events: int = 0
    lease_acquisitions: int = 0
    lease_renew_failures: int = 0
```

### C.11 `providers/base.py` (impl, final)

```python
SlotTarget = Literal["worker", "node", "combined"]

@dataclass(frozen=True, slots=True)
class Lease:
    node_id: int
    worker_id: int
    expires_at: float | None = None        # Clock.monotonic() deadline; None = never expires
    ttl_s: float | None = None             # lease length; heartbeat every ttl_s/3, fence margin max(ttl_s/5, time unit + logical lead)
    last_timestamp_ms: int | None = None   # max Unix ms ever issued under this ID by earlier holders
    token: object = None                   # provider-private

@runtime_checkable
class WorkerIdProvider(Protocol):
    def acquire(self, config: SnowflakeConfig) -> Lease: ...
    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease: ...   # raises LeaseLostError if not owner
    def release(self, lease: Lease, last_timestamp_ms: int) -> None: ...  # idempotent, never raises LeaseLostError

@runtime_checkable
class AsyncWorkerIdProvider(Protocol):   # same names, coroutine methods
    async def acquire(self, config: SnowflakeConfig) -> Lease: ...
    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease: ...
    async def release(self, lease: Lease, last_timestamp_ms: int) -> None: ...

def is_async_provider(obj: object) -> bool          # inspect.iscoroutinefunction(obj.acquire)
class StaticProvider:                                # non-expiring; (node_id, worker_id) fixed
    def __init__(self, node_id: int, worker_id: int) -> None
class CallableProvider:                              # wraps () -> int | tuple[int, int]; int = worker_id, node from config
    def __init__(self, fn: Callable[[], int | tuple[int, int]]) -> None
WorkerIds = int | tuple[int, int] | Callable[[], int | tuple[int, int]] | WorkerIdProvider | AsyncWorkerIdProvider | None
def as_provider(worker_ids: WorkerIds, config: SnowflakeConfig) -> tuple[WorkerIdProvider | AsyncWorkerIdProvider, bool]
    # returns (provider, is_static). None -> StaticProvider(config.node_id, config.worker_id);
    # int/tuple/callable/StaticProvider/CallableProvider/EnvProvider/HostnameHashProvider/
    # K8sOrdinalProvider/PrivateIPProvider (incl. subclasses) -> static, and a CompositeProvider
    # with is_static True (both parts static; lazy import of composite to avoid a cycle)
def slot_capacity(config: SnowflakeConfig, target: SlotTarget) -> int
    # worker: max_worker_id+1; node: max_node_id+1; combined: (max_node_id+1)*(max_worker_id+1)
def split_slot(slot: int, config: SnowflakeConfig, target: SlotTarget) -> tuple[int, int]
    # worker: (config.node_id, slot); node: (slot, config.worker_id); combined: (slot >> worker_bits, slot & worker_mask)
```

**Provider contract (all providers, checked by `testing.provider_conformance`):**
1. `acquire` returns IDs within the config's ranges. It raises `NoWorkerIdAvailableError` when all
   slots are held, and `ProviderError` (chained) on backend failure.
2. `expires_at = clock.monotonic()` read **before** the backend request, plus `ttl_s`. The
   local deadline is then never later than the backend's.
3. `last_timestamp_ms` from `acquire` is the max value ever stored for that slot (None if
   never used). `renew` and `release` store `max(stored, given)`.
4. `renew` raises `LeaseLostError` if the slot is no longer owned by this lease's token.
5. `release` is compare-owner and idempotent. It removes ownership only if it still owns the slot.
6. Providers take `clock: Clock | None = None` (default `SystemClock()`) for testability.
7. No provider issues IDs or touches generator state.

### C.12 `runtime/lease.py`

```python
class LeaseHolder(Protocol):              # what the generator calls
    @property
    def generation(self) -> int: ...      # +1 every time a new lease is installed
    def peek(self) -> Lease | None: ...   # no I/O, no blocking; None if no lease, now >= fence_at, or provider.lease_fenced(lease)
    def ensure(self) -> Lease: ...        # sync; acquire/renew as needed; raises LeaseExpiredError, provider errors
    async def aensure(self) -> Lease: ...
    def note_issued(self, timestamp_ms: int) -> None: ...   # O(1), called under the generator lock
    def after_fork_in_child(self) -> None: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...
    def stats(self) -> tuple[int, int]: ...   # (acquisitions, renew_failures)

class StaticLeaseManager:                 # B0 impl: one non-expiring Lease, generation 1, close no-op
    def __init__(self, provider: WorkerIdProvider, config: SnowflakeConfig) -> None
class LeaseManager:                       # S2.03
    def __init__(self, provider: WorkerIdProvider | AsyncWorkerIdProvider, config: SnowflakeConfig, clock: Clock,
                 *, heartbeat: bool = True, on_renew_failure: Callable[[BaseException], None] | None = None) -> None
    def tick(self) -> None                # one heartbeat step (sync provider); the heartbeat thread loops on it
    async def atick(self) -> None
def make_lease_holder(worker_ids: WorkerIds, config: SnowflakeConfig, clock: Clock) -> tuple[LeaseHolder, bool]
    # B0 impl: static -> (StaticLeaseManager, True); provider -> (LeaseManager, False)
```

Fencing rules (final after Batch 3):
- `fence_at = expires_at - max(ttl_s / 5, (time_unit_ms + lead_ms) / 1000)`; `lead_ms` is
  `max_backwards_ms` under the `logical` policy, else 0. The last ID before the fence can carry
  a timestamp up to one time unit (plus the lead) past it.
- Optional provider hook `lease_fenced(lease) -> bool` (no I/O). `peek()` calls it on every ID;
  True fences at once. `ZooKeeperProvider` uses it for `SUSPENDED`/`LOST` (S3.08).
- The generator compares **lease objects**, not `generation`: under its lock it calls
  `holder.peek()` and re-installs the IDs when `lease is not self._lease`. `generation` is for
  stats only.

### C.13 `runtime/fork.py` and `runtime/generator.py`

```python
# runtime/fork.py
class ForkAware(Protocol):
    def _after_fork_in_child(self) -> None: ...
def register(obj: ForkAware) -> None      # B0: no-op stub that must not raise; S2.02 real impl (weakref)

# runtime/generator.py
class SnowflakeGenerator:
    def __init__(self, config: SnowflakeConfig | None = None, *, worker_ids: WorkerIds = None,
                 clock: Clock | None = None, on_clock_skew: Callable[[int], None] | None = None) -> None
    @property config -> SnowflakeConfig; node_id -> int; worker_id -> int
    def next_id(self) -> SnowflakeID
    async def anext_id(self) -> SnowflakeID
    def next_ids(self, n: int) -> list[SnowflakeID]
    async def anext_ids(self, n: int) -> list[SnowflakeID]   # S2.10: SnowflakeID, no runtime wrapping
    def parse(self, snowflake_id: int) -> SnowflakeInfo
    def start(self) -> None; async def astart(self) -> None      # eager lease acquisition
    def close(self) -> None; async def aclose(self) -> None
    def __enter__/__exit__/__aenter__/__aexit__
    def stats(self) -> GeneratorStats
    def _after_fork_in_child(self) -> None
```

### C.14 pyproject, Makefile, fixtures (S0.01)

- `version = "1.0.0.dev0"`, `requires-python = ">=3.11"`, `dependencies = []`, classifiers
  include `Typing :: Typed`, `Framework :: AsyncIO`, Python 3.11–3.14. Script:
  `snowflakekit = "snowflakekit.cli:main"`.
- Extras: `settings = ["pydantic>=2.7", "pydantic-settings>=2.4"]`, `pydantic = ["pydantic>=2.7"]`,
  `redis = ["redis>=5"]`, `postgres = ["psycopg>=3.1"]`, `mysql = ["PyMySQL>=1.1"]`,
  `zookeeper = ["kazoo>=2.11"]`, `etcd = ["etcd3gw>=<latest major>"]`
  (S0.01 checks the current version on PyPI), `sqlalchemy = ["sqlalchemy>=2.0"]`,
  `django = ["django>=4.2"]` and `tortoise = ["tortoise-orm>=<current minor>"]` (both added by the
  already added in Batch 2), `all = [...]` (every extra).
  mypy `ignore_missing_imports` also covers `django.*` and `tortoise.*`.
- Dev group: pytest, pytest-asyncio, pytest-cov, hypothesis, mypy, ruff, `fakeredis[lua]`.
- `[tool.pytest.ini_options]`: `asyncio_mode = "auto"`, markers `integration`/`posix`/`slow`,
  `addopts = "-m 'not integration'"`. Hypothesis profiles `dev` (100 examples), `ci` (500, derandomize).
- ruff: `select = ["E","F","I","B","UP","D","SIM","RUF"]`, `D` with Google convention for
  `snowflakekit/` only; mypy strict, `ignore_missing_imports` for `kazoo.*`, `etcd3gw.*`, `pymysql.*`.
- Makefile: `install` (`uv sync --all-extras`), `test`, `lint` (ruff check, ruff format --check, mypy),
  `sprint T= F=`, `test-integration` (`uv run pytest -m integration`), `services-up`/`services-down`
  (docker compose -f compose.test.yml), keep `build`/`check`/`clean`.
- `compose.test.yml`: redis:7, postgres:17, mysql:8.4, zookeeper:3.9, etcd v3.5 on fixed,
  non-standard host ports so they do not clash with local services: redis 16379, postgres 15432,
  mysql 13306, zookeeper 12181, etcd 12379. Integration URLs come from env (values for the
  compose services):
  `SNOWFLAKEKIT_TEST_REDIS_URL=redis://localhost:16379/0`,
  `SNOWFLAKEKIT_TEST_POSTGRES_URL=postgresql://snowflakekit:snowflakekit@localhost:15432/snowflakekit`,
  `SNOWFLAKEKIT_TEST_MYSQL_URL=mysql://snowflakekit:snowflakekit@localhost:13306/snowflakekit`,
  `SNOWFLAKEKIT_TEST_ZK_HOSTS=localhost:12181`, `SNOWFLAKEKIT_TEST_ETCD_URL=http://localhost:12379`.
  An integration test skips (not fails) if its URL is unset.
- `tests/conftest.py`: fixtures `fake_clock` (FakeClock), `default_config` (SnowflakeConfig()),
  `config_factory` (kwargs → SnowflakeConfig), `posix_only` skip helper, hypothesis profile loading
  from `HYPOTHESIS_PROFILE`.
- Minimal `.github/workflows/ci.yml`: `make lint` + `make test` on ubuntu, Python 3.11 and 3.13.
  S4.07 replaces it with the full matrix.

---

## D. Batch 0 — Foundation (sequential)

### S0.01 Skeleton and contracts — **Opus**
- **Goal:** create the package layout (§B) and every contract in §C as importable code; remove 0.1.x code and tests.
- **Owned files:** everything under `snowflakekit/` (as stubs), `pyproject.toml`, `Makefile`, `uv.lock`, `compose.test.yml`, `.github/workflows/ci.yml`, `tests/conftest.py`, `tests/__init__.py`, `tests/test_contracts.py`, `tests/fakes/__init__.py`, `tests/providers/__init__.py`; delete `tests/test_32_bits.py`, `tests/test_64_bits.py`, `tests/test_time_bounds.py`.
- **Depends on:** nothing.
- **Acceptance:**
  - All *impl* items in §C work: `errors.py`, `stats.py`, `providers/base.py`, `SystemClock`, `FakeClock`, `StaticLeaseManager`, `make_lease_holder`, `PRESETS`/`get_preset` lookup, `StepConfig.from_config`, `_fork.register` no-op.
  - Every other function/method exists with its final signature and raises `NotImplementedError("<sprint id>")`.
  - `tests/test_contracts.py`: every name in `__all__` imports; `StaticProvider`/`CallableProvider` pass `isinstance(..., WorkerIdProvider)`; `as_provider` maps None/int/tuple/callable to static; `slot_capacity`/`split_slot` for all three targets; `FakeClock` advance/set/sleep; exception hierarchy (`ConfigError` is a `ValueError`, `TimeExhaustedError` is an `OverflowError`, `MissingExtraError` is an `ImportError` and contains the pip hint); `snowflakekit.SnowflakeSettings` access without pydantic raises `MissingExtraError`.
  - Note in the hand-off which 0.1.x test behaviours S2.01 must port (listed in S2.01).
- **Verify:** `make install && make test && make lint`.

### S0.02 Core arithmetic: Layout, config → layout, parse — **Opus**
- **Goal:** the bit-format core that every Batch 1 sprint needs working: pack/unpack, flat config → `Layout`, `parse`.
- **Owned files:** `snowflakekit/core/layout.py`, `snowflakekit/core/config.py`, `snowflakekit/core/info.py`, `tests/core/test_core_arithmetic.py`.
- **Depends on:** S0.01.
- **Acceptance:**
  - `Layout.__post_init__` precomputes shifts (sum of bits of less-significant segments) and masks; `pack`/`unpack`/`bits`/`shift`/`max_value`/`total_bits`/`from_bits` implemented. `_validate` stays a no-op.
  - `SnowflakeConfig.__post_init__` builds `_layout` via `Layout.from_bits(..., order=self.order)`; `layout`, `total_bits`, `max_node_id`, `max_worker_id`, `ids_per_unit`, `from_layout`, `parse`, `describe` (delegation) work.
  - `parse_with` and `SnowflakeInfo.datetime` work: `timestamp_ms = epoch_ms + unit * time_unit_ms`.
  - Tests: default layout is t41/n5/w5/s12, total 63; Sonyflake-like order `("time","sequence","node")` with node 16 / seq 8 places sequence above node; zero-bit node is dropped from segments; `unpack(pack(x)) == x` for hand-picked values in 4 layouts; **Discord golden vector** with a hand-built config (time 42, node 5, worker 5, seq 12, `signed=False`, epoch 1420070400000): `175928847299117063` → timestamp_ms `1462015105796` (2016-04-30T11:18:25.796Z), node 1, worker 0, sequence 7; `pack` out of range raises `ConfigError` with `.field`.
- **Verify:** `make sprint T="tests/core/test_core_arithmetic.py" F="snowflakekit/core/layout.py snowflakekit/core/config.py snowflakekit/core/info.py"` and `make test`.

---

## E. Batch 1 — Core pieces (10 parallel, then S1.11)

### S1.01 Layout validation — **Opus** (reviewed in S5.05)
- **Goal:** `Layout._validate` rejects every invalid layout with a field-named `ConfigError`; property tests prove the format.
- **Owned files:** `snowflakekit/core/layout.py`, `tests/core/test_layout_validation.py`.
- **Depends on:** C.3, S0.02.
- **Acceptance:**
  - Rejects: empty segments; duplicate kinds; `time` not first; missing `time` or `sequence`; any `bits < 1` (bool rejected: `isinstance(x, bool)`); `total_bits < 8`; `signed and total_bits > 63`; `total_bits > 128`; `time_unit_ms < 1` or non-int. `from_bits` rejects negative bits and `order` that is not a permutation of the kinds with non-zero bits (zero-bit kinds may be listed or omitted).
  - Property (hypothesis, random valid layouts): `unpack(pack(x)) == x`; for fixed node/worker, `pack` is strictly increasing in `(time, sequence)` lexicographic order; `pack(...) < 2**total_bits`, and `< 2**63` when signed.
- **Verify:** `make sprint T="tests/core/test_layout_validation.py" F="snowflakekit/core/layout.py"`.

### S1.02 Layout describe / LayoutReport — Sonnet
- **Goal:** `build_report` and `LayoutReport.__str__`.
- **Owned files:** `snowflakekit/core/report.py`, `tests/core/test_report.py`.
- **Depends on:** C.4, S0.02.
- **Acceptance:** every field of C.4 computed; `ids_per_second = ids_per_unit * 1000 // time_unit_ms`; `int64_safe_until` = the datetime when the smallest ID at that time reaches 2^63 (for layouts > 63 bits), `None` if that time is past end-of-life. Same for `js_safe_until` and 2^53. Warnings (strings, also emitted as `SnowflakeLayoutWarning` only when `build_report(..., warn=True)`): wider than 63 bits, wider than 53 bits, remaining lifetime < 1 year, end-of-life already passed. Tests: default config (end_of_life 2094-04-17 UTC, ids/s 4,096,000, max_generators 1024); Discord layout `int64_safe_until` = 2084-09-06; 53-bit layout `js_safe` True; `str(report)` contains total bits and end-of-life date.
- **Verify:** `make sprint T="tests/core/test_report.py" F="snowflakekit/core/report.py"`.

### S1.03 SnowflakeConfig validation and derived properties — Sonnet
- **Goal:** `SnowflakeConfig._validate`, `lifetime`, `end_of_life`.
- **Owned files:** `snowflakekit/core/config.py`, `tests/core/test_config.py`.
- **Depends on:** C.5, S0.02.
- **Acceptance:** `ConfigError(field=...)` for: `node_id`/`worker_id` < 0 or > max; `clock_backwards` not in the policy set; `max_backwards_ms < 0`; `clock` not in the kinds; `epoch_ms < 0`; `epoch_ms > now` ("epoch is in the future"); time bits already exhausted (`epoch_ms + 2**time_bits * time_unit_ms <= now`); bools passed as ints. Layout errors from S1.01 propagate unchanged. Warns `SnowflakeLayoutWarning` when remaining lifetime < 1 year. `dataclasses.replace(cfg, worker_id=3)` re-validates. Tests cover every rule plus defaults (`SnowflakeConfig()` valid, 63 bits). Port the 0.1.x rule "sequence_bits >= 1".
- **Verify:** `make sprint T="tests/core/test_config.py" F="snowflakekit/core/config.py"`.

### S1.04 Presets and golden vectors — Sonnet (golden vectors re-checked in S5.05)
- **Goal:** implement the 9 preset functions of C.6.
- **Owned files:** `snowflakekit/presets.py`, `tests/test_presets.py`, `tests/golden_vectors.json`.
- **Depends on:** C.6, S0.02.
- **Acceptance:** exact table (time/unit/node/worker/seq/order/signed/default epoch):

  | Preset | time | unit ms | node | worker | seq | order | signed | default epoch_ms |
  |---|---|---|---|---|---|---|---|---|
  | twitter | 41 | 1 | 5 | 5 | 12 | t,n,w,s | True | 1288834974657 |
  | sonyflake | 39 | 10 | 16 | 0 | 8 | t,s,n | True | 1735689600000 |
  | discord | 42 | 1 | 5 | 5 | 12 | t,n,w,s | False | 1420070400000 |
  | instagram | 41 | 1 | 13 | 0 | 10 | t,n,s | False | required |
  | mastodon | 48 | 1 | 0 | 0 | 16 | t,s | False | 0 |
  | js_safe | 41 | 1 | 0 | 4 | 8 | t,w,s | True | DEFAULT_EPOCH_MS |
  | bits32 | 21 | 1000 | 0 | 3 | 8 | t,w,s | True | required |
  | bits48 | 31 | 1000 | 3 | 3 | 11 | t,n,w,s | True | DEFAULT_EPOCH_MS |
  | bits96 | 48 | 1 | 16 | 16 | 16 | t,n,w,s | False | DEFAULT_EPOCH_MS |

  Each preset gets a docstring with its lifespan and IDs/s. `tests/golden_vectors.json` stores one or more `{preset, epoch_ms?, id, timestamp_ms, node_id, worker_id, sequence}` per preset. It must include the Discord docs vector (175928847299117063 → 1462015105796, node 1, worker 0, seq 7). The test checks both `parse` and `compose`/`pack` against the stored values; this is the format stability promise. Tests that need `SnowflakeConfig` validation must not rely on S1.03 (it lands in parallel).
- **Verify:** `make sprint T="tests/test_presets.py" F="snowflakekit/presets.py"`.

### S1.05 from_env / from_mapping — Sonnet
- **Goal:** `core/sources.py:from_env` and `core/sources.py:from_mapping`.
- **Owned files:** `snowflakekit/core/sources.py`, `tests/core/test_sources.py`.
- **Depends on:** C.5, C.6 (`get_preset`), S0.02.
- **Acceptance:** env vars `{prefix}` + `PRESET, EPOCH_MS, TIME_UNIT_MS, TIME_BITS, NODE_BITS, WORKER_BITS, SEQUENCE_BITS, NODE_ID, WORKER_ID, SIGNED, ORDER` (comma list), `CLOCK_BACKWARDS, MAX_BACKWARDS_MS, CLOCK`. Preset first, then `dataclasses.replace` with the env values, then the `**overrides`. A bad int or bool raises `ConfigError(field=<VAR NAME>)`. Bools accept `1/0/true/false/yes/no/on/off` (any case). Unknown `{prefix}*` vars are ignored. `environ=None` → `os.environ`. `from_mapping` accepts a Mapping (unknown keys → `ConfigError` naming them) or any object (reads only known attribute names plus `preset`; skips attributes that are None). Preset tests monkeypatch `snowflakekit.presets.get_preset`; real presets are covered in S1.11.
- **Verify:** `make sprint T="tests/core/test_sources.py" F="snowflakekit/core/sources.py"`.

### S1.06 Encodings — Sonnet (reviewed in S5.05)
- **Goal:** `snowflakekit.encoding` with all six codecs.
- **Owned files:** `snowflakekit/encoding.py`, `tests/test_encoding.py`.
- **Depends on:** C.2 only.
- **Contract:**
  ```python
  class Codec:
      def __init__(self, name: str, alphabet: str, *, case_insensitive: bool = False,
                   aliases: Mapping[str, str] | None = None) -> None
      name: str; alphabet: str; sortable: bool       # sortable = alphabet is in ASCII order
      def width_for(self, bits: int) -> int           # chars needed for 2**bits - 1
      def encode(self, value: int, width: int | Literal["auto"] | None = None, *, bits: int = 64) -> str
      def decode(self, text: str) -> int
  BASE62 ("0-9A-Za-z"), BASE58 (Bitcoin), BASE36 ("0-9a-z", case-insensitive),
  BASE32 (Crockford "0123456789ABCDEFGHJKMNPQRSTVWXYZ", case-insensitive, aliases I/L→1, O→0),
  HEX ("0-9a-f", case-insensitive), DECIMAL
  CODECS: Mapping[str, Codec]   # "base62","base58","base36","base32","hex","decimal"
  def get_codec(name: str) -> Codec
  ```
- **Acceptance:** widths for 64 bits: base62 11, base58 11, base36 13, base32 13, hex 16, decimal 20 (19 for 63 bits). Negative values, non-int values and values that do not fit `width` raise `ValueError`. `decode` raises `DecodeError` naming the bad char and its 0-based position, and on empty input. Property: round trip for 0..2^128; for every codec, in fixed width, `sorted(encode(x)) == [encode(y) for y in sorted(x)]`. 0.1.x compatibility: `BASE62.encode(x)` (no width) equals the old `encode_base62` output; copy the old algorithm into the test as a reference.
- **Verify:** `make sprint T="tests/test_encoding.py" F="snowflakekit/encoding.py"`.

### S1.07 Info: parse(), compose(), as_dict — Sonnet
- **Goal:** the top-level `snowflakekit.parse` and `compose`.
- **Owned files:** `snowflakekit/core/info.py`, `tests/core/test_info.py`.
- **Depends on:** C.7, S0.02.
- **Acceptance:** `parse(value, preset=..., config=...)`: exactly one of `preset`/`config` is required, otherwise `TypeError` ("layout cannot be detected from an integer; pass preset= or config="). A str value must be decimal digits, else `DecodeError`. Negative values or values ≥ 2**total_bits raise `DecodeError`. `compose` returns the smallest ID at `timestamp_ms` (floored to the unit). It raises `ConfigError` if the time is before the epoch or beyond `max_unit`, and when ids are out of range. Property: `parse(compose(t, n, w, s)).timestamp_ms == floor(t)` and fields round-trip. `as_dict` keys are fixed and JSON-serialisable. Preset path tested with a monkeypatched `get_preset`.
- **Verify:** `make sprint T="tests/core/test_info.py" F="snowflakekit/core/info.py"`.

### S1.08 Sequencer state machine and clock policies — **Opus** (reviewed in S5.01)
- **Goal:** the pure, lock-free state machine all generator paths share.
- **Owned files:** `snowflakekit/runtime/sequencer.py`, `tests/runtime/test_sequencer.py`.
- **Depends on:** C.9, C.2.
- **Acceptance (`step`):**
  - `elapsed = now_ms - epoch_ms`. If `elapsed < 0` and `last_unit == -1` → `EpochInFutureError`. If `elapsed < 0` after IDs were issued, treat it as backwards.
  - `now_unit = elapsed // time_unit_ms`; `now_unit > max_unit` → `TimeExhaustedError("Time bits exhausted: ...")`.
  - `now_unit > last_unit` → new unit, sequence 0, `Issue`.
  - Same unit, `sequence < max_sequence` → sequence+1, `Issue`.
  - Same unit, exhausted: `wait`/`raise` → `Wait(seconds to next unit boundary, "sequence")`. `logical` → borrow: `last_unit+1`, sequence 0, as long as the lead `(last_unit+1)*unit_ms - elapsed <= max_backwards_ms`. Otherwise `Wait(lead - max_backwards_ms, "lead")`. Borrowing past `max_unit` → `TimeExhaustedError`.
  - Backwards (`now_unit < last_unit`), `behind_ms = last_unit*unit_ms - elapsed`: `raise` → `ClockMovedBackwardsError`. `wait` → `Wait(behind_ms/1000, "backwards")` if `behind_ms <= max_backwards_ms`, else raise. `logical` → continue in `last_unit` (sequence+1, borrowing on overflow) with `Issue.backwards_ms = behind_ms` if `behind_ms <= max_backwards_ms`, else raise.
  - State is mutated only when an `Issue` is returned; after any raise or `Wait`, state is unchanged.
  - `step_batch` returns up to `n` `(unit, sequence)` pairs without waiting, plus a `Wait` if it stopped early. Concatenated batches are strictly increasing.
  - `apply_floor(state, unit, cfg)`: if `unit >= state.last_unit`, set `last_unit = unit` and `sequence = max_sequence`, so the next ID is in a later unit.
- **Tests:** a table-driven test per branch; property (hypothesis: random clock sequences incl. backwards jumps, random policies, small sequence bits): the issued `(unit, seq)` pairs are strictly increasing and unique, and no `Issue` is ever more than `max_backwards_ms` ahead of the clock.
- **Verify:** `make sprint T="tests/runtime/test_sequencer.py" F="snowflakekit/runtime/sequencer.py"`.

### S1.09 MonotonicClock and make_clock — Sonnet
- **Goal:** the optional NTP-step-proof clock.
- **Owned files:** `snowflakekit/runtime/clock.py`, `tests/runtime/test_clock.py`.
- **Depends on:** C.8.
- **Acceptance:** `MonotonicClock` anchors `base.now_ms()` and `base.monotonic()` at construction, then returns `anchor_ms + int((monotonic - anchor_mono) * 1000)`. It never goes backwards even if the base wall clock does (tested with FakeClock `set_ms` backwards). `make_clock("monotonic")` works and an unknown kind raises `ConfigError`. Docstring states the drift caveat (no protection across restarts).
- **Verify:** `make sprint T="tests/runtime/test_clock.py" F="snowflakekit/runtime/clock.py"`.

### S1.10 MemoryRegistry and provider conformance suite — **Opus** (reviewed in S5.02)
- **Goal:** the reference in-memory lease provider and a reusable conformance checker for every provider.
- **Owned files:** `snowflakekit/testing/` (keep FakeClock unchanged), `tests/testing/test_testing.py`.
- **Depends on:** C.8, C.11.
- **Contract:**
  ```python
  class MemoryRegistry:
      def __init__(self, clock: Clock) -> None
      def provider(self, *, ttl_s: float = 30.0, target: SlotTarget = "combined", fail_renew: bool = False) -> MemoryProvider
      def expire(self, lease: Lease) -> None          # force expiry of that slot
      def holder(self, slot: int) -> object | None     # owner token, for assertions
  class MemoryProvider:                                # implements WorkerIdProvider; thread-safe
      fail_renew: bool                                 # when True, renew raises ProviderError (simulates outage)
  def provider_conformance(make_provider: Callable[[], WorkerIdProvider], *, config: SnowflakeConfig,
                           force_expire: Callable[[Lease], None], capacity: int) -> None
  async def aprovider_conformance(make_provider: Callable[[], AsyncWorkerIdProvider], *, config: SnowflakeConfig,
                                  force_expire: Callable[[Lease], None] | Callable[[Lease], Awaitable[None]], capacity: int) -> None
  ```
- **Acceptance:** the conformance checks are the provider contract in §C.11: distinct IDs for `capacity` acquirers; the next one raises `NoWorkerIdAvailableError`; renew extends the lease; after `force_expire` and a takeover, the old lease's renew raises `LeaseLostError` and its release does not free the new owner's slot; the takeover's `last_timestamp_ms` ≥ the value the previous holder stored; release frees the slot; release is idempotent; IDs are within range; `expires_at` ≤ monotonic-before + ttl. `MemoryProvider` passes it. Tests also show the checker fails on a deliberately broken provider (e.g. one that hands out duplicates).
- **Verify:** `make sprint T="tests/testing/test_testing.py" F="snowflakekit/testing/"`.

### S1.11 Batch 1 integration — Sonnet (runs alone after S1.01–S1.10 merge)
- **Owned files:** `snowflakekit/__init__.py`, `CHANGELOG.md` (Unreleased section only), `tests/test_integration_b1.py`; minimal fixes in any Batch 1 file, each listed in the hand-off.
- **Acceptance:** every preset constructs under the real validation and passes its golden vectors; `from_env(environ={"SNOWFLAKEKIT_PRESET": "discord", "SNOWFLAKEKIT_WORKER_ID": "3"})` works; `parse(id, preset="discord")` works; `SnowflakeConfig().describe()` matches the S1.02 numbers; CHANGELOG Unreleased lists the Batch 1 additions. `make test` + `make lint` green.
- **Verify:** `make test && make lint`.

---

## F. Batch 2 — Generator and core providers (9 parallel, then S2.10)

### S2.01 Generator (sync + async, one lock, batch) — **Opus** (reviewed in S5.01)
- **Goal:** `SnowflakeGenerator` over `runtime/sequencer.py`, with exactly one `threading.Lock`.
- **Owned files:** `snowflakekit/runtime/generator.py`, `tests/runtime/test_generator.py`, `tests/runtime/test_generator_concurrency.py`.
- **Depends on:** C.9 + S1.08, C.12 (`make_lease_holder`, `StaticLeaseManager`), C.13, `runtime/fork.py:register` (no-op until S2.02), C.10.
- **Design rules:**
  - One `threading.Lock` guards `SequencerState`, current ids, the lease generation and the stats counters. No `asyncio.Lock`. Never hold the lock across `await`, sleep or I/O.
  - Loop: `lease = holder.peek()`; if None → outside the lock call `holder.ensure()` (sync) or `await holder.aensure()` (async; for a sync provider use `asyncio.to_thread(holder.ensure)`), then retry. Under the lock: if `holder.generation` changed, switch node/worker ids and `apply_floor` with the lease's `last_timestamp_ms` converted to units; then `step`; on `Issue`, pack with precomputed shifts, update stats, call `holder.note_issued(timestamp_ms)`. On `Wait`, release the lock, then `clock.sleep` / `await clock.asleep`, and retry.
  - `on_clock_skew(behind_ms)` is called outside the lock for every backwards `Wait` or a logical `Issue` with `backwards_ms > 0`. Exceptions from the callback propagate.
  - `next_ids(n)`: `n >= 1` (else `ValueError`); uses `step_batch`; one lock acquisition per run of the batch.
  - Sync `next_id()` with an async-only provider raises `TypeError` ("use anext_id()/astart()").
  - Fork: calls `fork.register(self)` (from `runtime/fork.py`) in `__init__`. `_after_fork_in_child` replaces the lock and sets `_forked`. For a static holder, the next call raises `ForkedGeneratorError` ("create a new generator with a new worker ID in the child"). Otherwise it calls `holder.after_fork_in_child()` and continues.
  - `close()` is idempotent; IDs after close raise `RuntimeError`. Context managers call start/close.
- **Acceptance (tests):** default generator works (fixes the 0.1.1 crash); IDs strictly increasing; `FakeClock` sequence exhaustion → `sleeps` recorded and IDs continue in the next unit; overflow raises `TimeExhaustedError` matching "Time bits exhausted"; epoch in the future raises `EpochInFutureError` matching "before the configured epoch"; a failed call leaves the generator usable and the lock free (ported 0.1.x tests). Also port: 32-bit (`bits32`-like hand config) unique IDs, 48-bit and 64-bit concurrent uniqueness via `asyncio.gather`. Concurrency (`slow`): 8 threads × 50k IDs, all unique and increasing per thread; mixed 4 threads + 200 asyncio tasks; `next_ids(10_000)` unique and increasing. `stats()` counters. `parse` round-trip.
- **Verify:** `make sprint T="tests/runtime/test_generator.py tests/runtime/test_generator_concurrency.py" F="snowflakekit/runtime/generator.py"`.

#### Notes from Batch 1
- (a) The sequencer added `SequencerState.high_water_ms` and a pure helper `skew_ms(state, now_ms, cfg)`. Call `skew_ms` under the lock before `step_batch`. If the policy is `logical`, pairs were issued and the result is > 0, call `on_clock_skew` with it. `Wait.seconds` is in seconds. `step_batch` restores state if it raises. `apply_floor` only moves state forward. If the previous lease holder's `last_timestamp_ms` is ahead of the clock: `wait` sleeps (or raises past `max_backwards_ms`), `raise` raises `ClockMovedBackwardsError`, and `logical` borrows within the limit.
- (b) An expired layout constructs with a warning. `next_id` must raise `TimeExhaustedError`, with a message that includes "Time bits exhausted". An epoch in the future raises `EpochInFutureError`, with a message that includes "before the configured epoch".
- (c) Provider sprints plug into the conformance suite like this: `provider_conformance(lambda: Provider(<same backend>), config=cfg, force_expire=fn, capacity=N, clock=clk)`, or `await aprovider_conformance(...)`. The backend must start empty with exactly `capacity` slots. After `force_expire(lease)`, another acquirer must be able to take the slot. `MemoryRegistry.holder(slot, target=...)` keeps targets separate.
- (d) `ConfigError.field` values from layout validation: `"<kind>_bits"`, `"segments"`, `"signed"`, `"time_unit_ms"`, `"order"`.

### S2.02 Fork registry — **Opus** (reviewed in S5.01)
- **Goal:** `runtime/fork.py:register` and the at-fork hook.
- **Owned files:** `snowflakekit/runtime/fork.py`, `tests/runtime/test_fork_registry.py`.
- **Depends on:** C.13.
- **Acceptance:** a module-level `weakref.WeakSet` plus a lock. On import, `os.register_at_fork(after_in_child=_run_child_hooks)` runs only if `hasattr(os, "register_at_fork")`. The child hook replaces the registry lock first (it may have been held at fork time), then calls each live object's `_after_fork_in_child()`. One failing hook does not stop the others; its error is reported with `warnings.warn(RuntimeWarning)`. Objects are not kept alive by the registry. Tests (`posix`): a real `os.fork()` with a pipe shows the hook ran in the child and not in the parent; a garbage-collected object is not called; a `multiprocessing` spawn context does not run the hooks.
- **Verify:** `make sprint T="tests/runtime/test_fork_registry.py" F="snowflakekit/runtime/fork.py"`.

### S2.03 LeaseManager: heartbeat and self-fencing — **Opus** (reviewed in S5.02)
- **Goal:** the provider-agnostic lease engine.
- **Owned files:** `snowflakekit/runtime/lease.py` (keep `StaticLeaseManager`, `make_lease_holder` signatures), `tests/runtime/test_lease_manager.py`.
- **Depends on:** C.11, C.12, S1.10 (`MemoryRegistry`, `FakeClock`).
- **Acceptance:**
  - `peek()`: no I/O; returns the lease if `expires_at is None` or `clock.monotonic() < expires_at - ttl_s/5`, else None.
  - `ensure()`: serialised by an internal lock (one acquirer at a time; other threads wait and reuse the result). With no lease → `acquire`. In the fence window → try one `renew`. `LeaseLostError` → drop the lease and `acquire` a new one (generation+1). `ProviderError` while past the deadline → raise `LeaseExpiredError` from it. Never returns a lease that `peek()` would reject.
  - `tick()` (heartbeat step): if `now >= last_renew + ttl_s/3`, renew with the noted last timestamp. On failure, count it, call `on_renew_failure`, and keep the old lease (fencing will stop IDs at its deadline). On `LeaseLostError`, drop the lease immediately.
  - The heartbeat is a daemon thread for sync providers (loop: `tick()`, then `Event.wait(ttl_s/3)`) and an asyncio task created in `aensure()` for async providers. It is started on the first successful acquire and never started when `heartbeat=False`.
  - `close()`/`aclose()`: stop the heartbeat, `release(lease, last_ts)`, idempotent; registered with `atexit` through a weakref.
  - `after_fork_in_child()`: drop the lease **without** releasing it (the parent still owns it), reset the locks, and forget the heartbeat thread/task.
  - Tests (FakeClock, `heartbeat=False`, calling `tick()` by hand): renew failing → `peek()` turns None before `expires_at`; `ensure()` then raises `LeaseExpiredError`; recovery after the outage; lost lease → new acquire with generation+1 and `last_timestamp_ms` carried over; async provider path via an async wrapper around `MemoryProvider`; one real-thread heartbeat smoke test (`slow`).
- **Verify:** `make sprint T="tests/runtime/test_lease_manager.py" F="snowflakekit/runtime/lease.py"`.

### S2.04 Env and hostname-hash providers — Sonnet
- **Owned files:** `snowflakekit/providers/env.py`, `snowflakekit/providers/hostname.py`, `tests/providers/test_env.py`, `tests/providers/test_hostname.py`.
- **Depends on:** C.11.
- **Acceptance:** `EnvProvider(worker_var="SNOWFLAKEKIT_WORKER_ID", node_var: str | None = "SNOWFLAKEKIT_NODE_ID", *, environ: Mapping[str, str] | None = None)`. It returns a non-expiring lease; a missing worker var → `ProviderError`; a missing node var → `config.node_id`; non-int or out-of-range values → `ConfigError` naming the variable. `HostnameHashProvider(*, target="combined", hostname: str | None = None)`: `blake2b(hostname)` mod `slot_capacity`, then `split_slot`. It emits `InsecureWorkerIdWarning` on acquire, and the docstring has the collision math (10 bits, 40 pods ≈ 53%). Both are non-expiring; renew/release are no-ops. `as_provider` already classifies both as static (owner decision 4, done in S0.02), so a forked child raises `ForkedGeneratorError` instead of re-reading the parent's ID; keep the class names, since `providers/base.py` matches on them.
- **Verify:** `make sprint T="tests/providers/test_env.py tests/providers/test_hostname.py" F="snowflakekit/providers/env.py snowflakekit/providers/hostname.py"`.

### S2.05 Kubernetes StatefulSet ordinal provider — Sonnet
- **Owned files:** `snowflakekit/providers/k8s.py`, `tests/providers/test_k8s.py`.
- **Depends on:** C.11.
- **Acceptance:** `K8sOrdinalProvider(*, target: SlotTarget = "worker", offset: int = 0, index_var: str = "POD_INDEX", environ: Mapping[str, str] | None = None)`. Lookup order: `index_var` (set from the `apps.kubernetes.io/pod-index` label via the downward API), then a trailing `-(\d+)$` of `POD_NAME`, then of `HOSTNAME`. Slot = ordinal + offset. Ordinal over capacity → `ConfigError` with the capacity; nothing found → `ProviderError` that explains the downward-API snippet. The docstring includes the YAML snippet and the warning that Deployments are not unique. Non-expiring.
- **Verify:** `make sprint T="tests/providers/test_k8s.py" F="snowflakekit/providers/k8s.py"`.

### S2.06 Private-IP provider — Sonnet
- **Owned files:** `snowflakekit/providers/ip.py`, `tests/providers/test_ip.py`.
- **Depends on:** C.11.
- **Acceptance:** `PrivateIPProvider(*, target: SlotTarget = "node", ip: str | None = None)`. Address discovery: a UDP `connect()` to `10.255.255.255:1` (no packet sent) to read the outbound address, then `getaddrinfo(gethostname())`. The first IPv4 with `is_private and not is_loopback` is used. Slot = `int(ip) & (capacity - 1)` (capacity must be a power of two; it always is). No private address → `ProviderError`. Tests inject `ip=` and monkeypatch `socket`. The docstring explains uniqueness (unique only within a /24 for 8 bits, a /16 for 16 bits).
- **Verify:** `make sprint T="tests/providers/test_ip.py" F="snowflakekit/providers/ip.py"`.

### S2.07 Per-host slot provider (flock) — **Opus** (reviewed in S5.02)
- **Owned files:** `snowflakekit/providers/slots.py`, `tests/providers/test_slots.py`.
- **Depends on:** C.11, S1.10 (conformance).
- **Acceptance:** `SlotProvider(directory: str | os.PathLike[str] | None = None, *, namespace: str = "default", target: SlotTarget = "worker", max_slots: int | None = None)`. The default directory is `$XDG_RUNTIME_DIR/snowflakekit`, else `<tempdir>/snowflakekit-<uid>`, created with mode 0700. Slot n uses `<dir>/<namespace>-<n>.lock`, opened `O_RDWR|O_CREAT`, 0600, with `flock(LOCK_EX|LOCK_NB)`; the first free n wins, and the fd is kept open in the lease token. The file holds the last timestamp (ASCII int), read on acquire. `release` writes `max(stored, given)`, then `LOCK_UN` and closes; idempotent. Leases do not expire (`expires_at=None`), because the kernel frees the lock when the process dies. **Fork rule:** a child must never `LOCK_UN` an inherited fd (that would drop the parent's lock); in the child, `release` only closes the fd. Windows → `ProviderError("SlotProvider needs POSIX fcntl")` at construction. Tests (`posix`): 4 subprocesses get 4 different slots; killing one (SIGKILL) frees its slot; a forked child acquires a different slot from the parent; conformance with a capacity of 4 (`force_expire` closes the holder's fd).
- **Verify:** `make sprint T="tests/providers/test_slots.py" F="snowflakekit/providers/slots.py"`.

### S2.08 SQL lease engine + SQLite dialect — **Opus** (reviewed in S5.03)
- **Owned files:** `snowflakekit/providers/sql.py`, `tests/providers/test_sql_sqlite.py`.
- **Depends on:** C.11, S1.10.
- **Acceptance:**
  - Defines `SqlDialect` (a Protocol or frozen dataclass; this sprint decides, documents it in the module docstring, and S3.03/S3.04 implement it). It needs the parameter style, `create_table` DDL, and the claim/renew/release/read SQL or hook methods.
  - Table `<table>(namespace TEXT, slot INT, owner TEXT NULL, expires_at <db timestamp>, last_ts BIGINT, PRIMARY KEY(namespace, slot))`. **The DB clock decides expiry** (`now()`/`CURRENT_TIMESTAMP`); the local `expires_at` follows rule 2 of §C.11.
  - `SqlLeaseProvider(connect: Callable[[], DBAPIConnection], *, dialect: SqlDialect = SQLITE, table: str = "snowflakekit_workers", namespace: str = "default", ttl_s: float = 30.0, target: SlotTarget = "combined", owner: str | None = None, create_table: bool = True, clock: Clock | None = None)`. The table name is validated against `^[A-Za-z_][A-Za-z0-9_]{0,62}$` (it is interpolated into SQL). The owner token defaults to `"<hostname>:<pid>:<uuid4>"`.
  - Claim is atomic under concurrency in two steps: (1) take over an expired row with a conditional `UPDATE ... WHERE namespace=? AND slot=? AND expires_at < now` and check `rowcount == 1`; (2) else insert the lowest slot number that has no row and retry on a unique violation. A few round trips, not one per slot: read the slots in use in one query first. Each operation runs in its own short transaction.
  - Tests: SQLite file DB in `tmp_path` with `connect=lambda: sqlite3.connect(path, isolation_level=None)`; conformance (`force_expire` sets `expires_at` in the past); 8 threads acquiring concurrently get distinct slots; SQL injection in `table` is rejected.
- **Verify:** `make sprint T="tests/providers/test_sql_sqlite.py" F="snowflakekit/providers/sql.py"`.

### S2.09 CompositeProvider — Sonnet
- **Owned files:** `snowflakekit/providers/composite.py`, `tests/providers/test_composite.py`.
- **Depends on:** C.11, S1.10.
- **Acceptance:** `CompositeProvider(*, node: WorkerIdProvider, worker: WorkerIdProvider)`, e.g. node from k8s or IP and worker from slots. Acquire node first, then worker (if the worker acquire fails, release the node lease). The combined lease has `node_id` from the node lease, `worker_id` from the worker lease, `expires_at`/`ttl_s` = the min of the non-None values, `last_timestamp_ms` = the max, and token = the pair. Renew renews both; `LeaseLostError` from either propagates. Release releases both, even if the first raises (re-raise the first error afterwards). Sync providers only (an async provider → `TypeError`). Tests use `MemoryRegistry` providers with `target="node"` and `"worker"`.
- **Verify:** `make sprint T="tests/providers/test_composite.py" F="snowflakekit/providers/composite.py"`.

### S2.10 Batch 2 integration — Sonnet (runs alone)
- **Owned files:** `snowflakekit/__init__.py`, `snowflakekit/providers/__init__.py`, `CHANGELOG.md` (Unreleased), `tests/test_integration_b2.py`; minimal fixes in any Batch 2 file, listed in the hand-off.
- **Acceptance:** `SnowflakeGenerator(worker_ids=...)` with each core provider (env, k8s via a fake environ, ip with `ip=`, hostname, slots, sqlite, composite) issues IDs carrying the provider's node/worker; providers are importable from `snowflakekit.providers`; `make test` passes 3 times in a row (flake check).
- **Verify:** `make test && make lint`.

---

## G. Batch 3 — End-to-end fencing and extras providers (7 parallel, then S3.08)

Default test runs need **no** infrastructure. Every extras provider has (1) unit tests with an
in-repo fake or fake library and (2) `@pytest.mark.integration` tests against the real service
from `compose.test.yml`, skipped when the URL env var is unset.

#### Notes from Batch 2 (S2.10)
- (a) Fork classification (decision 4): `EnvProvider`, `HostnameHashProvider`, `K8sOrdinalProvider`, `PrivateIPProvider` and a `CompositeProvider` with `is_static` are static, so a forked child raises `ForkedGeneratorError`. In S3.07 the `env`, `k8s`, `ip` and `hostname` strategies are therefore static after fork; only `slot` re-acquires.
- (b) `LeaseManager` is not registered with the fork registry itself: the generator registers, and its first call in the child runs `holder.after_fork_in_child()` lazily under the (replaced) generator lock. `tests/test_integration_b2.py` already covers a real fork with env/k8s/ip/composite providers and a fork while another thread holds the generator lock (static → `ForkedGeneratorError`; `SlotProvider` → new slot). S3.01 extends this and should not duplicate it.
- (c) `next_id()`/`anext_id()` return `snowflakekit.SnowflakeID` and `next_ids()`/`anext_ids()` return `list[SnowflakeID]` (a `NewType` over `int`; no wrapping at runtime). Keep these annotations when editing `generator.py`, and do not wrap IDs in `SnowflakeID(...)` on the hot path.

### S3.01 Generator ↔ LeaseManager ↔ fork, end to end — **Opus** (reviewed in S5.01 and S5.02)
- **Owned files:** `snowflakekit/runtime/generator.py`, `snowflakekit/runtime/lease.py`, `snowflakekit/runtime/fork.py`, `tests/runtime/test_failover.py`, `tests/runtime/test_fork_e2e.py`.
- **Depends on:** S2.01, S2.02, S2.03, S1.10.
- **Acceptance:**
  - Failover (FakeClock + MemoryRegistry, `heartbeat=False`, manual ticks): generator A holds slot k, its renew fails, and A raises `LeaseExpiredError` **before** the registry expires the slot. Generator B takes slot k and inherits A's last timestamp. Across a scripted timeline, the set of `(unit, node, worker)` issued by A and B never overlaps and every ID is unique.
  - The worker ID switch happens atomically under the generator lock (a test with 4 threads around a forced re-acquire).
  - `close()` releases the lease and stores the last timestamp; `with` and `async with` work; an async provider works through `anext_id()`.
  - Fork (`posix`): static generator (an int, and an `EnvProvider`) → the child raises `ForkedGeneratorError` and the parent keeps working; a generator with `SqlLeaseProvider` (SQLite file) or `SlotProvider` → the child gets a different worker ID, and the parent and child IDs (10k each) are disjoint; a fork while another thread holds the generator lock does not deadlock the child.
  - Fix any defects found in the three owned source files; list them in the hand-off.
- **Verify:** `make sprint T="tests/runtime/test_failover.py tests/runtime/test_fork_e2e.py tests/runtime/test_generator.py tests/runtime/test_lease_manager.py" F="snowflakekit/runtime/generator.py snowflakekit/runtime/lease.py snowflakekit/runtime/fork.py"`.

### S3.02 Redis provider (sync + async) — **Opus** (reviewed in S5.04)
- **Owned files:** `snowflakekit/providers/redis.py`, `tests/providers/test_redis.py`.
- **Depends on:** C.11, S1.10. Extra `[redis]` (`redis>=5`).
- **Acceptance:** `RedisProvider(client: redis.Redis, *, namespace="default", ttl_s=30.0, target="combined", clock=None)` and `AsyncRedisProvider(client: redis.asyncio.Redis, ...)` share the Lua scripts. Keys use one hash tag so the scripts also work on Redis Cluster: `{snowflakekit:<ns>}:w:<slot>` (value = owner token, PX ttl) and `{snowflakekit:<ns>}:last_ts` (hash). Acquire = one Lua script that tries `SET NX PX` from a random start slot and returns `[slot, last_ts]`, or nil when full. Renew = Lua compare-owner `PEXPIRE` + `HSET` max, returning 0 when not the owner → `LeaseLostError`. Release = Lua compare-owner `DEL` + `HSET` max. Connection errors → `ProviderError`. Default tests: `fakeredis` (Lua support) through the conformance suites, sync and async, with `force_expire` deleting the key. Integration: the same suites against `SNOWFLAKEKIT_TEST_REDIS_URL`, plus a real-TTL expiry test (`slow`, ttl 1 s).
- **Verify:** `make sprint T="tests/providers/test_redis.py" F="snowflakekit/providers/redis.py"`; integration: `make services-up && SNOWFLAKEKIT_TEST_REDIS_URL=redis://localhost:16379/0 uv run pytest -m integration tests/providers/test_redis.py`.

### S3.03 Postgres dialect — **Opus** (reviewed in S5.03)
- **Owned files:** `snowflakekit/providers/postgres.py`, `tests/providers/test_postgres.py`, `tests/fakes/recording_dbapi.py`.
- **Depends on:** S2.08 (`SqlDialect`, `SqlLeaseProvider`). Extra `[postgres]` (`psycopg>=3.1`).
- **Acceptance:** `POSTGRES: SqlDialect` (`timestamptz`, `now()`, `%s` params, `ON CONFLICT DO NOTHING` for the insert step) and `PostgresProvider(conninfo: str, **kw)`, a thin factory around `SqlLeaseProvider` with `psycopg.connect(conninfo, autocommit=True)`. Default tests: the SQL text is checked through a recording fake DB-API connection (statements, parameter order, no string-built values except the validated table name). Integration (`SNOWFLAKEKIT_TEST_POSTGRES_URL`): the conformance suite, and 16 threads with their own connections acquiring concurrently get distinct slots.
- **Verify:** `make sprint T="tests/providers/test_postgres.py" F="snowflakekit/providers/postgres.py"`.

### S3.04 MySQL dialect — **Opus** (reviewed in S5.03)
- **Owned files:** `snowflakekit/providers/mysql.py`, `tests/providers/test_mysql.py`.
- **Depends on:** S2.08. Extra `[mysql]` (`PyMySQL>=1.1`).
- **Acceptance:** `MYSQL: SqlDialect` (`DATETIME(6)`, `NOW(6)`, `%s` params, `INSERT IGNORE` for the insert step with an affected-rows check; InnoDB; no `RETURNING`, so read `last_ts` in the same transaction with `SELECT ... FOR UPDATE`) and `MySQLProvider(*, host, user, password, database, port=3306, **kw)` with autocommit off per operation. Default tests: SQL shape through `tests/fakes/recording_dbapi.py` (owned by S3.03; S3.08 removed the temporary MySQL copy). Integration (`SNOWFLAKEKIT_TEST_MYSQL_URL`): conformance + concurrent acquire.
- **Verify:** `make sprint T="tests/providers/test_mysql.py" F="snowflakekit/providers/mysql.py"`.

### S3.05 ZooKeeper provider — **Opus** (reviewed in S5.04)
- **Owned files:** `snowflakekit/providers/zookeeper.py`, `tests/providers/test_zookeeper.py`, `tests/fakes/fake_kazoo.py`.
- **Depends on:** C.11, S1.10. Extra `[zookeeper]` (`kazoo>=2.11`).
- **Design:** the session is the lease. `ZooKeeperProvider(client: KazooClient, *, root="/snowflakekit", namespace="default", target="combined", clock=None)`. Acquire: `ensure_path`, then from a random start slot `create(f"{root}/{ns}/workers/{slot}", owner_token, ephemeral=True)`; `NodeExistsError` → next slot. Last timestamp: the persistent znode `{root}/{ns}/last_ts/{slot}`, updated with a versioned `set` (compare-and-set, retry on `BadVersionError`, keep the max). `ttl_s` = the client's negotiated session timeout; `expires_at` = monotonic-before + `ttl_s`. Renew: check that the node exists with `stat.ephemeralOwner == client.client_id[0]` (else `LeaseLostError`) and write last_ts. A connection-state listener marks `SUSPENDED` (renew raises `ProviderError`, so fencing stops IDs at the deadline) and `LOST` (renew raises `LeaseLostError`). Release: delete the node if we own it, then write last_ts. (Ephemeral *sequential* nodes are not used: their numbers grow without bound and cannot map to a fixed slot range.)
- **Acceptance:** `fake_kazoo.FakeKazooClient` covers the used subset (create ephemeral, exists/stat with `ephemeralOwner`, get/set with version, delete, ensure_path, client_id, add_listener, `expire_session()` helper) and raises the real `kazoo.exceptions`. Conformance passes on the fake (`force_expire` = `expire_session()` for that client). Suspended/lost state tests. Integration (`SNOWFLAKEKIT_TEST_ZK_HOSTS`): conformance with a real `KazooClient`.
- **Verify:** `make sprint T="tests/providers/test_zookeeper.py" F="snowflakekit/providers/zookeeper.py"`.

### S3.06 etcd provider — **Opus** (reviewed in S5.04)
- **Owned files:** `snowflakekit/providers/etcd.py`, `tests/providers/test_etcd.py`, `tests/fakes/fake_etcd3gw.py`.
- **Depends on:** C.11, S1.10. Extra `[etcd]` (`etcd3gw`).
- **Design:** `EtcdProvider(client: etcd3gw.Etcd3Client, *, prefix="/snowflakekit", namespace="default", ttl_s=30, target="combined", clock=None)`. Acquire: `lease = client.lease(ttl)`; from a random start slot, a transaction comparing `create_revision == 0` on `{prefix}/{ns}/workers/{slot}` with success = put the owner token under the lease; read `{prefix}/{ns}/last_ts/{slot}` (no lease). Renew: `lease.refresh()`; TTL ≤ 0 or a missing/foreign key → `LeaseLostError`; put last_ts as max. Release: put last_ts, `lease.revoke()`. HTTP errors → `ProviderError`.
- **Acceptance:** `FakeEtcd3Client` covers the used subset with FakeClock-driven lease expiry. Conformance on the fake. Integration (`SNOWFLAKEKIT_TEST_ETCD_URL`): conformance against real etcd.
- **Verify:** `make sprint T="tests/providers/test_etcd.py" F="snowflakekit/providers/etcd.py"`.

### S3.07 `[settings]` extra (pydantic-settings) — Sonnet
- **Owned files:** `snowflakekit/settings.py`, `tests/test_settings.py`.
- **Depends on:** C.5, S1.05 (`from_mapping`), C.11, the core providers from Batch 2.
- **Acceptance:** `SnowflakeOptions(BaseModel)` (frozen, `extra="forbid"`) with fields `preset, epoch_ms, time_unit_ms, time_bits, node_bits, worker_bits, sequence_bits, node_id, worker_id, signed, order, clock_backwards, max_backwards_ms, clock`, plus `worker_id_strategy: Literal["static","env","k8s","ip","slot","hostname"] = "static"` and `slot_dir: str | None`. It has **no** validation rules of its own: a `model_validator(mode="after")` calls `to_config()`, so the core `ConfigError` (a `ValueError`) surfaces as a pydantic `ValidationError`. `to_config()` uses `SnowflakeConfig.from_mapping(model_dump(exclude_none=True, exclude={strategy fields}))`; `build_generator()` wires the strategy's provider. `class SnowflakeSettings(BaseSettings, SnowflakeOptions)` with `env_prefix="SNOWFLAKEKIT_"`, `extra="ignore"`, frozen. Tests (`pytest.importorskip("pydantic_settings")`): env vars, init kwargs, `.env` file, nested `APP_SNOWFLAKE__WORKER_ID=3` with `env_nested_delimiter="__"`, an invalid combination → `ValidationError` naming the field, each strategy builds a generator, and with `sys.modules` patched to hide pydantic, the import raises `MissingExtraError` with the pip hint.
- **Verify:** `make sprint T="tests/test_settings.py" F="snowflakekit/settings.py"`.

### S3.08 Batch 3 integration — Sonnet (runs alone)
- **Owned files:** `snowflakekit/__init__.py`, `snowflakekit/providers/__init__.py`, `CHANGELOG.md` (Unreleased), `tests/test_integration_b3.py`; minimal fixes in any Batch 3 file, listed in the hand-off.
- **Acceptance:** importing `snowflakekit` does not import redis/psycopg/pymysql/kazoo/etcd3gw/pydantic (assert via `sys.modules` in a subprocess); each extras provider without its package raises `MissingExtraError`; a generator runs with each extras provider through its fake; the owner's `make test-integration` run against `compose.test.yml` is green.
- **Verify:** `make test && make lint`, then the owner runs `make services-up && make test-integration`.

#### Notes from Batch 3 (S3.08), for the Batch 5 reviewers
- (a) Redis (S5.04): the acquire script builds slot keys inside Lua from the hash-tagged prefix
  instead of declaring them in `KEYS`. Cluster-safe through the shared `{snowflakekit:<ns>}`
  hash tag, but the keys are not declared. When the table is nearly full it loops over every
  slot in one script call.
- (b) ZooKeeper (S5.04): `renew` checks `ephemeralOwner` against the session that acquired the
  slot (stored in the token). `lease_fenced` stops IDs on `SUSPENDED` and after `LOST`; a session
  timeout above 40 s warns with `InsecureWorkerIdWarning`.
- (c) MySQL (S5.03): the dialect uses `UTC_TIMESTAMP(6)`, not `NOW(6)`, so expiry does not
  depend on the session `time_zone`.
- (d) etcd (S5.04): the etcd lease TTL is `ceil(ttl_s)` (min 1); the local deadline uses `ttl_s`.
- (e) `SqlLeaseProvider` replaces its table-creation lock in a forked child (fork registry).
- (f) **Known limit (document in S4.05):** safety assumes the backend never frees a slot before
  the holder's local deadline. A backend that frees it early while the holder is still issuing
  (Redis failover to a replica that missed the `SET`, a manual key/row delete, an operator
  revoking the etcd lease, a ZK session closed from another client) can cause duplicate IDs
  until the holder's next renew fails.

---

## H. Batch 4 — CLI, integrations, docs, CI, release plumbing (12 parallel)

No integration sprint is needed: owned files are disjoint and none touch `__init__.py`.
The core ID type is `snowflakekit.SnowflakeID` (`NewType("SnowflakeID", int)`, S2.10). Every
Batch 4 sprint uses that name for the plain int ID; the pydantic JSON-safe type is
`SnowflakeIDStr` (S4.02). Do not add another `SnowflakeId`/`SnowflakeID` type.

**Batch 4 integration checklist (owner).** S4.10 and S4.11 do not own `pyproject.toml`, so
the owner does these steps; owned files stay disjoint.
- Before the batch starts: **done in Batch 2.** `pyproject.toml` already has
  `django = ["django>=5.2"]` and `tortoise = ["tortoise-orm>=1.0"]` (in `all`), the mypy
  overrides for `django.*`/`tortoise.*`, and `uv.lock` is updated (Django 6.1, Tortoise 1.1).
- After merging S4.01–S4.12:
  1. `make install`, `make test`, `make lint` green; `tests/integrations/test_django.py` and
     `tests/integrations/test_tortoise.py` run (not skip).
  2. `uv run pytest tests/test_docs_examples.py` green (covers `docs/dependency-injection.md`).
  3. CI (S4.07) installs every extra in the default test job, including `django` and `tortoise`.
  4. Export `AsyncPostgresProvider` lazily from `snowflakekit/providers/__init__.py` (S4.12 does
     not own it) and add a CHANGELOG line. The `[asyncpg]` extra (in `all`) and the `asyncpg.*`
     mypy override are done in Batch 3.

### S4.01 CLI — Sonnet
- **Owned files:** `snowflakekit/cli.py`, `snowflakekit/__main__.py`, `tests/test_cli.py`.
- **Acceptance:** argparse; `main(argv: Sequence[str] | None = None) -> int`. Subcommands: `inspect ID... (--preset P | --time-bits.. --epoch-ms..) [--json]`; `generate -n N [--preset] [--worker-id] [--node-id] [--encoding base62|...] [--json]`; `encode VALUE --codec NAME [--width N|auto]`; `decode TEXT --codec NAME`; `layout (--preset | bits) [--json]` printing `LayoutReport`. `inspect` without a layout fails with exit 2 and the "cannot detect layout" message. Exit codes: 0 ok, 1 value error (message on stderr), 2 usage. Tests via `main([...])` and `capsys`; one subprocess test of `python -m snowflakekit`.
- **Verify:** `make sprint T="tests/test_cli.py" F="snowflakekit/cli.py snowflakekit/__main__.py"`.

### S4.02 integrations.pydantic + FastAPI example — Sonnet
- **Owned files:** `snowflakekit/integrations/pydantic.py`, `examples/fastapi_app.py`, `tests/integrations/test_pydantic.py`.
- **Acceptance:** `SnowflakeIDStr = Annotated[int, ...]` (the JSON-safe type for JS clients: an int in Python that serialises to a string in JSON; the name differs on purpose from the core `snowflakekit.SnowflakeID` NewType, which stays a plain int) accepts an int or a decimal string; rejects bool, float, negatives and non-digit strings; serialises as `str` in JSON mode and as `int` in python mode; the JSON schema is `string` with `pattern ^[0-9]+$`. The example creates the generator in the FastAPI lifespan and returns IDs as strings. Tests skip without pydantic; the example is smoke-tested with `fastapi.testclient` if fastapi is installed (skip otherwise; it is not a dependency).
- **Verify:** `make sprint T="tests/integrations/test_pydantic.py" F="snowflakekit/integrations/pydantic.py"`.

### S4.03 integrations.sqlalchemy — Sonnet
- **Owned files:** `snowflakekit/integrations/sqlalchemy.py`, `examples/sqlalchemy_app.py`, `tests/integrations/test_sqlalchemy.py`.
- **Acceptance:** `snowflake_column(gen, **kw) -> Column[int]` (`BigInteger`, `primary_key=True`, `default=gen.next_id`) and `snowflake_mapped_column(gen, **kw)` for 2.0 declarative. They raise `ConfigError` if `gen.config.total_bits > 63` ("does not fit BIGINT; use Numeric(20)"). Tests use in-memory SQLite: insert rows and check the IDs are increasing and parse correctly.
- **Verify:** `make sprint T="tests/integrations/test_sqlalchemy.py" F="snowflakekit/integrations/sqlalchemy.py"`.

### S4.04 Markdown guides, part 1: layouts, encodings, choosing an ID — Sonnet
- **Owned files:** `docs/README.md` (index), `docs/layouts.md`, `docs/encodings.md`, `docs/choosing-an-id.md`, `tests/test_docs_examples.py`.
- **Acceptance:** plain CommonMark + GFM tables, framework-neutral: no mkdocs syntax, no admonitions, no HTML components. Each file starts with YAML front matter `title:` and `description:` only (reusable later as content). Every code sample runs. `tests/test_docs_examples.py` extracts each fenced `python` block from `docs/*.md` and `README.md` and runs it in a subprocess (blocks tagged `python no-run` are skipped); it also covers the guides other Batch 4 sprints write once merged. Content: the presets table with lifespans and end dates, custom layouts, the 63/53-bit notes, a "decode needs a known layout" note; encodings with widths and the sortability rule; an honest "Snowflake vs UUIDv7 vs ULID" page that says to use `uuid.uuid7()` when 8-byte integers are not needed.
- **Verify:** `make sprint T="tests/test_docs_examples.py" F=""` (ruff/mypy on the test file only) and `make test`.

### S4.05 Markdown guides, part 2: worker IDs, fencing, integrations — Sonnet
- **Owned files:** `docs/worker-ids.md`, `docs/clock-fork-fencing.md`, `docs/integrations.md`, `docs/dependency-injection.md`.
- **Acceptance:** the same format rules as S4.04. Worker IDs: a decision table (single process / gunicorn on one host / K8s StatefulSet / K8s Deployment / autoscaling), every provider with an install line and its limits, the birthday-collision numbers, CompositeProvider (k8s + slots), a ~10-line custom provider (Consul recipe) and how fencing applies to it. Fencing: lease timeline, `ttl/3` heartbeat, `ttl/5` margin, last-timestamp handover, the residual-window assumption, clock policies, fork rules (static vs lease providers, decision 4). Integrations: FastAPI, SQLAlchemy, Django, Tortoise ORM, pydantic-settings (standalone and nested), and when to use `SnowflakeID` vs `SnowflakeIDStr`. `docs/dependency-injection.md` (framework-neutral recipe, no injectq dependency and no integration module): `snowflakekit.SnowflakeID` as the DI key; with injectq, an async factory registered for `SnowflakeID` that returns `await generator.anext_id()` (generator created once at startup, closed at shutdown); with FastAPI, `Depends` on an `async def new_id() -> SnowflakeID` that returns `await generator.anext_id()`. Blocks that import injectq or fastapi are tagged `python no-run`; one runnable block shows the plain-Python part (the type and the factory called directly).
- **Verify:** after merge, `uv run pytest tests/test_docs_examples.py` (from S4.04); owner review.

### S4.06 CHANGELOG 1.0.0 and migration guide — Sonnet
- **Owned files:** `CHANGELOG.md`, `docs/migration.md`.
- **Acceptance:** the `## [1.0.0] - unreleased` entry opens with "Major release — breaking changes" and a **Migration from 0.1.x** section (also as `docs/migration.md`). Rename table: `epoch` → `epoch_ms`, `total_bits` (now derived) → explicit `sequence_bits`, `generate()` → `anext_id()` / `next_id()`, `extract_snowflake_info()` → `parse()` returning `SnowflakeInfo` (UTC, raw ms), static `encode_base62`/`decode_base62` → `snowflakekit.encoding.BASE62`. Default layout change: to keep producing IDs in the 0.1.x layout, pass the explicit config `SnowflakeConfig(epoch_ms=1723323246031, time_bits=39, node_bits=7, worker_bits=5, sequence_bits=13, signed=False)`, with the warning that it passes 2^63 on 2033-04-27. There is no legacy preset or alias. Also: Python ≥ 3.11, env prefix `SNOWFLAKEKIT_`. Fold the Unreleased entries from the integration sprints into Added/Changed/Fixed/Removed.
- **Verify:** owner review.

### S4.07 CI matrix and quality gates — Sonnet
- **Owned files:** `.github/workflows/ci.yml`, `pyproject.toml` (tool config only).
- **Acceptance:** jobs: lint (ruff check + format check, mypy --strict); tests on ubuntu for 3.11, 3.12, 3.13, 3.14 and **3.14t** (core only: `uv sync --no-dev` + test deps, since extras may lack free-threaded wheels; set `PYTHON_GIL=0`); macOS and Windows on 3.14 (Windows skips the `posix` marker); coverage ≥ 95 % branch on ubuntu 3.13 (`--cov-fail-under=95`); an `extras-integration` job with redis, postgres, mysql, zookeeper and etcd service containers running `pytest -m integration`; `HYPOTHESIS_PROFILE=ci`. Caching with `astral-sh/setup-uv`.
- **Verify:** `act` is optional; the CI run on the sprint's PR must be green.

### S4.08 Trusted Publishing release workflow — Sonnet
- **Owned files:** `.github/workflows/release.yml`, `Makefile`.
- **Acceptance:** on tag `v*`: checks that the tag equals the pyproject version, runs `uv build`, uploads with `pypa/gh-action-pypi-publish` (attestations on), environment `pypi`, `id-token: write`, no API token secrets. A TestPyPI job runs on manual `workflow_dispatch`. `make release` only checks a clean tree and the tag, then tags and pushes (no local upload); remove `publish`/`publish-test` or make them TestPyPI-only. **Owner action** (listed in the hand-off): add the trusted publisher on PyPI and create the `pypi` environment.
- **Verify:** `make help`, a YAML lint, and a `workflow_dispatch` dry run to TestPyPI after merge.

### S4.09 README rewrite — Sonnet
- **Owned files:** `README.md`.
- **Acceptance:** positioning line; a 5-line quickstart (sync and async); a "when to use this vs `uuid.uuid7()`" paragraph; a presets table; worker-ID providers with extras; a link to each `docs/*.md` guide; the migration link; the corrected 0.1.x facts are not repeated. Badges kept. Every code block runs.
- **Verify:** after merge, `uv run pytest tests/test_docs_examples.py`; owner review.

### S4.10 integrations.django — Sonnet
- **Owned files:** `snowflakekit/integrations/django.py`, `examples/django_models.py`, `tests/integrations/test_django.py`.
- **Depends on:** S2.01 (`SnowflakeGenerator`), S1.05 (`SnowflakeConfig.from_env`). Extra `[django]` (`django>=5.2`; already in `pyproject.toml`).
- **Acceptance:** `SnowflakeField(models.BigIntegerField)` with `__init__(self, *args, generator: SnowflakeGenerator | None = None, **kwargs)`. It auto-fills on insert: `pre_save(instance, add)` sets the attribute to `generator.next_id()` when `add` is true and the value is None; an explicit value is kept. Generator rules: the explicit `generator=` argument, else one lazily created module default `SnowflakeGenerator(SnowflakeConfig.from_env())`, built on first insert under a `threading.Lock` and shared by every field without `generator=`. `deconstruct()` drops `generator` so migrations never serialise it. A generator whose layout is wider than 63 bits → `ConfigError` ("does not fit BIGINT"). An async-only provider → `TypeError` at construction (Django calls `pre_save` synchronously). Without Django the import raises `MissingExtraError` with the `[django]` pip hint. Example: `class Order(models.Model): id = SnowflakeField(primary_key=True)` in `examples/django_models.py` and in the module docstring. Tests (`pytest.importorskip("django")`): minimal in-memory settings via `settings.configure(DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}}, INSTALLED_APPS=[...])` + `django.setup()`, tables created with `connection.schema_editor()`; `save()`, `objects.create()` and `bulk_create()` fill `primary_key=True` IDs that are increasing and parse with the generator's config; an explicit ID is kept; a non-pk `SnowflakeField` is filled too; the default generator honours `SNOWFLAKEKIT_WORKER_ID` (monkeypatched env, default reset between tests); `deconstruct()` has no `generator`; the >63-bit layout error.
- **Verify:** `make sprint T="tests/integrations/test_django.py" F="snowflakekit/integrations/django.py"`.

### S4.11 integrations.tortoise — Sonnet
- **Owned files:** `snowflakekit/integrations/tortoise.py`, `examples/tortoise_app.py`, `tests/integrations/test_tortoise.py`.
- **Depends on:** S2.01, S1.05. Extra `[tortoise]` (`tortoise-orm>=1.0`; already in `pyproject.toml`).
- **Acceptance:** `SnowflakeField(fields.BigIntField)` with the same auto-fill rules as S4.10: explicit `generator=`, else the lazily created module default from `SnowflakeConfig.from_env()` (thread-safe, created on first insert). The ID is filled on insert when the value is None (through the field's `default` callable or by overriding the value hook Tortoise calls on create; the sprint picks one and documents why). As a primary key it must not be database-generated (`generated=False`). >63-bit layout → `ConfigError`; an async-only provider → `TypeError` at construction (the default callable is sync); without tortoise-orm the import raises `MissingExtraError` with the `[tortoise]` pip hint. Example `examples/tortoise_app.py` with `id = SnowflakeField(primary_key=True)` (use the pk keyword the installed Tortoise version expects). Tests (`pytest.importorskip("tortoise")`): `Tortoise.init(db_url="sqlite://:memory:", modules={"models": [__name__]})` + `generate_schemas()`, closed after each test; `create()`, `save()` and `bulk_create()` fill increasing IDs that parse; an explicit ID is kept; the default generator honours `SNOWFLAKEKIT_WORKER_ID`; the >63-bit error.
- **Verify:** `make sprint T="tests/integrations/test_tortoise.py" F="snowflakekit/integrations/tortoise.py"`.

### S4.12 AsyncPostgresProvider (asyncpg) — **Opus** (reviewed in S5.03)
- **Owned files:** `snowflakekit/providers/asyncpg.py`, `tests/providers/test_asyncpg.py`.
- **Depends on:** C.11, S2.08, S3.03, S1.10. Extra `[asyncpg]` (`asyncpg>=0.30`; already in `pyproject.toml`).
- **Acceptance:** `AsyncPostgresProvider` is an async `WorkerIdProvider` (coroutine `acquire`/`renew`/`release`), so it plugs into `aprovider_conformance` and `anext_id()`. It reuses the Postgres lease SQL and semantics of `providers/postgres.py` / `providers/sql.py` (same table, claim order, compare-owner renew/release, `last_ts` stored as max) with asyncpg's `$1..$n` placeholders. All SQL is parameterized (only the validated table name is interpolated); each operation runs as one short transaction; expiry uses the DB clock; `expires_at` = monotonic read before the request + `ttl_s`. asyncpg errors → `ProviderError`; without asyncpg → `MissingExtraError` with the `[asyncpg]` hint, and `import snowflakekit.providers` never imports asyncpg. Default tests: placeholder rewrite and operation flow through a fake connection. Integration (`SNOWFLAKEKIT_TEST_POSTGRES_URL`): `aprovider_conformance` against the compose Postgres, concurrent acquire gets distinct slots. Export from `providers/__init__.py` is done by the Batch 4 integration checklist.
- **Verify:** `make sprint T="tests/providers/test_asyncpg.py" F="snowflakekit/providers/asyncpg.py"`.

---

## I. Batch 5 — Reviews, fixes, release gate

### Reviews (5 parallel, read-only, **Opus**, fresh agents)
Each reviewer gets only the code paths and this plan's contracts, not the implementer's
notes. Output: a findings list (severity, file:line, failing scenario, suggested test) returned
to the owner in the hand-off. Reviewers do not edit files.

| Sprint | Scope (files) | Focus |
|---|---|---|
| S5.01 | `runtime/sequencer.py`, `runtime/generator.py`, `runtime/fork.py`, `runtime/clock.py` | duplicate IDs under any interleaving (threads, asyncio, 3.14t), waits outside the lock, fork with a held lock, logical-clock bounds |
| S5.02 | `runtime/lease.py`, `testing/`, `providers/slots.py`, `providers/composite.py` | the fencing deadline is never later than the registry's; heartbeat shutdown; `atexit`; flock across fork |
| S5.03 | `providers/sql.py`, `postgres.py`, `mysql.py`, `asyncpg.py` | claim atomicity under concurrency, isolation levels, DB-clock vs local deadline, injection |
| S5.04 | `providers/redis.py`, `zookeeper.py`, `etcd.py` | Lua atomicity, cluster hash tags, ZK session states, etcd lease revoke and expiry |
| S5.05 | `core/layout.py`, `core/config.py`, `presets.py`, `encoding.py`, `core/info.py`, `tests/golden_vectors.json` | the format stability promise: golden vectors match the real systems (check Twitter/Sonyflake vectors against public sources), validation never admits an overflowing layout, codec sortability |

### Fix sprints (≤ 5 parallel; only for reviews with findings)
S5.11–S5.15 each own exactly the files of review S5.0x plus the matching test files. Model: Opus.
Each finding gets a failing test first, then the fix. The owner may waive findings in writing.
**Verify:** the review's files' sprint commands, plus `make test && make lint`.

### S5.20 Release gate — Sonnet (runs alone)
- **Owned files:** `pyproject.toml` (version only), `CHANGELOG.md` (date only), `snowflakekit/__init__.py` (only if needed).
- **Checklist:** version `1.0.0`; CHANGELOG dated; full CI green incl. 3.14t and the integration job; coverage ≥ 95 %; `make check` (twine check) clean; a fresh venv `pip install dist/*.whl` and the README quickstart run; `pip install 'snowflakekit[all]'` imports every provider; every review finding is closed or waived. Then the hand-off asks the owner to merge `feat/v1` → `main` and push tag `v1.0.0`. The agent does neither.
- **Owner actions after the release (draft text only, posted by the owner):** GitHub About text and topics from PLAN.local.md §8, now including `zookeeper` and `mysql`.

#### Notes from Batch 5 (S5.20 integration)
- Found and fixed: host suspend could outlive a lease (monotonic clock stopped while the
  backend's kept running) -> `CLOCK_BOOTTIME` / macOS `CLOCK_MONOTONIC` plus a wall-clock fence;
  a provider deadline on another clock could push the fence out -> clamped; `SlotProvider` had no
  TTL and trusted a dead holder's stored timestamp -> 30 s lease, lock-file check, `held` marker;
  `CompositeProvider` dropped `lease_fenced`; the async heartbeat stayed dead in a second
  `asyncio.run` until the first fence -> generator rebinds it on a loop change; asyncpg leaked a
  claimed slot on cancel after `COMMIT` and reused a pool across fork; int4 overflow for
  `bits96`/`combined` on Postgres; MySQL silent truncation and case-insensitive namespaces;
  Redis acquire looped over every slot in one script; ZK leaked a slot on a lost `create` reply
  and assumed a 40 s server max; `MissingExtraError` timing unified (construction); instagram
  epoch, Sonyflake v1 epoch, `parse(epoch_ms=)`, CLI `inspect --preset default`.
- Open owner decisions: Sonyflake default epoch (v2 2025-01-01 vs v1 2014-09-01);
  `clock_backwards="raise"` refusing any handover floor ahead of the local clock (keep, or always
  wait); `SlotProvider` default `ttl_s` 30 s vs a lower value given the deleted-lock-file window;
  macOS suspend-safe clock chosen from docs, untested on a Mac; ZK `SUSPENDED` fencing tested
  with a fake only; version bump and CHANGELOG date at release.

---

## J. Batch 6 — Benchmarks (after all features land)

### S6.01 Comparison benchmarks — Sonnet
- **Owned files:** `benchmarks/compare.py`, `benchmarks/README.md`, `docs/benchmarks.md`.
- **Acceptance:** `pyperf`-based, run with `uv run --with pyperf --with snowflake-id --with uuid-utils --with python-ulid --with uuid6 python benchmarks/compare.py` (no pyproject changes). Scenarios: single-thread `next_id`; `next_ids(1000)` per ID; 8 threads; `anext_id` in one event loop. Competitors: `snowflake-id`, `uuid.uuid7()` (3.14+), `uuid_utils.uuid7`, `uuid6.uuid7`, `python-ulid`, and a `time.time_ns()` baseline. Output: a Markdown table with machine/Python info written to `docs/benchmarks.md`, with the honest note that Rust-backed generators are faster and the claim is correctness plus layout, not speed.
- **Verify:** the script runs end to end on 3.13 and 3.14; the table is regenerated.

### S6.02 Regression benchmark in CI — Sonnet
- **Owned files:** `benchmarks/test_regression.py`, `.github/workflows/bench.yml`, `pyproject.toml` (a `bench` dependency group only).
- **Acceptance:** pytest benchmarks for `next_id`, `next_ids(1000)`, `parse`, `BASE62.encode`. **Owner decision: CodSpeed** (`pytest-codspeed`, instruction-count based, stable on shared runners; the owner installs the CodSpeed GitHub app). Write the benchmarks with the `benchmark` fixture so they also run locally; run it on PRs to `main` and fail on regression.
- **Verify:** the workflow green on a PR; a deliberate slowdown in a scratch branch makes it fail.

---

## K. Model summary

| Model | Sprints |
|---|---|
| **Opus** | S0.01, S0.02, S1.01, S1.08, S1.10, S2.01, S2.02, S2.03, S2.07, S2.08, S3.01, S3.02, S3.03, S3.04, S3.05, S3.06, S4.12, S5.01–S5.05, S5.11–S5.15 |
| Sonnet | S1.02–S1.07, S1.09, S1.11, S2.04, S2.05, S2.06, S2.09, S2.10, S3.07, S3.08, S4.01–S4.11, S5.20, S6.01, S6.02 |
| Haiku | none (the smallest items, e.g. `runtime/stats.py`, are folded into Batch 0) |

Opus sprints that get an independent review (Batch 5): S1.01, S1.08, S1.10, S2.01, S2.02,
S2.03, S2.07, S2.08, S3.01, S3.02, S3.03, S3.04, S3.05, S3.06, S4.12. S0.01/S0.02 are reviewed by the
owner at the Batch 0 gate and their format parts again in S5.05.

---

## L. After 1.0 / separate track

- **Docs website:** a custom Astro site, planned separately (maybe in another repo). It reuses
  `docs/*.md` as content. Not part of this plan.
- Consul provider (sessions over the HTTP API, could be stdlib-only); async etcd (`aetcd`);
  `registry_url` in `[settings]`; Leaf-style local lease cache file;
  UUIDv7 mapping helper; Windows `SlotProvider` (`msvcrt.locking`); Cython/Rust speedups only
  if the Batch 6 numbers show a need.
