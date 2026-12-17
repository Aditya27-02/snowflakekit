"""snowflakekit: Snowflake ID generation for Python."""

from __future__ import annotations

import importlib
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING

from . import encoding, presets
from .core.config import DEFAULT_EPOCH_MS, SnowflakeConfig
from .core.info import SnowflakeID, SnowflakeInfo, parse
from .core.layout import Layout, Segment
from .core.report import LayoutReport
from .errors import (
    ClockError,
    ClockMovedBackwardsError,
    ConfigError,
    DecodeError,
    EpochInFutureError,
    ForkedGeneratorError,
    InsecureWorkerIdWarning,
    LeaseError,
    LeaseExpiredError,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
    SnowflakeError,
    SnowflakeLayoutWarning,
    TimeExhaustedError,
)
from .providers.base import AsyncWorkerIdProvider, Lease, WorkerIdProvider
from .registry import (
    get_generator,
    id_factory,
    new_id,
    override_generator,
    reset_generators,
    set_default_generator,
)
from .runtime.clock import Clock, MonotonicClock, SystemClock
from .runtime.generator import SnowflakeGenerator
from .runtime.stats import GeneratorStats

if TYPE_CHECKING:
    from .settings import SnowflakeOptions as SnowflakeOptions
    from .settings import SnowflakeSettings as SnowflakeSettings

try:
    __version__: str = version("snowflakekit")
except PackageNotFoundError:  # pragma: no cover - running from a source tree
    __version__ = "0+unknown"

# Loaded on first access; they need the [settings] extra (pydantic).
_LAZY: dict[str, str] = {
    "SnowflakeOptions": ".settings",
    "SnowflakeSettings": ".settings",
}

__all__ = [
    "DEFAULT_EPOCH_MS",
    "AsyncWorkerIdProvider",
    "Clock",
    "ClockError",
    "ClockMovedBackwardsError",
    "ConfigError",
    "DecodeError",
    "EpochInFutureError",
    "ForkedGeneratorError",
    "GeneratorStats",
    "InsecureWorkerIdWarning",
    "Layout",
    "LayoutReport",
    "Lease",
    "LeaseError",
    "LeaseExpiredError",
    "LeaseLostError",
    "MissingExtraError",
    "MonotonicClock",
    "NoWorkerIdAvailableError",
    "ProviderError",
    "Segment",
    "SnowflakeConfig",
    "SnowflakeError",
    "SnowflakeGenerator",
    "SnowflakeID",
    "SnowflakeInfo",
    "SnowflakeLayoutWarning",
    "SystemClock",
    "TimeExhaustedError",
    "WorkerIdProvider",
    "__version__",
    "encoding",
    "get_generator",
    "id_factory",
    "new_id",
    "override_generator",
    "parse",
    "presets",
    "reset_generators",
    "set_default_generator",
]


def __getattr__(name: str) -> object:
    module = _LAZY.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(importlib.import_module(module, __name__), name)


def __dir__() -> list[str]:
    return sorted([*globals(), *_LAZY])
