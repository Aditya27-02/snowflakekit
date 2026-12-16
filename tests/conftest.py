"""Shared fixtures for the snowflakekit test suite."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable

import pytest
from hypothesis import HealthCheck, settings

from snowflakekit import SnowflakeConfig
from snowflakekit.testing import FakeClock

settings.register_profile("dev", max_examples=100)
settings.register_profile(
    "ci",
    max_examples=500,
    derandomize=True,
    suppress_health_check=[HealthCheck.too_slow],
)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "dev"))

IS_POSIX = os.name == "posix" and sys.platform != "win32"


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Skip tests marked ``posix`` on non-POSIX platforms."""
    if IS_POSIX:
        return
    skip = pytest.mark.skip(reason="needs a POSIX OS")
    for item in items:
        if "posix" in item.keywords:
            item.add_marker(skip)


@pytest.fixture
def fake_clock() -> FakeClock:
    """A fresh FakeClock at 2026-01-01 UTC."""
    return FakeClock()


@pytest.fixture
def default_config() -> SnowflakeConfig:
    """``SnowflakeConfig()``."""
    return SnowflakeConfig()


@pytest.fixture
def config_factory() -> Callable[..., SnowflakeConfig]:
    """Build a SnowflakeConfig from keyword arguments."""

    def make(**kwargs: object) -> SnowflakeConfig:
        return SnowflakeConfig(**kwargs)  # type: ignore[arg-type]

    return make


@pytest.fixture
def posix_only() -> None:
    """Skip the requesting test on non-POSIX platforms."""
    if not IS_POSIX:
        pytest.skip("needs a POSIX OS")
