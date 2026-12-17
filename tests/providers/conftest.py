"""Shared fixtures for the provider tests."""

from __future__ import annotations

from collections.abc import Iterator
from unittest import mock

import pytest


@pytest.fixture(autouse=True)
def _sql_walk_from_slot_zero() -> Iterator[None]:
    """Start the SQL claim walk at slot 0, so slot numbers are predictable.

    The SQL providers start at a random slot; tests of the random start patch
    ``_random_start`` themselves.
    """
    with mock.patch("snowflakekit.providers.sql._random_start", return_value=0):
        yield
