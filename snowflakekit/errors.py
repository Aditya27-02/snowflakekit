"""Exceptions and warnings raised by snowflakekit."""

from __future__ import annotations

__all__ = [
    "ClockError",
    "ClockMovedBackwardsError",
    "ConfigError",
    "DecodeError",
    "EpochInFutureError",
    "ForkedGeneratorError",
    "InsecureWorkerIdWarning",
    "LeaseError",
    "LeaseExpiredError",
    "LeaseLostError",
    "MissingExtraError",
    "NoWorkerIdAvailableError",
    "ProviderError",
    "SnowflakeError",
    "SnowflakeLayoutWarning",
    "TimeExhaustedError",
]


class SnowflakeError(Exception):
    """Base class for every snowflakekit error."""


class ConfigError(SnowflakeError, ValueError):
    """A configuration or input value is invalid.

    Attributes:
        field: Name of the offending field, setting or variable, if known.
    """

    def __init__(self, message: str, *, field: str | None = None) -> None:
        super().__init__(message)
        self.field = field


class DecodeError(SnowflakeError, ValueError):
    """A text or integer could not be decoded into an ID.

    Attributes:
        position: 0-based position of the bad character, if any.
        char: The bad character, if any.
    """

    def __init__(
        self,
        message: str,
        *,
        position: int | None = None,
        char: str | None = None,
    ) -> None:
        super().__init__(message)
        self.position = position
        self.char = char


class EpochInFutureError(SnowflakeError, ValueError):
    """The current time is before the configured epoch."""


class TimeExhaustedError(SnowflakeError, OverflowError):
    """The time bits cannot represent the time elapsed since the epoch."""


class ClockError(SnowflakeError):
    """Base class for clock problems."""


class ClockMovedBackwardsError(ClockError):
    """The wall clock moved backwards by more than the allowed limit.

    Attributes:
        behind_ms: How far the clock is behind the last issued time, in ms.
        limit_ms: The largest backwards step the policy tolerates, in ms.
        handover: True when the lead comes from a lease-handover floor (the
            previous holder of the worker ID ran ahead of this host's clock),
            not from this host's own clock stepping back.
    """

    def __init__(
        self,
        behind_ms: int,
        *,
        limit_ms: int,
        handover: bool = False,
        message: str | None = None,
    ) -> None:
        if message is None:
            message = (
                f"Clock moved backwards by {behind_ms} ms "
                f"(limit {limit_ms} ms); refusing to issue IDs."
            )
        super().__init__(message)
        self.behind_ms = behind_ms
        self.limit_ms = limit_ms
        self.handover = handover


class ForkedGeneratorError(SnowflakeError):
    """A generator with a static worker ID was used in a forked child process."""


class LeaseError(SnowflakeError):
    """Base class for worker-ID lease problems."""


class LeaseExpiredError(LeaseError):
    """The lease is fenced: no IDs until it is renewed or re-acquired."""


class LeaseLostError(LeaseError):
    """Renew found another owner, or the lease key is gone."""


class NoWorkerIdAvailableError(LeaseError):
    """Every worker-ID slot is taken."""


class ProviderError(LeaseError):
    """A worker-ID backend failed; the cause is chained with ``raise ... from``."""


class MissingExtraError(SnowflakeError, ImportError):
    """An optional dependency is not installed.

    Attributes:
        extra: Name of the snowflakekit extra that provides the dependency.
        package: Name of the missing package.
    """

    def __init__(self, extra: str, package: str) -> None:
        super().__init__(
            f"{package} is not installed; "
            f"install it with: pip install 'snowflakekit[{extra}]'",
            name=package,
        )
        self.extra = extra
        self.package = package


class SnowflakeLayoutWarning(UserWarning):
    """A layout is valid but risky (too wide, or close to its end of life)."""


class InsecureWorkerIdWarning(UserWarning):
    """A worker-ID strategy cannot guarantee uniqueness."""
