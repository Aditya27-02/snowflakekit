"""pydantic-settings integration (extra ``[settings]``).

:class:`SnowflakeOptions` is a plain pydantic model you can embed in your own
settings class. :class:`SnowflakeSettings` reads ``SNOWFLAKEKIT_*`` environment
variables (and ``.env`` files when asked) directly.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

from .errors import MissingExtraError

try:
    from pydantic import BaseModel, ConfigDict, model_validator
    from pydantic_settings import BaseSettings, SettingsConfigDict
except ImportError as exc:  # pragma: no cover - exercised with sys.modules patched
    raise MissingExtraError("settings", "pydantic-settings") from exc

if TYPE_CHECKING:
    from typing import Self

    from .core.config import SnowflakeConfig
    from .runtime.generator import SnowflakeGenerator

__all__ = ["SnowflakeOptions", "SnowflakeSettings"]

_STRATEGY_FIELDS = frozenset({"worker_id_strategy", "slot_dir"})


class SnowflakeOptions(BaseModel):
    """Generator options as a pydantic model.

    Every field is optional. Unset fields fall back to the preset (or the
    default layout). The model has no validation rules of its own: the core
    :class:`~snowflakekit.core.config.SnowflakeConfig` validates the whole
    combination, and its ``ConfigError`` surfaces as a pydantic
    ``ValidationError``.

    ``worker_id_strategy`` picks where the worker ID comes from: ``static``
    (the ``worker_id`` field), ``env``, ``k8s``, ``ip``, ``hostname`` (all
    static after fork) or ``slot`` (a per-host lock-file slot in ``slot_dir``).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    preset: str | None = None
    epoch_ms: int | None = None
    time_unit_ms: int | None = None
    time_bits: int | None = None
    node_bits: int | None = None
    worker_bits: int | None = None
    sequence_bits: int | None = None
    node_id: int | None = None
    worker_id: int | None = None
    signed: bool | None = None
    order: tuple[str, ...] | None = None
    clock_backwards: Literal["wait", "raise", "logical"] | None = None
    max_backwards_ms: int | None = None
    max_bits: int | None = None
    clock: Literal["system", "monotonic"] | None = None
    worker_id_strategy: Literal["static", "env", "k8s", "ip", "slot", "hostname"] = (
        "static"
    )
    slot_dir: str | None = None

    @model_validator(mode="after")
    def _check_combination(self) -> Self:
        self.to_config()
        return self

    def to_config(self) -> SnowflakeConfig:
        """Build the validated :class:`~snowflakekit.core.config.SnowflakeConfig`."""
        from .core.config import SnowflakeConfig

        data = self.model_dump(exclude_none=True, exclude=set(_STRATEGY_FIELDS))
        return SnowflakeConfig.from_mapping(data)

    def build_generator(self) -> SnowflakeGenerator:
        """Create a generator wired to the chosen worker ID strategy."""
        from .runtime.generator import SnowflakeGenerator

        config = self.to_config()
        strategy = self.worker_id_strategy
        provider: object = None
        if strategy == "env":
            from .providers.env import EnvProvider

            provider = EnvProvider()
        elif strategy == "k8s":
            from .providers.k8s import K8sOrdinalProvider

            provider = K8sOrdinalProvider()
        elif strategy == "ip":
            from .providers.ip import PrivateIPProvider

            provider = PrivateIPProvider()
        elif strategy == "hostname":
            from .providers.hostname import HostnameHashProvider

            provider = HostnameHashProvider()
        elif strategy == "slot":
            from .providers.slots import SlotProvider

            provider = SlotProvider(self.slot_dir)
        return SnowflakeGenerator(config, worker_ids=provider)  # type: ignore[arg-type]


class SnowflakeSettings(BaseSettings, SnowflakeOptions):
    """:class:`SnowflakeOptions` read from ``SNOWFLAKEKIT_*`` env vars.

    ``order`` is a tuple, so give it as JSON (``["time","worker","sequence"]``).
    Unknown ``SNOWFLAKEKIT_*`` variables are ignored.
    """

    model_config = SettingsConfigDict(
        env_prefix="SNOWFLAKEKIT_", extra="ignore", frozen=True
    )
