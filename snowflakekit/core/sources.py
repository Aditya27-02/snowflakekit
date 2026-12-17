"""Build a SnowflakeConfig from environment variables or mappings."""

from __future__ import annotations

import dataclasses
import os
from collections.abc import Mapping
from typing import Any

from ..errors import ConfigError
from .config import SnowflakeConfig

__all__ = ["from_env", "from_mapping"]


_INT_FIELDS = (
    "epoch_ms",
    "time_unit_ms",
    "time_bits",
    "node_bits",
    "worker_bits",
    "sequence_bits",
    "node_id",
    "worker_id",
    "max_backwards_ms",
    "max_bits",
)
_STR_FIELDS = ("clock_backwards", "clock")
_KNOWN = frozenset((*_INT_FIELDS, *_STR_FIELDS, "signed", "order"))
_TRUE = frozenset(("1", "true", "yes", "on"))
_FALSE = frozenset(("0", "false", "no", "off"))


def _parse_bool(text: str, var: str) -> bool:
    lowered = text.strip().lower()
    if lowered in _TRUE:
        return True
    if lowered in _FALSE:
        return False
    raise ConfigError(f"{var}={text!r} is not a boolean", field=var)


def _parse_int(text: str, var: str) -> int:
    try:
        return int(text.strip())
    except ValueError:
        raise ConfigError(f"{var}={text!r} is not an integer", field=var) from None


def _build(preset: object, values: dict[str, Any]) -> SnowflakeConfig:
    """Build the preset (or the default config), then apply ``values``."""
    if preset is None:
        base = SnowflakeConfig()
    else:
        from .. import presets

        kwargs = {"epoch_ms": values["epoch_ms"]} if "epoch_ms" in values else {}
        try:
            base = presets.get_preset(str(preset), **kwargs)
        except TypeError as exc:
            raise ConfigError(
                f"Preset {preset!r} needs more settings: {exc}", field="preset"
            ) from exc
    if "order" in values:
        values["order"] = tuple(values["order"])
    return dataclasses.replace(base, **values) if values else base


def from_env(
    prefix: str = "SNOWFLAKEKIT_",
    environ: Mapping[str, str] | None = None,
    **overrides: int | str | bool,
) -> SnowflakeConfig:
    """Build a config from ``{prefix}*`` environment variables.

    The preset (``{prefix}PRESET``) is applied first, then the other variables,
    then ``overrides``. Empty variables are treated as unset; unknown
    ``{prefix}*`` variables are ignored.

    Args:
        prefix: Variable name prefix.
        environ: Variables to read; defaults to ``os.environ``.
        **overrides: Field values that win over the environment.

    Returns:
        The config.

    Raises:
        ConfigError: A variable or override is invalid (``field`` names it).
    """
    env = os.environ if environ is None else environ

    def read(name: str) -> str | None:
        value = env.get(prefix + name)
        return value if value else None

    values: dict[str, Any] = {}
    for name in _INT_FIELDS:
        text = read(name.upper())
        if text is not None:
            values[name] = _parse_int(text, prefix + name.upper())
    for name in _STR_FIELDS:
        text = read(name.upper())
        if text is not None:
            values[name] = text.strip().lower()
    text = read("SIGNED")
    if text is not None:
        values["signed"] = _parse_bool(text, prefix + "SIGNED")
    text = read("ORDER")
    if text is not None:
        values["order"] = tuple(
            part.strip().lower() for part in text.split(",") if part.strip()
        )
    preset: object = read("PRESET")

    extra = dict(overrides)
    if "preset" in extra:
        preset = extra.pop("preset")
    unknown = sorted(set(extra) - _KNOWN)
    if unknown:
        raise ConfigError(f"Unknown config field(s): {', '.join(unknown)}")
    values.update(extra)
    return _build(preset, values)


def from_mapping(data: Mapping[str, object] | object) -> SnowflakeConfig:
    """Build a config from a mapping or an object with matching attributes.

    Args:
        data: A mapping of field names (plus ``preset``), or any object. For an
            object only known attribute names are read; ``None`` is skipped.

    Returns:
        The config.

    Raises:
        ConfigError: A mapping has unknown keys.
    """
    values: dict[str, Any] = {}
    preset: object = None
    if isinstance(data, Mapping):
        unknown = sorted(str(key) for key in data if key not in _KNOWN | {"preset"})
        if unknown:
            raise ConfigError(f"Unknown config field(s): {', '.join(unknown)}")
        preset = data.get("preset")
        values = {key: data[key] for key in _KNOWN if key in data}
    else:
        preset = getattr(data, "preset", None)
        for key in _KNOWN:
            value = getattr(data, key, None)
            if value is not None:
                values[key] = value
    return _build(preset, values)
