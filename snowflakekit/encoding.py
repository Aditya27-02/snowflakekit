"""Text codecs for IDs: base62, base58, base36, base32 (Crockford), hex, decimal."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Literal

from .errors import ConfigError, DecodeError

__all__ = [
    "BASE32",
    "BASE36",
    "BASE58",
    "BASE62",
    "CODECS",
    "DECIMAL",
    "HEX",
    "Codec",
    "get_codec",
]


class Codec:
    """A positional codec over one alphabet.

    Attributes:
        name: Codec name, e.g. ``"base62"``.
        alphabet: Digits, lowest value first.
        sortable: True if the alphabet is in ASCII order, so fixed-width
            encodings sort like the integers.
    """

    def __init__(
        self,
        name: str,
        alphabet: str,
        *,
        case_insensitive: bool = False,
        aliases: Mapping[str, str] | None = None,
    ) -> None:
        self.name = name
        self.alphabet = alphabet
        self.case_insensitive = case_insensitive
        self.aliases: Mapping[str, str] = dict(aliases or {})
        self.sortable = list(alphabet) == sorted(alphabet)
        lookup = {ch: i for i, ch in enumerate(alphabet)}
        if case_insensitive:
            for i, ch in enumerate(alphabet):
                lookup.setdefault(ch.lower(), i)
                lookup.setdefault(ch.upper(), i)
        for src, dst in self.aliases.items():
            idx = lookup[dst]
            lookup.setdefault(src, idx)
            if case_insensitive:
                lookup.setdefault(src.lower(), idx)
                lookup.setdefault(src.upper(), idx)
        self._lookup = lookup

    def __repr__(self) -> str:
        return f"Codec({self.name!r})"

    def width_for(self, bits: int) -> int:
        """Return the number of characters needed for ``2**bits - 1``."""
        if isinstance(bits, bool) or not isinstance(bits, int) or bits < 0:
            raise ValueError(f"bits must be a non-negative int, got {bits!r}")
        return len(self._digits((1 << bits) - 1))

    def _digits(self, value: int) -> str:
        base = len(self.alphabet)
        if value == 0:
            return self.alphabet[0]
        out: list[str] = []
        while value:
            value, rem = divmod(value, base)
            out.append(self.alphabet[rem])
        return "".join(reversed(out))

    def encode(
        self,
        value: int,
        width: int | Literal["auto"] | None = None,
        *,
        bits: int = 64,
    ) -> str:
        """Encode a non-negative integer.

        Args:
            value: The integer.
            width: Pad to this many characters; ``"auto"`` uses
                ``width_for(bits)``; None means no padding.
            bits: ID width used by ``width="auto"``.

        Returns:
            The encoded text.

        Raises:
            ValueError: Negative or non-int value, or a value that does not
                fit ``width``.
        """
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"value must be an int, got {type(value).__name__}")
        if value < 0:
            raise ValueError(f"value must be non-negative, got {value}")
        text = self._digits(value)
        if width is None:
            return text
        if width == "auto":
            width = self.width_for(bits)
        elif isinstance(width, bool) or not isinstance(width, int) or width < 1:
            raise ValueError(f"width must be a positive int or 'auto', got {width!r}")
        if len(text) > width:
            raise ValueError(
                f"value {value} needs {len(text)} characters, more than width {width}"
            )
        return self.alphabet[0] * (width - len(text)) + text

    def decode(self, text: str) -> int:
        """Decode text produced by :meth:`encode`.

        Raises:
            DecodeError: Empty input or a character outside the alphabet.
        """
        if not isinstance(text, str) or not text:
            raise DecodeError("cannot decode empty input")
        base = len(self.alphabet)
        value = 0
        for pos, char in enumerate(text):
            idx = self._lookup.get(char)
            if idx is None:
                raise DecodeError(
                    f"invalid character {char!r} at position {pos} for {self.name}",
                    position=pos,
                    char=char,
                )
            value = value * base + idx
        return value


BASE62 = Codec(
    "base62", "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)
BASE58 = Codec("base58", "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")
BASE36 = Codec("base36", "0123456789abcdefghijklmnopqrstuvwxyz", case_insensitive=True)
BASE32 = Codec(
    "base32",
    "0123456789ABCDEFGHJKMNPQRSTVWXYZ",
    case_insensitive=True,
    aliases={"I": "1", "L": "1", "O": "0"},
)
HEX = Codec("hex", "0123456789abcdef", case_insensitive=True)
DECIMAL = Codec("decimal", "0123456789")

CODECS: Mapping[str, Codec] = {
    codec.name: codec for codec in (BASE62, BASE58, BASE36, BASE32, HEX, DECIMAL)
}


def get_codec(name: str) -> Codec:
    """Return the codec called ``name``.

    Raises:
        ConfigError: Unknown codec name.
    """
    try:
        return CODECS[name]
    except (KeyError, TypeError):
        known = ", ".join(CODECS)
        raise ConfigError(
            f"unknown codec {name!r}; expected one of: {known}", field="codec"
        ) from None
