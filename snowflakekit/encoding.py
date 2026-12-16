"""Text codecs for IDs: base62, base58, base36, base32 (Crockford), hex, decimal."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Literal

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

    def __repr__(self) -> str:
        return f"Codec({self.name!r})"

    def width_for(self, bits: int) -> int:
        """Return the number of characters needed for ``2**bits - 1``."""
        raise NotImplementedError("S1.06")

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
        """
        raise NotImplementedError("S1.06")

    def decode(self, text: str) -> int:
        """Decode text produced by :meth:`encode`.

        Raises:
            DecodeError: Empty input or a character outside the alphabet.
        """
        raise NotImplementedError("S1.06")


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
    raise NotImplementedError("S1.06")
