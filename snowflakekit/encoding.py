"""Text codecs for IDs: base62, base58, base36, base32 (Crockford), hex, decimal."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Literal, NoReturn

from .errors import ConfigError, DecodeError

__all__ = [
    "BASE32",
    "BASE36",
    "BASE58",
    "BASE62",
    "CODECS",
    "DECIMAL",
    "HEX",
    "MAX_DECODE_BITS",
    "Codec",
    "get_codec",
]


MAX_DECODE_BITS = 129
"""Widest value, in bits, that :meth:`Codec.decode` accepts without ``bits=``.

128-bit IDs fit, and so does ``2**128``."""

_PY_DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz"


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
        self._base = len(alphabet)
        self._kind = {"0123456789abcdef": 16, "0123456789": 10}.get(alphabet, 0)
        self._zero = alphabet[0]
        self._square = self._base * self._base
        self._quad = self._square * self._square
        self._alpha_set = frozenset(alphabet)
        self._widths: dict[int, int] = {}
        self._builtin_digits: bytes | None = None
        self._pair_enc: list[str] = []
        self._value_table = b""
        self._setup_fast_paths(lookup)
        #: Longest text :meth:`decode` accepts (width of ``MAX_DECODE_BITS`` bits).
        self.max_length = self.width_for(MAX_DECODE_BITS)

    def _setup_fast_paths(self, lookup: dict[str, int]) -> None:
        base = self._base
        self._pair_enc = [a + b for a in self.alphabet for b in self.alphabet]
        if base <= 36 and all(ord(ch) < 128 for ch in lookup):
            # Map every accepted character to its digit for int(text, base);
            # everything else becomes "!", which int() rejects.
            table = bytearray(b"!" * 256)
            for ch, idx in lookup.items():
                table[ord(ch)] = ord(_PY_DIGITS[idx])
            self._builtin_digits = bytes(table)
        elif all(ord(ch) < 128 for ch in lookup):
            values = bytearray(b"\xff" * 256)
            for ch, idx in lookup.items():
                values[ord(ch)] = idx
            self._value_table = bytes(values)

    def __repr__(self) -> str:
        return f"Codec({self.name!r})"

    def width_for(self, bits: int) -> int:
        """Return the number of characters needed for ``2**bits - 1``."""
        if isinstance(bits, bool) or not isinstance(bits, int) or bits < 0:
            raise ValueError(f"bits must be a non-negative int, got {bits!r}")
        width = self._widths.get(bits)
        if width is None:
            width = len(self._digits((1 << bits) - 1))
            if len(self._widths) < 256:
                self._widths[bits] = width
        return width

    def _digits(self, value: int) -> str:
        if value == 0:
            return self._zero
        kind = self._kind
        if kind == 16:
            return format(value, "x")
        if kind == 10:
            return str(value)
        pairs = self._pair_enc
        square = self._square
        quad = self._quad
        parts: list[str] = []
        append = parts.append
        while value >= quad:
            value, rem = divmod(value, quad)
            hi, lo = divmod(rem, square)
            append(pairs[hi] + pairs[lo])
        if value >= square:
            hi, lo = divmod(value, square)
            append(pairs[hi] + pairs[lo])
        else:
            append(pairs[value])
        parts.reverse()
        return "".join(parts).lstrip(self._zero) or self._zero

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

    def decode(
        self, text: str, *, strict: bool = False, bits: int | None = None
    ) -> int:
        """Decode text produced by :meth:`encode`.

        By default decoding is lenient, for human input: extra leading zero
        digits, either case for case-insensitive codecs and the base32 aliases
        (``I``, ``L`` for ``1``, ``O`` for ``0``) are accepted, so several
        strings give one ID. Use ``strict=True`` when the text itself is a key
        (cache key, uniqueness check, permission check).

        Args:
            text: The encoded text. At most :attr:`max_length` characters (the
                width of ``MAX_DECODE_BITS`` bits; ``width_for(bits)`` if ``bits`` is
                given).
            strict: Accept only the exact output of :meth:`encode`: characters
                from the alphabet only (no other case, no aliases), and no
                leading zero digits, except that with ``bits`` the text must
                have exactly ``width_for(bits)`` characters.
            bits: Largest ID width. Text longer than ``width_for(bits)`` or a
                value of ``2**bits`` or more raises ``DecodeError``.

        Raises:
            DecodeError: Empty or over-long input, a character outside the
                alphabet (with ``position`` and ``char``), a value that does
                not fit ``bits``, or, in strict mode, non-canonical text.
        """
        if not isinstance(text, str) or not text:
            raise DecodeError("cannot decode empty input")
        limit = self.max_length if bits is None else self.width_for(bits)
        if len(text) > limit:
            raise DecodeError(
                f"input has {len(text)} characters, more than the {limit} "
                f"allowed for {self.name}"
            )
        if strict and not self._alpha_set.issuperset(text):
            self._raise_bad_char(text, strict=True)
        value = self._decode(text)
        if bits is not None and value >> bits:
            raise DecodeError(f"value does not fit in {bits} bits")
        if strict:
            if bits is not None:
                if len(text) != limit:
                    raise DecodeError(
                        f"not canonical: {self.name} text for {bits} bits must "
                        f"have exactly {limit} characters"
                    )
            elif len(text) > 1 and text[0] == self.alphabet[0]:
                raise DecodeError("not canonical: leading zero digit")
        return value

    def _decode(self, text: str) -> int:
        digits = self._builtin_digits
        if digits is not None:
            try:
                return int(text.encode("ascii").translate(digits), self._base)
            except (UnicodeEncodeError, ValueError):
                self._raise_bad_char(text, strict=False)
        table = self._value_table
        if not table:  # custom non-ASCII alphabet
            lookup, base = self._lookup, self._base
            value = 0
            for char in text:
                idx = lookup.get(char)
                if idx is None:
                    self._raise_bad_char(text, strict=False)
                value = value * base + idx
            return value
        try:
            digits = text.encode("ascii").translate(table)
        except UnicodeEncodeError:
            self._raise_bad_char(text, strict=False)
        if 255 in digits:
            self._raise_bad_char(text, strict=False)
        base = self._base
        value = 0
        for digit in digits:
            value = value * base + digit
        return value

    def _raise_bad_char(self, text: str, *, strict: bool) -> NoReturn:
        accepted = self._alpha_set if strict else self._lookup
        for pos, char in enumerate(text):
            if char not in accepted:
                raise DecodeError(
                    f"invalid character {char!r} at position {pos} for {self.name}",
                    position=pos,
                    char=char,
                )
        raise DecodeError(f"cannot decode {text!r} as {self.name}")  # pragma: no cover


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
