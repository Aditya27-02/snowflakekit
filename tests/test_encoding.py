"""Tests for snowflakekit.encoding."""

from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from snowflakekit.encoding import (
    BASE32,
    BASE36,
    BASE58,
    BASE62,
    CODECS,
    DECIMAL,
    HEX,
    get_codec,
)
from snowflakekit.errors import ConfigError, DecodeError

ALL = list(CODECS.values())
OLD_CHARS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"


def old_encode_base62(n: int) -> str:
    """Reference copy of the 0.1.x algorithm."""
    if n == 0:
        return OLD_CHARS[0]
    out = ""
    while n > 0:
        n, r = divmod(n, 62)
        out = OLD_CHARS[r] + out
    return out


def old_decode_base62(s: str) -> int:
    return sum(OLD_CHARS.index(c) * 62**i for i, c in enumerate(reversed(s)))


def test_registry_names() -> None:
    assert set(CODECS) == {"base62", "base58", "base36", "base32", "hex", "decimal"}
    assert get_codec("hex") is HEX


def test_get_codec_unknown() -> None:
    with pytest.raises(ConfigError):
        get_codec("base99")


@pytest.mark.parametrize(
    ("codec", "w64", "w63"),
    [
        (BASE62, 11, 11),
        (BASE58, 11, 11),
        (BASE36, 13, 13),
        (BASE32, 13, 13),
        (HEX, 16, 16),
        (DECIMAL, 20, 19),
    ],
)
def test_widths(codec, w64, w63) -> None:  # type: ignore[no-untyped-def]
    assert codec.width_for(64) == w64
    assert codec.width_for(63) == w63
    assert len(codec.encode((1 << 64) - 1, "auto")) == w64
    assert len(codec.encode(0, "auto", bits=63)) == w63


def test_alphabets_valid() -> None:
    for codec in ALL:
        assert len(set(codec.alphabet)) == len(codec.alphabet)
    assert BASE62.alphabet == (
        "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    )
    assert len(BASE58.alphabet) == 58
    assert not set("0OIl") & set(BASE58.alphabet)
    assert BASE58.alphabet == (
        "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    )
    assert len(BASE32.alphabet) == 32
    assert not set("ILOU") & set(BASE32.alphabet)
    assert all(c.sortable for c in (BASE62, BASE58, BASE36, BASE32, HEX, DECIMAL))


def test_base58_bitcoin_vectors() -> None:
    # Integer (not byte-string) vectors; leading-zero bytes are not applicable.
    assert BASE58.encode(0) == "1"
    assert BASE58.encode(57) == "z"
    assert BASE58.encode(58) == "21"
    # "Hello World!" bytes as a big-endian integer -> known base58 "2NEpo7TZRRrLZSi2U"
    assert BASE58.encode(int.from_bytes(b"Hello World!", "big")) == "2NEpo7TZRRrLZSi2U"
    assert BASE58.decode("2NEpo7TZRRrLZSi2U") == int.from_bytes(b"Hello World!", "big")
    # "The quick brown fox jumps over the lazy dog." -> base58 vector
    data = b"The quick brown fox jumps over the lazy dog."
    assert (
        BASE58.encode(int.from_bytes(data, "big"))
        == "USm3fpXnKG5EUBx2ndxBDMPVciP5hGey2Jh4NDv6gmeo1LkMeiKrLJUUBk6Z"
    )
    # 0x626262 ("bbb") -> a3gV
    assert BASE58.encode(0x626262) == "a3gV"
    assert BASE58.encode(0x636363) == "aPEr"


def test_crockford_vectors() -> None:
    # Crockford spec examples / widely used vectors.
    assert BASE32.encode(0) == "0"
    assert BASE32.encode(31) == "Z"
    assert BASE32.encode(32) == "10"
    assert BASE32.encode(1234) == "16J"
    assert BASE32.decode("16J") == 1234
    assert BASE32.encode(1234567890) == "14SC0PJ"
    assert BASE32.decode("14SC0PJ") == 1234567890
    # Spec: I, L -> 1; O -> 0; case-insensitive.
    assert BASE32.decode("iL1") == BASE32.decode("111")
    assert BASE32.decode("O0o") == 0
    assert BASE32.decode("16j") == 1234
    assert BASE32.decode("z") == 31


def test_other_vectors() -> None:
    assert HEX.encode(255) == "ff"
    assert HEX.decode("FF") == 255
    assert BASE36.encode(35) == "z"
    assert BASE36.encode(36**3) == "1000"
    assert BASE36.decode("ZZ") == 36 * 36 - 1
    assert DECIMAL.encode(12345, 8) == "00012345"
    assert BASE62.encode(61) == "z"
    assert BASE62.encode(62) == "10"


@given(st.integers(min_value=0, max_value=2**128))
def test_round_trip(x: int) -> None:
    for codec in ALL:
        assert codec.decode(codec.encode(x)) == x
        assert codec.decode(codec.encode(x, "auto", bits=129)) == x


@given(st.lists(st.integers(min_value=0, max_value=2**64 - 1), min_size=2, max_size=20))
def test_fixed_width_sorts(xs: list[int]) -> None:
    for codec in ALL:
        enc = [codec.encode(x, "auto") for x in xs]
        assert [codec.encode(x, "auto") for x in sorted(xs)] == sorted(enc)


@given(st.integers(min_value=0, max_value=2**128))
def test_base62_matches_old(x: int) -> None:
    assert BASE62.encode(x) == old_encode_base62(x)
    assert BASE62.decode(old_encode_base62(x)) == old_decode_base62(
        old_encode_base62(x)
    )


@pytest.mark.parametrize("bad", [-1, 1.5, "1", None, True])
def test_encode_rejects_bad_values(bad) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(ValueError):
        BASE62.encode(bad)


def test_encode_width_errors() -> None:
    with pytest.raises(ValueError):
        HEX.encode(256, 2)
    with pytest.raises(ValueError):
        HEX.encode(1, 0)
    with pytest.raises(ValueError):
        HEX.encode(1, "wide")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        HEX.encode(2**64, "auto")
    assert HEX.encode(2**64, "auto", bits=65) == "1" + "0" * 16


def test_decode_errors() -> None:
    with pytest.raises(DecodeError):
        BASE62.decode("")
    with pytest.raises(DecodeError) as exc:
        BASE62.decode("ab-c")
    assert exc.value.position == 2
    assert exc.value.char == "-"
    assert "'-'" in str(exc.value)
    assert "position 2" in str(exc.value)
    with pytest.raises(DecodeError):
        BASE62.decode("a b")
    with pytest.raises(DecodeError):
        BASE58.decode("0")
    with pytest.raises(DecodeError):
        BASE58.decode("l")
    with pytest.raises(DecodeError) as exc2:
        BASE32.decode("1U")
    assert exc2.value.position == 1
    with pytest.raises(DecodeError):
        BASE62.decode("é")


def test_case_sensitivity() -> None:
    assert BASE62.decode("a") != BASE62.decode("A")
    assert HEX.decode("aB") == 0xAB
    assert BASE36.decode("Ab") == BASE36.decode("aB")


# --- S2: input length cap ---------------------------------------------------


@pytest.mark.parametrize("codec", ALL, ids=lambda c: c.name)
def test_decode_rejects_overlong_input(codec) -> None:  # type: ignore[no-untyped-def]
    too_long = codec.alphabet[1] * (codec.max_length + 1)
    with pytest.raises(DecodeError, match="characters"):
        codec.decode(too_long)
    with pytest.raises(DecodeError):
        codec.decode(codec.alphabet[1] * 100_000)
    # the widest accepted value still decodes
    assert codec.decode(codec.encode(2**128)) == 2**128


def test_decode_bits_tightens() -> None:
    assert BASE62.decode(BASE62.encode(2**63 - 1), bits=63) == 2**63 - 1
    with pytest.raises(DecodeError, match="63 bits"):
        BASE62.decode(BASE62.encode(2**63), bits=63)
    with pytest.raises(DecodeError, match="characters"):
        BASE62.decode("1" * 12, bits=64)
    with pytest.raises(DecodeError):
        HEX.decode("1" + "0" * 16, bits=64)


# --- S9: strict mode --------------------------------------------------------


@pytest.mark.parametrize("codec", ALL, ids=lambda c: c.name)
@given(x=st.integers(min_value=0, max_value=2**64 - 1))
def test_strict_accepts_encode_output(codec, x: int) -> None:  # type: ignore[no-untyped-def]
    assert codec.decode(codec.encode(x), strict=True) == x
    padded = codec.encode(x, "auto")
    assert codec.decode(padded, strict=True, bits=64) == x


def test_strict_rejects_non_canonical() -> None:
    assert BASE62.decode("0001") == 1
    with pytest.raises(DecodeError, match="leading zero"):
        BASE62.decode("0001", strict=True)
    assert BASE62.decode("0", strict=True) == 0
    with pytest.raises(DecodeError, match="exactly 11"):
        BASE62.decode("1", strict=True, bits=64)
    with pytest.raises(DecodeError, match="leading zero"):
        BASE62.decode("00", strict=True)
    # case: base36 / hex canonical output is lowercase, base32 uppercase
    assert HEX.decode("FF") == 255
    with pytest.raises(DecodeError) as exc:
        HEX.decode("FF", strict=True)
    assert exc.value.position == 0
    assert exc.value.char == "F"
    with pytest.raises(DecodeError):
        BASE36.decode("Ab", strict=True)
    with pytest.raises(DecodeError):
        BASE32.decode("z", strict=True)
    # base32 aliases
    assert BASE32.decode("O1") == BASE32.decode("01")
    for alias in ("I", "L", "O"):
        with pytest.raises(DecodeError) as exc2:
            BASE32.decode(alias, strict=True)
        assert exc2.value.char == alias


# --- P1: fast paths keep the old behaviour ----------------------------------


@pytest.mark.parametrize("codec", ALL, ids=lambda c: c.name)
def test_decode_bad_chars_keep_position(codec) -> None:  # type: ignore[no-untyped-def]
    ok = codec.alphabet[1]
    for bad in ("_", " ", "+", "-", "x", "é", "٣"):
        if bad in codec._lookup:
            continue
        with pytest.raises(DecodeError) as exc:
            codec.decode(ok + ok + bad + ok)
        assert exc.value.position == 2
        assert exc.value.char == bad


@given(st.integers(min_value=0, max_value=2**128))
def test_all_codecs_match_reference(x: int) -> None:
    for codec in ALL:
        base = len(codec.alphabet)
        ref = ""
        n = x
        while n:
            n, r = divmod(n, base)
            ref = codec.alphabet[r] + ref
        ref = ref or codec.alphabet[0]
        assert codec.encode(x) == ref
        assert codec.decode(ref) == x


def test_custom_codecs_round_trip() -> None:
    from snowflakekit.encoding import Codec

    wide = Codec("wide", "".join(chr(0x4E00 + i) for i in range(40)))
    ci = Codec(
        "ci", "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"[:40]
    )
    for codec in (wide, ci):
        for x in (0, 1, 39, 40, 1600, 2**64 - 1):
            assert codec.decode(codec.encode(x)) == x
            assert codec.decode(codec.encode(x), strict=True) == x
    with pytest.raises(DecodeError) as exc:
        wide.decode(wide.alphabet[1] + "a")
    assert exc.value.position == 1
