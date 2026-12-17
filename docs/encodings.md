---
title: Encodings
description: Turn Snowflake IDs into short text with base62, base58, base36, base32, hex or decimal, and decode them again.
---

# Encodings

A 63-bit ID is up to 19 decimal digits. For URLs, filenames and logs you often want
something shorter. `snowflakekit.encoding` has six codecs that all work the same way.

| Codec | Alphabet size | Characters for 63 bits | Characters for 64 bits | Case-insensitive | Notes |
|---|---|---|---|---|---|
| `base62` | 62 | 11 | 11 | no | digits, `A-Z`, `a-z`; shortest URL-safe text |
| `base58` | 58 | 11 | 11 | no | drops `0 O I l` so people can read it aloud |
| `base36` | 36 | 13 | 13 | yes | digits and lowercase letters; survives case folding |
| `base32` | 32 | 13 | 13 | yes | Crockford alphabet; `I`, `L` decode as `1`, `O` as `0` |
| `hex` | 16 | 16 | 16 | yes | lowercase output |
| `decimal` | 10 | 19 | 20 | no | the plain integer as text |

Each codec is an object: `BASE62`, `BASE58`, `BASE36`, `BASE32`, `HEX`, `DECIMAL`.
`encoding.CODECS` maps the name to the object and `encoding.get_codec(name)` looks one up.

```python
from snowflakekit import SnowflakeGenerator, encoding

gen = SnowflakeGenerator(worker_ids=0)
snowflake_id = gen.next_id()

text = encoding.BASE62.encode(snowflake_id)
print(text)  # for example My4EYZEdtI
assert encoding.BASE62.decode(text) == snowflake_id

for name, codec in encoding.CODECS.items():
    assert codec.decode(codec.encode(snowflake_id)) == snowflake_id

assert encoding.get_codec("hex").encode(255) == "ff"
```

## Widths and padding

Without a width, `encode` returns the shortest text, so short and long IDs have different
lengths. Pass `width` to pad with the codec's zero digit, or `"auto"` to pad to the length of
the largest possible ID (`bits=64` by default; pass `bits=63` for a signed layout).

```python
from snowflakekit import encoding

codec = encoding.BASE62
assert codec.encode(5) == "5"
assert codec.encode(5, width=4) == "0005"
assert codec.encode(5, width="auto") == "00000000005"  # 11 characters
assert codec.width_for(63) == 11

# decimal differs between 63 and 64 bits
assert encoding.DECIMAL.width_for(63) == 19
assert encoding.DECIMAL.width_for(64) == 20
assert encoding.DECIMAL.encode(42, width="auto", bits=63) == "0" * 17 + "42"

# a value that does not fit the width raises ValueError
try:
    codec.encode(10**12, width=4)
except ValueError as exc:
    print(exc)
```

## The sortability rule

Text sorts like the integers when two things are true: the alphabet is in ASCII order, and
every value has the same width. All six codecs have ASCII-ordered alphabets
(`codec.sortable` is `True`), but only padded output has a fixed width.

```python
from snowflakekit import encoding

codec = encoding.BASE62
numbers = [9, 10, 61, 62, 3844, 10**12]

unpadded = sorted(codec.encode(n) for n in numbers)
padded = sorted(codec.encode(n, width="auto") for n in numbers)

assert codec.sortable
assert [codec.decode(t) for t in padded] == sorted(numbers)
assert [codec.decode(t) for t in unpadded] != sorted(numbers)  # "10" < "9" as text
```

If the text is a primary key or a sort key, always pad it with `width="auto"`. Mixed-case
codecs (`base62`, `base58`) sort by ASCII, so uppercase letters come before lowercase. That
is stable and matches integer order. It does not match a case-insensitive collation, which
some databases apply to text columns by default (MySQL `*_ci`, SQL Server `*_CI_*`). There,
`"a"` and `"A"` compare equal, so two different `base62` or `base58` IDs can collide in a
unique index and sort out of order. Store `base62`/`base58` text in a column with a binary
or `C` collation (`utf8mb4_bin` in MySQL, `COLLATE "C"` in PostgreSQL), or store the
integer. For a case-insensitive text column, use `base32` or `base36`: they are one case
only, so case folding cannot change their order or make two IDs equal.

## Decoding

`decode` raises `DecodeError` (a `ValueError`) for empty input or a character outside the
alphabet. The exception carries `position` and `char`.

```python
from snowflakekit import DecodeError, encoding

try:
    encoding.BASE58.decode("abc0")  # 0 is not in the base58 alphabet
except DecodeError as exc:
    print(exc.position, exc.char)  # 3 0

# case-insensitive codecs accept either case, and Crockford base32 accepts look-alikes
assert encoding.BASE36.decode("ZZ") == encoding.BASE36.decode("zz")
assert encoding.BASE32.decode("oIl") == encoding.BASE32.decode("011")
```

### Input length

`decode` refuses text longer than `codec.max_length` characters (the width of a 129-bit
value, so every 128-bit ID fits) and raises `DecodeError`. Without a cap, a very long string
from a URL or request body would cost time quadratic in its length. Pass `bits=` to tighten
the limit to your layout and to reject values that do not fit:

```python
from snowflakekit import DecodeError, encoding

try:
    encoding.BASE62.decode("z" * 12, bits=64)
except DecodeError as exc:
    print(exc)
```

`snowflakekit.parse` applies the same cap to decimal strings, and `SnowflakeIDStr` accepts
at most 20 digits and values up to `2**64 - 1`.

### Strict decoding

Several strings decode to one ID: extra leading zero digits (`"0001"` and `"1"`), either case
for `base36`, `base32` and `hex`, and the base32 look-alikes. That is friendly for typed input
but wrong when the text itself is a cache key, a uniqueness key or part of a permission check,
because two different strings then name the same ID. Use `strict=True` there. It accepts only
what `encode` would output: alphabet characters only (no other case, no aliases) and no
leading zero digit. With `bits=` the text must have exactly `width_for(bits)` characters, the
output of `encode(value, "auto", bits=bits)`.

```python
from snowflakekit import DecodeError, encoding

assert encoding.BASE62.decode("1", strict=True) == 1
assert encoding.BASE62.decode("00000000001", strict=True, bits=64) == 1
for text in ("0001", "ff"):
    codec = encoding.BASE62 if text == "0001" else encoding.BASE32
    try:
        codec.decode(text, strict=True)
    except DecodeError as exc:
        print(exc)
```

Decoding returns the integer only. To read the fields (time, worker, sequence) from it, use
`SnowflakeGenerator.parse` or `snowflakekit.parse` with the layout that issued the ID; see
[Layouts and presets](layouts.md).

## Command line

The CLI (`snowflakekit`, or `python -m snowflakekit`) wraps the same codecs.

```bash
snowflakekit encode 310931223683792896 --codec base62 --width auto   # 0My4EYZEdtI
snowflakekit decode 0My4EYZEdtI --codec base62                      # 310931223683792896

# --width auto pads to the width of a 64-bit ID; pass --bits for wider layouts
snowflakekit encode 1237940039285380274899124224 --codec base62 --width auto --bits 96

# inspect decodes encoded IDs too, with the layout that issued them
snowflakekit inspect 0My4EYZEdtI --codec base62 --preset twitter
snowflakekit inspect 0My4EYZEdtI --codec base62 --preset default
snowflakekit inspect 0My4EYZEdtI --codec base62 --from-env          # SNOWFLAKEKIT_* variables
```
