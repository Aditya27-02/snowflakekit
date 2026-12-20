# Compiling the generator and sequencer with mypyc

Keep the pure-Python wheel. A native prototype makes single-ID calls cheaper,
particularly with a wide sequence, but changes observable behaviour and needs
a separate wheel for each platform and CPython ABI. The experiment compiles
only `runtime.generator` and `runtime.sequencer`; nothing in the release build
changes.

## Measurements

Source: `9b10c47`; CPython 3.13.14, mypy/mypyc 2.5.0, GCC 15.2.0,
Linux x86-64, Ryzen 9 270. Times are median nanoseconds per ID across nine
fresh processes per wheel, alternating order on one logical CPU. Each case
warms up with 20,000 IDs, then measures 200,000 through the synchronous public
API with a static worker ID and the system clock. There is no provider I/O.

| Layout | Call | Python | Compiled |
| --- | --- | ---: | ---: |
| Default | `next_id()` | 376 | 244 |
| Default | `next_ids(1000)` | 245 | 245 |
| 18-bit sequence | `next_id()` | 382 | 112 |
| 18-bit sequence | `next_ids(1000)` | 10.4 | 9.4 |

The compiled default single call hits the 4,096-IDs-per-millisecond sequence
limit (about 244 ns/ID); the 18-bit row shows the single-call speedup before
that limit takes effect: 382 to 112 ns/ID. The wider layout moves this limit; it isn't a like-for-like change
to the number of available worker IDs. Compare wheel columns within each row.

A clean build with build dependencies already installed took 0.24 s and
produced 148,423 bytes with the usual Hatchling build (`py3-none-any`).
The prototype took 7.59 s and produced 593,606 bytes
(`cp313-cp313-linux_x86_64`). These are single local builds with different
backends, not estimates for building or distributing a full release matrix.

## What worked and what didn't

- As compiled without annotations, constructing a generator fails: the
  at-fork registry holds a weak reference to an object that doesn't support
  one. The prototype opts the generator into mypyc weak references; it does
  not remove the registry or change fork behaviour to obtain a timing.
- Both wheels produced the same SHA-256 for 16,000 IDs with a fixed clock
  and mixed single/batch calls. The installed pure wheel passed 365 runtime
  tests (3 skipped); the prototype passed 363 (3 skipped). Its warnings
  pointed at the asyncio runner instead of the caller in one test, and an
  instance method was read-only in a test that patches it. This is not a
  drop-in replacement, even when the generated IDs match.
- On CPython 3.14.9t the prototype built a `cp314-cp314t-linux_x86_64`
  wheel. The GIL stayed disabled after import and generation. Eight threads
  sharing one generator returned 40,000 distinct IDs, and the deterministic
  digest matched. This is a smoke test, not full free-threaded conformance.
  On 3.13.17t the pure wheel ran; installing this compiler toolchain failed:
  the PyO3 version used to build mypy's `ast-serialize` dependency rejects
  free-threaded CPython below 3.14. No 3.13t native result was measured.

## Reproduce on Linux

Use a disposable checkout. Keep the benchmark process outside both source
trees so the installed wheel, not a checkout, is imported. From the repo root:

```bash
root=$PWD
work=$(mktemp -d)
git archive HEAD | tar -x -C "$work"
uv venv --python 3.13 "$work/venv"
py="$work/venv/bin/python"
uv pip install -p "$py" mypy==2.5.0 setuptools==84.2.1 wheel==0.48.0 \
    hatchling==1.33.0 build==1.6.1
cd "$work"
"$py" -m build --no-isolation --wheel --outdir pure-dist

# These files and the decorator are for the disposable experiment only.
printf '[mypy]\nignore_missing_imports = True\nfollow_imports = silent\n' > bench-mypy.ini
sed -i '/^class SnowflakeGenerator:/i from mypy_extensions import mypyc_attr\n\n@mypyc_attr(weakrefs=True)' snowflakekit/runtime/generator.py
cat > setup.py <<'PY'
from setuptools import find_packages, setup
from mypyc.build import mypycify
setup(
    packages=find_packages(include=["snowflakekit", "snowflakekit.*"]),
    ext_modules=mypycify(["--config-file", "bench-mypy.ini",
                          "snowflakekit/runtime/sequencer.py",
                          "snowflakekit/runtime/generator.py"]),
)
PY
"$py" setup.py bdist_wheel --dist-dir native-dist
mkdir pure-wheel native-wheel
unzip -q pure-dist/*.whl -d pure-wheel
unzip -q native-dist/*.whl -d native-wheel
cd "$work/venv"
for i in {1..9}; do
    wheels=(pure native)
    if ((i % 2 == 0)); then wheels=(native pure); fi
    for wheel in "${wheels[@]}"; do
        echo "$wheel"
        # Optionally pin the same CPU with taskset -c as in the measurements.
        PYTHONPATH="$work/$wheel-wheel" "$py" "$root/benchmarks/mypyc_probe.py"
    done
done
```

Each line of JSON includes per-scenario timings and the digest. Repeat the
build in a fresh checkout with `--python 3.14t` to test that ABI separately;
do not load a conventional CPython binary into a free-threaded interpreter.
