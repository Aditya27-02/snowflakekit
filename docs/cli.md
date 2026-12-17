---
title: Command-line guide
description: Generate, inspect and encode snowflakekit IDs and use the CLI's JSON output in scripts.
---

# Command-line guide

After installing snowflakekit, run `snowflakekit --help`. You can also use
`python -m snowflakekit` with the same commands and options.

| Command | Inputs and options | Output with `--json` |
| --- | --- | --- |
| `generate` | `-n N` (default 1, minimum 1); `--worker-id` and `--node-id` (default 0); optional `--encoding CODEC`; layout options below | Array of objects with a decimal string `id`; `encoded` is added when you request a codec |
| `inspect` | One or more IDs, explicit layout options, and optional `--codec CODEC` for encoded inputs | Array of objects with string `id`, Unix `timestamp_ms`, UTC ISO datetime in `datetime`, and numeric `node_id`, `worker_id` and `sequence` |
| `layout` | Optional layout options below | One object with the bit segments, epoch, time unit, capacity, lifetime, safe storage limits and warnings |
| `encode` | Decimal integer and required `--codec CODEC`; optional `--width N\|auto` and `--bits BITS` (default 64; used by auto width) | Not supported. Prints one encoded string |
| `decode` | Encoded text and required `--codec CODEC` | Not supported. Prints one decimal integer |

Without `--json`, `generate` prints one value per line, `inspect` prints a labeled
block per ID, and `layout` prints a human-readable report. The schema keeps IDs as
strings because some Snowflake IDs cannot be represented exactly as JSON numbers
in JavaScript. Keep them as strings when extracting IDs with `jq`.

## Match the producer's layout

An ID is an integer, not a record of the bit widths, time unit, or epoch that produced it.
Using the wrong settings may return plausible-looking fields that are still wrong.
For the default `SnowflakeConfig()`, inspect with `--preset default` explicitly.
For other IDs, use the producer's exact settings, including its custom epoch if any.

- Use `--preset NAME` or `--from-env [PREFIX]` as a configuration source, not both.
  The default prefix for the latter is `SNOWFLAKEKIT_`.
- Layout flags: `--epoch-ms`, `--time-unit-ms`,
  `--time-bits`, `--node-bits`, `--worker-bits`, `--sequence-bits`, and
  `--unsigned`. Flags override the corresponding settings; some presets need
  an epoch explicitly. See [Layouts and presets](layouts.md).
- A codec changes text representation, not the layout. Use the same codec to
  inspect an encoded ID. See [Encodings](encodings.md).
- For concurrent generators, choose separate IDs as described in
  [Worker IDs](worker-ids.md). The following examples use only one generator.

## Shell examples

Use `jq` to extract the latest values without turning long IDs into numbers:

```bash
id=$(snowflakekit generate --preset default --worker-id 3 --json | jq -er '.[0].id')
snowflakekit inspect --preset default --json "$id" | jq '.[0] | {id, datetime, worker_id}'
snowflakekit layout --preset default --json | jq '{total_bits, segments, warnings}'
```

Use the same codec to inspect an encoded ID or recover its original decimal form:

```bash
text=$(snowflakekit encode 310931223683792896 --codec base62 --width auto)
snowflakekit decode "$text" --codec base62
snowflakekit inspect --preset default --codec base62 --json "$text" | jq -r '.[0].id'
```

For storage checks, use `layout --json` and check `fits_int64_signed` or
`js_safe`. Date limits are ISO strings or `null`; durations are strings,
not numbers. For flag validation and command-specific details, use
`snowflakekit COMMAND --help`. Exit codes are 0 for success, 1 for invalid
values, and 2 for command usage errors.
