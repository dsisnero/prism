# `arrow-cr`: the CSV reader costs ~1.4x a stdlib lexer plus the same builders

## Status: fixed upstream (2026-11-06)

The acceptance bar is met at the current pin, `arrow-cr` `fab3c36`: an all-Utf8
read is now **faster** than the stdlib lexer plus the same four builders rather
than 1.4x slower, and a typed read stays well inside `2x` of the all-Utf8 one.
The fix landed in two commits on `main` after the report:

- `59381cd` ("perf: stop copying every CSV field twice") — no `IO::Memory` per
  field, no duplicate UTF-8 validation pass, one `String` per cell at `flush`.
- `fab3c36` ("perf: build CSV strings from bytes, scan plain runs unchecked") —
  rows stay as byte slices instead of `Array(Array(String))`, the plain run
  between delimiters/quotes/terminators is scanned with an unchecked loop, the
  `Utf8`/`Utf8View` builders receive field slices directly (no per-cell `String`
  at all), and UTF-8 is validated by a non-allocating byte validator that keeps
  the pinned `Csv error: Encountered invalid UTF-8 data for line N and field M`
  message and row-major order.

Consumers see it after `shards update arrow-cr`; the pin this was re-measured at
is `fab3c36` (2026-11-06).

### Re-measured from Prism (2026-11-06)

`bench/csv_compare.cr`, a fresh 1e6-row x 4-column all-Utf8 file (21.0 MiB),
`--release`, best of five, Crystal 1.22.2, machine at load ~7 (so compare the
ratios, not the absolute milliseconds):

```text
arrow-cr reader, all-Utf8 schema                     373.6 ms
arrow-cr reader, typed schema (2 Int32, 1 Float64)   438.7 ms
stdlib CSV.parse + four StringArray builds           570.3 ms
ratio (reader / stdlib)                               0.66x   (bar: 1.25x)
ratio (typed / all-Utf8)                              1.17x   (bar: 2x)
```

The same comparison on Prism's own `make bench` file (`temp/bench/sales.csv`,
31.9 MiB, 1e6 rows x 4 columns, best of five) in the same session:

```text
Prism.read_csv(schema: all Utf8)                     439.8-447.7 ms
CSV.parse(File.read)                                  362.8 ms
four StringArray.from_nullable over parsed rows       329.0 ms
CSV.parse + four from_nullable (composed)             711.9-754.1 ms
ratio (reader / stdlib composed)                      0.62x
```

Both numbers are inside the bar, with room: the reader is ~1.5x *faster* than the
stdlib path it was measured against. The reason is the `fab3c36` change, not a
lexer trick — `CSV.parse` materialises every cell as a `String`, while the reader
now hands column builders byte slices, so the comparison is lexing *plus* a
columnar build against lexing into 4M `String`s.

The original report's stdlib absolute (277-310 ms) does not reproduce today: the
composed path measures 712-754 ms here, and its two halves alone measure 363 ms
and 329 ms. The bar is a ratio measured in the same process on the same bytes,
which is what the table above reports.

Correctness is unchanged and pinned where it was: Prism's CSV specs and
`spec/prism/io/roundtrip_spec.cr` are green at the new pin, and `arrow-cr`'s own
56-example CSV suite (including the new invalid-UTF-8 fixture) is green upstream.

### Reproducer

The comparison is checked in, so a later `shards update` can re-prove it:

```bash
crystal run --release bench/csv_compare.cr          # 1e6 rows
crystal run --release bench/csv_compare.cr 200000   # smaller, faster
```

It writes its own probe file (`temp/bench/read_csv_probe.csv`, deterministic, no
`Random`) and prints the three measurements and both ratios.

### Original report (2026-11-05)

## Failure

Reading a CSV is roughly 40% slower than it needs to be. On the same bytes, the
same four `StringArray`s come out **1.4x slower** through the reader than through
Crystal's stdlib `CSV` lexer plus the identical builders — so this is the
reader's per-cell path, not typed parsing: no dtypes are involved in the
comparison at all (`read_csv(path, schema: all_utf8)`).

Reproduce with the checked-in scenario (`make bench`, 1e6 rows x 4 columns,
31.9 MiB, best of five, Crystal 1.22.2, `--release`, Apple M4, machine load
~4.5):

```text
| write_csv                  | 229.8 | 231.8 | 1e6 rows, 4 columns       |
| read_csv (all columns)     | 445.1 | 452.1 | schema supplied           |
| read_csv (inferred)        | 797.9 | 813.0 | infer_rows=100, two passes |
```

The apples-to-apples comparison the report rests on, same file, all-Utf8 schema
so the reader does no type parsing (three runs, best of five each):

```text
arrow-cr reader, all-Utf8 schema                     511.9 / 519.7 / 524.3 ms
stdlib CSV.parse + the same four StringArray builds  356.3 / 358.8 / 376.9 ms
ratio                                                       1.39 - 1.46x
```

The stdlib side is a plain `CSV.parse(File.read(path))` (which materialises every
cell as a `String`) followed by four `Arrow::StringArray.from_nullable` builders
— i.e. *more* allocation than a streaming reader, and still faster.

## Where the time goes

`lib/arrow-cr/src/arrow/csv/reader.cr`, per field:

- `parse_record` (line 236) allocates an `IO::Memory` per field and copies the
  cell into it, then `fields << field.to_slice.dup` (lines 243, 255, 264, 292,
  299) copies it again — two allocations and two copies per cell before the
  array builders see anything. For 4M cells that is 4M `IO::Memory` objects and
  4M intermediate slices.
- `validate_utf8` (line 462) calls `String.new(bytes)` per cell **only to check
  `valid_encoding?`** and throws the `String` away — a third allocation per cell
  that is pure overhead in the common all-ASCII/UTF-8 case.
- `flush` (line 430) then maps every cell to `String.new(bytes)`, the fourth
  allocation, before `build_batch` parses what it needs.

Crystal's stdlib lexer scans into slices of the source buffer and allocates one
`String` per cell; nothing else. `arrow-rs` is not a fair reference here either —
its `arrow-csv` reader delegates lexing to the `csv` crate, so this port wrote
its own and inherited the cost.

## Expected

Within ~1.25x of the stdlib lexer plus the same builders for the all-Utf8 case,
which is the acceptance bar for "the reader is not the bottleneck". The typed
read should stay within ~2x of the all-Utf8 read (parsing is real work).

## Suggested fix

1. Parse into slices of the fed buffer instead of an `IO::Memory` per field:
   `parse_record` already scans `@buffer` byte by byte, so it can record
   `(start, len)` per field and slice once, with the existing `dup` at
   end-of-batch if the buffer must not be retained. (Alignment with upstream's
   `csv` crate is not lost — the crate also yields borrowed slices.)
2. Validate UTF-8 on the bytes directly (`String.new(bytes).valid_encoding?`
   only when the buffer has a non-ASCII byte, or with a byte-wise validator),
   instead of materialising a throwaway `String` per cell.
3. Reuse the `fields` array and its `Bytes` across records (`clear` + refill)
   so a batch does not allocate 4M small objects.

Correctness must not move: the CSV specs in `spec/arrow/csv/` (delimiters,
quotes, escaped quotes, multi-line fields, comments, truncated rows, `header`
and `header_validation`) and the round-trip oracle in Prism
(`spec/prism/io/roundtrip_spec.cr`) are the acceptance tests for the rewrite.

## Prism side (why this is not fixed here)

A stdlib-lexed fast path was measured and declined
([§17 of the plan](../plans/plan.md)): the typed half is `arrow-cast`'s parsers
(dates, times, timestamps with units and timezones, durations, intervals,
decimals), which are exactly what makes `read_csv(schema:)` round-trip exactly,
and `CSV.parse` materialises every cell where the reader streams
`batch_size`-row chunks. A second reader inside Prism would be one more thing to
keep aligned with Arrow's semantics; the fix belongs in the `arrow-cr` lexer.

`batch_size` was ruled out first as a cheaper explanation: 1k/4k/16k/64k/256k
all land within noise (756-895 ms on the 17 MiB probe file), so a Prism-side
default change does not recover it.

## History

Measured while closing Prism's IO round-trip oracle (Phase 32) and the CSV
schema-by-name fix (Phase 33). The CSV writer is *not* part of this report:
`write_csv` measured 229.8 ms here against 251-500 ms for a stdlib builder fed
pre-formatted cells, i.e. a wash.
