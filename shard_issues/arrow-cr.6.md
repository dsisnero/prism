# `arrow-cr`: `arrow-cast` has no wrapping cast, so `CastOptions::Overflowing` cannot be ported

## Status: open (filed 2026-11-20)

Prism exposes two of Polars' three cast modes — `strict: true` (raise) and
`strict: false` (null) — and cannot expose the third, `CastOptions::Overflowing`
(wrap), because neither `arrow-cast` nor this port has a wrapping mode. The
request is a third option on `Arrow.cast`, not a change to any existing one.

## Failure

`Arrow::CastOptions` carries one behavioural flag, `safe`, which is upstream
`arrow-cast`'s `CastOptions::safe`:

```crystal
struct CastOptions
  getter? safe : Bool
  getter format_options : FormatOptions
end
```

Its two settings cover "refuse" and "null", never "wrap":

```text
safe Int64 -> Int8 (300, 128, -1)       -> [nil, nil, -1]
safe: false Int64 -> Int8 (300, 128, -1) -> ArrowError: Can't cast value 300 to type Int8
Polars Overflowing would give          -> [44, -128, -1]
```

Reachable through Prism's public API today: no third spelling exists.

```crystal
frame.cast({"v" => Arrow::DataType.int8})
# Prism::DtypeError: cannot cast column "v" from Int64 to Int8: 1 of 1 values do
# not fit and would become null (e.g. 300)

frame.cast({"v" => Arrow::DataType.int8}, strict: false)["v"].to_a # => [nil]
```

## Upstream behaviour (researched, not guessed)

- **`arrow-rs` / `arrow-cast`**: `CastOptions` has `safe` (and temporal string
  `format_options`) only. Integer narrowing either errors (`safe: false`) or nulls
  out unfit values (`safe: true`). There is no C++-style `allow_int_overflow`
  equivalent in the exposed API.
- **`apache/arrow` C++**: `CastOptions` has `allow_int_overflow`,
  `allow_time_truncate`, `allow_float_truncate`. `allow_int_overflow` is the
  wrapping mode.
- **Polars**: `CastOptions::Overflowing` sets the compute kernel's `wrapped` flag.
  For primitive numeric casts it wraps integer→integer narrowing (`300` to `Int8`
  is `44`, `128` is `-128`, `-1` to `UInt8` is `255`) and, like `NonStrict`, skips
  the strict failure check. Its float→integer path is passed the non-wrapping
  options, so the flag is a kernel option rather than a blanket rule.

## Why Prism does not hand-roll it

The wrap is a property of the cast kernel, and Prism's rule is that Arrow
semantics live in `arrow-cr` (principle 1) with no per-row Crystal loop in a
node. The value-level part is genuinely easy in Crystal — checked `to_i8` raises
`OverflowError`, unchecked `to_i8!` wraps, and it wraps to exactly Polars'
answers (`300` → `44`, `128` → `-128`, `(-1).to_u8!` → `255`, all verified on
Crystal 1.22.3) — so the objection is not "the arithmetic is hard", it is:

- it would be a Crystal value loop over every row, the one thing the expression
  layer exists to avoid, multiplied across four cast surfaces;
- the bang conversions would be **wrong for float sources**: Polars passes
  non-wrapping options on its float→integer path, so `300.7` must not become
  `44`; Crystal's `to_i8!` on a float truncates and then wraps (`300.7` → `-16`
  at the pin), so the loop would have to special-case the source dtype;
- decimal casts are `Int128`/`I256` storage rather than `Int::Primitive`, so the
  per-width rule reappears there.

So the item stays in the plan's §17 as upstream-blocked rather than worked around
here.

## Requested

Either of these, whichever fits the port's shape:

1. `Arrow::CastOptions.new(safe: true, wrap: true)` (or `allow_int_overflow:`)
   threading a wrapping arm through `cast_numeric`'s narrowing path, matching
   C++'s `allow_int_overflow`; or
2. a primitive `Arrow.bitcast(array, target)` (reinterpret the low bits, no value
   checking) that Prism can compose into a wrapping cast per width.

Option 1 is the smaller change and the one Polars models; option 2 is more
generally useful (it is also what a row-encoded key would use).

## What Prism will do when this lands

Add `overflowing: true` (or `mode: :wrap`) beside `strict:` on the four cast
surfaces — `DataFrame#cast` (both forms), `LazyFrame#cast`, `Series#cast` and
`Expr#cast` — routed to the new kernel option, and give `Cast#nullable?` the
operand's flag back: a wrapping cast never invents a null. The red state is one
`spec/prism/cast_strict_spec.cr`-shaped file per surface; the three-mode table
(`strict`, `non-strict`, `wrap`) belongs in `docs/polars-parity.md` beside the
existing `strict: false` note.
