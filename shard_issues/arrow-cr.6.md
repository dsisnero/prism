# `arrow-cr`: a millisecond duration materializes 1000x too small

## Status: open (2026-11-06)

Found while giving `Prism::Series` arithmetic (Phase 42): the expression
`date64 - date64` is a `Duration(Millisecond)` on both sides of the port, and
Prism materializes it 1000x too small.

`src/arrow/temporal_conversions.cr`:

```crystal
def self.as_duration_with_data_type(data_type : DataType, v : Int64) : Time::Span
  unit = data_type.time_unit || raise ArgumentError.new("Not a duration data type: #{data_type}")
  case unit
  when .second?      then Time::Span.new(seconds: v)
  when .millisecond? then Time::Span.new(nanoseconds: v * 1_000_i64)  # <-- microseconds
  when .microsecond? then Time::Span.new(nanoseconds: v * 1_000_i64)
  when .nanosecond?  then Time::Span.new(nanoseconds: v)
  else                    raise ArgumentError.new("Not a duration data type: #{data_type}")
  end
end
```

The millisecond branch scales like the microsecond branch, so one millisecond
becomes one microsecond. Seconds, microseconds and nanoseconds are right; only
`Duration(Millisecond)` is wrong, and it is wrong by exactly 1000x.

## Failure

```crystal
array = Arrow::PrimitiveArray(Int64)
  .from_values([86_400_000_i64]) # one day, in milliseconds
  .with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Millisecond))

array.value_as_duration(0)
# => 00:01:26.400000000   (86.4 seconds)
# expected 1.00:00:00
```

Reachable from Prism's public API without any cast: `date64 - date64` is a
millisecond duration (`arrow-cr`'s own `date_op`, mirrored by
`Prism::Coerce.arithmetic_plan`), so

```crystal
frame.with_column("elapsed", col("end_day") - col("start_day"))["elapsed"].to_a
```

printed `86.4s` for a one-day difference before Prism's workaround.

## Expected

`Time::Span.new(nanoseconds: v * 1_000_000_i64)` for the millisecond branch, so
the same physical second reads the same in all four units:

```text
Duration(s)   1          -> 1 s
Duration(ms)  1_000      -> 1 s
Duration(us)  1_000_000  -> 1 s
Duration(ns)  1_000_000_000 -> 1 s
```

`as_duration_with_data_type` is the only place the unit is applied, so a fix
there covers `PrimitiveArray#value_as_duration` and every consumer of it.

## Downstream (`prism`)

Prism works around it rather than patching `lib/`: `Prism::Values` scales the
value itself (`duration_value`, next to `collect_duration`) and names this report
in the comment. The workaround is pinned in two places:

- `spec/prism/values_spec.cr` extracts the same second from all four units.
- `spec/prism/temporal_arithmetic_spec.cr` pins `date64 - date64` as a
  millisecond duration whose values are one day apart.

When the kernel is fixed, `Values.duration_value` can delegate to
`value_as_duration` again and the two specs become the regression proof.
