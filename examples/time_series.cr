# Ported from the Polars user guide, "Transformations > Time series".
#
# Prism keeps temporal values in Arrow's buffers: a `timestamp` column decodes to
# `Time` at the edges, the date-part accessors are `arrow-cr`'s `date_part`
# kernel, and the window functions (`shift`, `diff`, `rank`) are the *column's*,
# so a chunked frame and a single-chunk frame answer the same (Phases 37, 40, 42).
require "../src/prism"

include Prism::DSL

micros = 1_700_000_000_000_000_i64
day = 86_400_000_000_i64

# Crystal computes `Int32 * Int64` in the *left* operand's type, so a literal
# first would raise here; `day * 2` keeps the wide side. docs/coding-guidelines.md
# records the rule.
batch = Arrow::RecordBatch.from_columns({
  at:    Arrow::PrimitiveArray(Int64).from_values([micros, micros + day, micros + day * 2, micros + day * 3])
    .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)),
  value: Arrow::Int64Array.from_values([10_i64, 12_i64, 9_i64, 15_i64]),
})
df = Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2)])

puts "chunks: #{df.batches.size}"
puts "at decodes to: #{df["at"].to_a.first.class}"
puts "dates: #{df["at"].to_a.map { |value| value.as(Time).to_s("%Y-%m-%d") }}"

# --- date parts ---------------------------------------------------------
parts = df.select(
  col("at").year.alias("year"),
  col("at").month.alias("month"),
  col("at").day.alias("day"),
  col("at").weekday.alias("weekday"),
)
puts "years: #{parts["year"].to_a}"
puts "days: #{parts["day"].to_a}"
puts "weekdays: #{parts["weekday"].to_a}"

# --- filtering by a temporal predicate ---------------------------------
after = df.filter(col("at") >= lit(Time.utc(2023, 11, 15)))
puts "after the 15th: #{after["value"].to_a}"

# --- window functions ---------------------------------------------------
# `shift`/`diff` read the neighbouring row across chunk boundaries, and `rank`
# counts the whole column, so neither depends on how the frame is batched.
windowed = df.with_columns(
  previous: col("value").shift(1),
  change: col("value").diff,
  rank: col("value").rank,
)
puts "previous: #{windowed["previous"].to_a}"
puts "change: #{windowed["change"].to_a}"
puts "rank: #{windowed["rank"].to_a}"

# --- a moving average, spelled with a window and an aggregate ----------
# Polars: pl.col("value").rolling_mean(window_size=2). Prism has no rolling
# kernel, so the two-row window is a shift plus an arithmetic mean of the pair;
# a null window stays null.
moving = df.with_columns(
  smooth: ((col("value") + col("value").shift(1)).cast(Arrow::DataType.float64) / lit(2.0)),
)
puts "moving average: #{moving["smooth"].to_a}"
