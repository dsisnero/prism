# Ported from the Polars user guide, "Expressions > Missing data".
#
# The frame is built in three chunks on purpose: a strategy fill is the whole
# column's, so the nulls at the chunk boundary are filled from the neighbouring
# chunk rather than from nothing (see docs/polars-parity.md and Phase 39 in
# plans/plan.md).
require "../src/prism"

include Prism::DSL

batch = Arrow::RecordBatch.from_columns({
  id:    Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64]),
  value: Arrow::Int64Array.from_nullable([nil, 10_i64, nil, nil, 50_i64, nil]),
})
df = Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2), batch.slice(4, 2)])

puts "chunks: #{df.batches.size}"

# --- is_null: a boolean mask, not a filter --------------------------------
# Polars: df.select(pl.col("value").is_null())
puts "is_null: #{df.select(col("value").is_null.alias("null?"))["null?"].to_a}"

# --- fill_null with a value ----------------------------------------------
# A frame-wide fill only touches columns that can hold the value (Phase 30).
filled = df.fill_null(0)
puts "fill_null(0): #{filled["value"].to_a}"

# --- fill_null with a strategy -------------------------------------------
# `:forward` carries the last valid value down, `:backward` borrows the next one
# up; a leading (`:forward`) or trailing (`:backward`) null stays null.
forward = df.fill_null(strategy: :forward)
puts "fill forward: #{forward["value"].to_a}"

backward = df.with_column("value", col("value").fill_null(strategy: :backward))
puts "fill backward: #{backward["value"].to_a}"

# --- drop_nulls ----------------------------------------------------------
puts "rows before: #{df.row_count}"
puts "rows after drop_nulls: #{df.drop_nulls.row_count}"
puts "rows after drop_nulls(value): #{df.drop_nulls("value").row_count}"

# --- filtering on nulls --------------------------------------------------
# `filter` drops rows whose predicate is null, like Polars; `remove` keeps them.
kept = df.filter(col("value").is_null)
puts "null rows kept: #{kept["id"].to_a}"

# --- the same pipeline lazily -------------------------------------------
# The fill runs over the whole column first, so the rows kept by the filter are
# the filled ones; filtering first would leave the nulls with nothing to borrow.
lazy = df.lazy
  .with_column("value", col("value").fill_null(strategy: :forward))
  .filter(col("value") > lit(10_i64))
  .select("id", "value")
  .collect
puts "lazy rows: #{lazy["id"].to_a}"
puts "lazy values: #{lazy["value"].to_a}"
