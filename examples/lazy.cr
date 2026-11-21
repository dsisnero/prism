# Ported from the Polars user guide, "Lazy API > Using" and
# "Lazy API > Optimizations > Query plan".
#
# Nothing is read until `#collect`. `#explain` shows the optimized plan, which is
# how the pushdowns (projection, predicate, slice) are observable rather than
# assumed — the same role as Polars' `.explain()`.
require "../src/prism"

include Prism::DSL

Dir.mkdir_p("temp")
path = "temp/lazy_example.parquet"

source = Prism.from_columns({
  region: Arrow::StringArray.from_values(["east", "west", "east", "west", "east"]),
  price:  Arrow::Float64Array.from_values([10.0, 20.0, 30.0, 40.0, 50.0]),
  qty:    Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
})
Prism.write_parquet(path, source, row_group_size: 2)

# A lazy pipeline is a plan value: nothing has been read yet. (A plan is
# immutable, so there is no in-place `sort_by!` to call; the ameba warning below
# is a false positive on a value-returning chain.)
lazy = Prism.scan_parquet(path)
  .filter(col("price") > lit(15.0))
  .select("region", "qty")
  # ameba:disable Performance/ChainedCallWithNoBang
  .sort_by("qty", order: :desc)
  .head(2)

puts "lazy pending: #{lazy.is_a?(Prism::LazyFrame)}"

# `explain` lists what reached the scan: the predicate and the projection.
puts "--- optimized plan ---"
puts lazy.explain

collected = lazy.collect
puts "collected rows: #{collected.row_count}"
puts "collected qty: #{collected["qty"].to_a}"

# --- the same three verbs eagerly ---------------------------------------
# The eager spelling materializes the projections and the predicate per chunk;
# the rows are identical, which is what the parity table in the specs pins.
eager = source
  .filter(col("price") > lit(15.0))
  .select("region", "qty")
  # ameba:disable Performance/ChainedCallWithNoBang
  .sort_by("qty", order: :desc)
  .head(2)
puts "eager qty: #{eager["qty"].to_a}"

# --- pushdown is refused when it would change semantics -----------------
# A predicate that reads neighbouring rows cannot run inside the reader (Phase
# 41), so it stays a `Filter` above the scan instead of becoming a scan predicate.
window_lazy = Prism.scan_parquet(path).filter(col("qty").shift(1) > lit(2_i64))
puts "window predicate on the scan: #{window_lazy.explain.includes?("predicate:")}"
puts "window filtered qty: #{window_lazy.collect["qty"].to_a}"
