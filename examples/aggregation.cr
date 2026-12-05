# Ported from the Polars user guide, "Expressions > Aggregation".
#
# Prism's `group_by` keeps discovery order by default (`maintain_order: true`),
# where Polars leaves the order unspecified, and every aggregate is one pass over
# contiguous group ranges (Phase 15).
require "../src/prism"

include Prism::DSL

df = Prism.from_columns({
  region: Arrow::StringArray.from_values(["west", "east", "west", "east", "west"]),
  qty:    Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
  price:  Arrow::Float64Array.from_nullable([10.0, 20.0, 30.0, nil, 50.0]),
})

# --- one aggregate per column, named ---------------------------------------
grouped = df.group_by("region").aggregate(
  rows: col("qty").count_all,
  present: col("price").count,
  total_qty: col("qty").sum,
  mean_price: col("price").mean,
  best_price: col("price").max,
)
puts "grouped names: #{grouped.column_names.join(",")}"
puts "grouped regions: #{grouped["region"].to_a}"
puts "grouped qty: #{grouped["total_qty"].to_a}"
puts "grouped rows: #{grouped["rows"].to_a}"

# --- the one-call aggregates ---------------------------------------------
# Polars: df.group_by("region").sum() — Prism keeps the input column names and
# only aggregates columns the aggregate can take.
puts "one-call sum qty: #{df.group_by("region").sum("qty")["qty"].to_a}"
puts "one-call mean price: #{df.group_by("region").mean("price")["price"].to_a}"

# --- sorted groups instead of discovery order ---------------------------
sorted = df.group_by("region", maintain_order: false).aggregate(total: col("qty").sum)
puts "sorted regions: #{sorted["region"].to_a}"

# --- a window inside an aggregate is per group --------------------------
# `col("qty").shift(1)` answers for a row using the row before it *inside the
# group* (Phase 43), so each group's first row contributes null and the sum is
# the group's shifted total.
shifted = df.group_by("region").aggregate(shifted_qty: col("qty").shift(1).sum)
puts "shifted qty: #{shifted["shifted_qty"].to_a}"

# --- null keys ----------------------------------------------------------
with_nulls = Prism.from_columns({
  region: Arrow::StringArray.from_nullable(["east", nil, "east"]),
  qty:    Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64]),
})
puts "null keys first: #{with_nulls.group_by("region").aggregate(total: col("qty").sum)["total"].to_a}"
puts "null keys dropped: #{with_nulls.group_by("region", null_keys: :drop).aggregate(total: col("qty").sum)["total"].to_a}"
