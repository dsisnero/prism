# Ported from the Polars user guide, "Transformations > Joins" and
# "Transformations > Concatenation".
#
# Prism's join keeps one row per left row for `:left`/`:outer`, suffixes the
# right side's clashing columns, and marks the side that can be missing nullable;
# `Prism.concat` stacks rows and unions nullability (Phase 48).
require "../src/prism"

include Prism::DSL

customers = Prism.from_columns({
  id:   Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64]),
  name: Arrow::StringArray.from_values(["ann", "bob", "cy"]),
})
orders = Prism.from_columns({
  id:    Arrow::Int64Array.from_values([1_i64, 1_i64, 3_i64, 4_i64]),
  total: Arrow::Float64Array.from_values([10.0, 15.0, 30.0, 40.0]),
})

puts "inner rows: #{customers.join(orders, on: "id").row_count}"

left = customers.join(orders, on: "id", how: :left)
puts "left rows: #{left.row_count}"
puts "left names: #{left.column_names.join(",")}"

outer = customers.join(orders, on: "id", how: :outer)
puts "outer rows: #{outer.row_count}"
puts "outer ids: #{outer["id"].to_a}"

# `:semi`/`:anti` keep left rows by whether a match exists, without adding the
# right side's columns (Polars' `join(how="semi"/"anti")`).
puts "semi rows: #{customers.join(orders, on: "id", how: :semi).row_count}"
puts "anti rows: #{customers.join(orders, on: "id", how: :anti).row_count}"

# A clashing column is suffixed rather than lost.
suffixed = customers.join(
  Prism.from_columns({
    id:   Arrow::Int64Array.from_values([1_i64]),
    name: Arrow::StringArray.from_values(["ANN"]),
  }),
  on: "id",
)
puts "suffixed names: #{suffixed.column_names.join(",")}"

# --- concatenation -------------------------------------------------------
# Vertical: same names and dtypes, and nullability is unioned — a computed
# non-null column can be stacked onto the same column read from a file.
nonnull = Prism.from_columns({v: Arrow::Int64Array.from_values([1_i64, 2_i64])})
nullable = Prism.from_columns({v: Arrow::Int64Array.from_nullable([3_i64, nil])})
stacked = Prism.concat([nonnull, nullable])
puts "concat rows: #{stacked.row_count}"
puts "concat nullable: #{stacked.schema.field_with_name("v").nullable?}"
puts "concat values: #{stacked["v"].to_a}"

# Horizontal: columns side by side, row counts must match and names must not clash.
side_by_side = customers.hstack(Prism.from_columns({score: Arrow::Float64Array.from_values([1.0, 2.0, 3.0])}))
puts "hstack names: #{side_by_side.column_names.join(",")}"
