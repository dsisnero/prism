# Ported from the Polars user guide, "Expressions" chapters: basic operations,
# expression expansion, casting and strings.
#
# The mapping is the one in docs/polars-parity.md: a *context* (`select`,
# `with_columns`, `filter`) is a verb, an *expression* is a value built from
# `col(...)`, and a literal is folded into the column's dtype on the way in, so
# `col("a") + 1` stays `Int64`.
require "../src/prism"

include Prism::DSL

df = Prism.from_columns({
  a:    Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64]),
  b:    Arrow::Float64Array.from_values([4.0, 5.0, 6.0]),
  name: Arrow::StringArray.from_values(["alpha", "beta", "gamma"]),
})

# --- select: a projection of computed expressions -----------------------------
# Polars: df.select((pl.col("a") + pl.col("b")).alias("sum"), ...)
selected = df.select(
  (col("a") + col("b")).alias("sum"),
  (col("a") * 2).alias("double"),
)
puts "select rows: #{selected.row_count}"
puts "select sums: #{selected["sum"].to_a}"
puts "select doubles: #{selected["double"].to_a}"

# --- with_columns: keep every column, add or replace -------------------------
# Named arguments are the Crystal spelling of Polars' keyword list.
enriched = df.with_columns(
  total: col("a") + col("b"),
  label: col("name").str_to_uppercase,
)
puts "with_columns names: #{enriched.column_names.join(",")}"
puts "with_columns labels: #{enriched["label"].to_a}"

# --- expression expansion ----------------------------------------------------
# Polars builds many outputs from one expression; Prism spells each output as an
# alias, and the two share the single evaluation of `col("a")`.
expanded = df.select(
  col("a").alias("a_original"),
  (-col("a")).alias("a_negated"),
  (col("a") % 2).alias("a_parity"),
)
puts "expansion negated: #{expanded["a_negated"].to_a}"
puts "expansion parity: #{expanded["a_parity"].to_a}"

# --- casting -----------------------------------------------------------------
# Strict by default: a lossy cast raises `Prism::DtypeError` naming the column.
# `strict: false` is Polars' `strict=False` and nulls the unfit value instead.
casted = df.with_column("a_float", col("a").cast(Arrow::DataType.float64))
puts "cast dtype: #{casted.dtypes["a_float"]}"
puts "cast values: #{casted["a_float"].to_a}"

# --- strings -----------------------------------------------------------------
# Byte length (`str.len_bytes`), a literal predicate, a regex, a slice, and the
# Unicode-aware transforms — the same split docs/polars-parity.md documents.
strings = df.select(
  col("name").str_length.alias("len"),
  col("name").str_contains("a").alias("has_a"),
  col("name").matches("^a").alias("starts_a"),
  col("name").str_slice(0, 3).alias("prefix"),
)
puts "string lengths: #{strings["len"].to_a}"
puts "string has_a: #{strings["has_a"].to_a}"
puts "string regex: #{strings["starts_a"].to_a}"
puts "string prefixes: #{strings["prefix"].to_a}"
