# Arrow, CSV, IPC and Parquet recipes, runnable on its own.
#
#     crystal run examples/interop.cr
#
# These are the Prism-level ports of the recipes in `arrow-cr`'s Crystal API
# guide and examples README and `parquet-cr`'s runnable examples: build columns,
# inspect them, and move a frame through the three formats. Writes under
# `temp/` (gitignored), so no fixture files are needed. The `...:` markers feed
# `spec/examples_spec.cr`.
require "../src/prism"

include Prism::DSL

dir = "temp/examples"
Dir.mkdir_p(dir)

# --- Building columns -------------------------------------------------------
# `from_values` declares a non-null column; `from_nullable` accepts nil and
# declares one that may hold nulls. A builder is the string equivalent when the
# rows arrive in a loop. `Arrow.array` infers the dtype from the Crystal type,
# so the width is explicit when it matters.
readings = Arrow::Float32Array.new([1.5_f32, nil, 3.0_f32])
labels = Arrow::StringBuilder.build do |builder|
  builder << "sensor-a" << nil << "sensor-b"
end
frame = Prism.from_columns({reading: readings, label: labels})
counts = Arrow.array([1_i64, 2_i64, 3_i64])

puts "rows: #{frame.row_count}"
puts "columns: #{frame.column_names.join(", ")}"
puts "missing column: #{frame["missing"]?.inspect}"
puts "Arrow.array dtype: #{counts.data_type}"
puts "label projection: #{frame[["label"]].column_names.join(", ")}"

# Stacking chunks unions nullability: a chunk with no nulls still fits the
# nullable column the other chunk declares.
loose = Prism.from_columns({
  reading: Arrow::Float32Array.from_nullable([1.5_f32, nil]),
})
strict = Prism.from_columns({
  reading: Arrow::Float32Array.from_values([2.5_f32]),
})
chunked = Prism.from_batches([strict.to_arrow, loose.to_arrow])
puts "stacked rows: #{chunked.row_count}, nullable: #{chunked.schema.fields[0].nullable?}"

# --- What a column answers --------------------------------------------------
# `size` counts rows, `count` counts non-null rows; `to_a` materializes Crystal
# values and `to_arrow` hands back the Arrow buffers untouched.
series = frame["reading"]
puts "size: #{series.size}, non-null: #{series.count}, nulls: #{series.null_count}"
puts "values: #{series.to_a.inspect}"
puts "arrow values: #{Prism::Values.extract(series.to_arrow).inspect}"
puts "outside the column: #{series[9]?.inspect}"

# A per-value transform lives on the Arrow array, so cast to its typed array; a
# column-wide one is an expression (`col("reading") * lit(2)`), which stays
# inspectable.
doubled = series.to_arrow.as(Arrow::Float32Array).map { |value| value * 2 }
puts "doubled: #{Prism::Values.extract(doubled).inspect}"

puts "distinct: #{series.unique.to_a.inspect}, distinct count: #{series.n_unique}"

# Membership follows Polars: a null cell stays null unless `nulls_equal` makes
# it a value. Arrow's raw `is_in` returns a non-null mask instead.
puts "member: #{frame["reading"].is_in([1.5_f32]).to_a.inspect}"
puts "member nulls: #{frame["reading"].is_in([1.5_f32], nulls_equal: true).to_a.inspect}"

# A boolean Series is a mask; null mask bits drop their row, like a null
# expression predicate.
masked = frame.filter(frame["reading"] > 1.0_f32)
puts "mask rows: #{masked.row_count}"

# --- CSV --------------------------------------------------------------------
csv_path = "#{dir}/interop.csv"
frame.write_csv(csv_path)
back = Prism.read_csv(csv_path)
puts "csv rows: #{back.row_count}, dtypes: #{back.dtypes.values.map(&.to_s).join(", ")}"

# Inference guesses from the first `infer_rows` records; `infer_rows: 0` reads
# every column as text, which is the safe choice for messy input.
as_text = Prism.read_csv(csv_path, infer_rows: 0)
puts "csv as text: #{as_text.dtypes.values.map(&.to_s).uniq!.join(", ")}"

schema = Arrow::Schema.new([
  Arrow::Field.new("reading", Arrow::DataType.float32, true),
  Arrow::Field.new("label", Arrow::DataType.utf8, true),
])
typed = Prism.read_csv(csv_path, schema: schema)
puts "csv with schema: #{typed.dtypes["reading"]}"

# CSV to Parquet is the dependency's `parquet-fromcsv` workflow, in two calls.
Prism.read_csv(csv_path).write_parquet("#{dir}/from_csv.parquet")

# --- Arrow IPC ---------------------------------------------------------------
# The file format has a footer (random access); the stream format is
# append-only. Prism writes one batch per chunk and reads either back the same.
ipc_file = IO::Memory.new
Prism.write_ipc(ipc_file, frame)
ipc_file.rewind
puts "ipc file rows: #{Prism.read_ipc(ipc_file).row_count}"

ipc_stream = IO::Memory.new
Prism.write_ipc(ipc_stream, frame, stream: true)
ipc_stream.rewind
puts "ipc stream rows: #{Prism.read_ipc(ipc_stream, stream: true).row_count}"

# --- Parquet ----------------------------------------------------------------
# `row_group_size` caps rows per group so a reader has something to prune;
# compression and statistics default to Polars' choices (zstd, on).
path = "#{dir}/interop.parquet"
frame.write_parquet(
  path,
  compression: :zstd, compression_level: 3,
  row_group_size: 1, statistics: true,
)
puts "parquet rows: #{Prism.read_parquet(path).row_count}"

# Projection and predicate reach the reader: `reading` is decoded for the
# filter, then dropped from the result.
projected = Prism.read_parquet(
  path,
  columns: ["label"],
  predicate: col("reading") > lit(1.0),
)
puts "parquet projection: #{projected.column_names.join(", ")}"
puts "parquet filtered rows: #{projected.row_count}"

limited = Prism.read_parquet(path, limit: 1, offset: 1, batch_size: 1)
puts "parquet window rows: #{limited.row_count}, chunks: #{chunk_count(limited)}"

# A Parquet reader virtual column (`row_number`) is `with_row_index` in Prism.
ranked = frame.with_row_index.select("index", "reading")
puts "row index: #{ranked["index"].to_a.inspect}"

# --- The lazy plan ----------------------------------------------------------
# The same filter and projection as a plan; `explain` shows what the optimizer
# pushed into the scan.
plan = Prism.scan_parquet(path)
  .filter(col("reading") > lit(1.0))
  .select("label")
puts "plan pushed predicate: #{plan.explain.includes?("predicate: gt(col:reading,lit:1.0)")}"
puts "plan rows: #{plan.collect.row_count}"

# --- Display and metadata ---------------------------------------------------
# `to_s` is the same aligned table `puts` prints, and field metadata survives
# the frame (here through `from_arrow` and `select`).
source = Arrow::Field.new(
  "reading", Arrow::DataType.float32, true,
  Arrow::Metadata.new({"unit" => "celsius"}),
)
with_meta = Prism.from_arrow(
  Arrow::RecordBatch.try_new(
    Arrow::Schema.new([source]),
    [readings.as(Arrow::ArrayBase)],
  )
)
puts "display: #{with_meta.to_s.includes?("reading")}"
puts "batch display: #{Arrow.pretty_format_batches([with_meta.to_arrow]).includes?("reading")}"
puts "metadata: #{with_meta.select("reading").to_arrow.schema.fields[0].metadata["unit"]?}"

private def chunk_count(frame : Prism::DataFrame) : Int32
  count = 0
  frame.each_batch { |_| count += 1 }
  count
end
