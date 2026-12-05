# Working with Arrow, CSV, IPC and Parquet

Prism does not wrap Arrow, it holds it: `Prism::DataFrame` is one `Arrow::Schema`
plus `Array(Arrow::RecordBatch)`, every column is an Arrow array, and `#to_arrow`
hands the batch back. That means the recipes in [`arrow-cr`](https://github.com/dsisnero/arrow-cr)'s
[Crystal API guide](https://github.com/dsisnero/arrow-cr/blob/main/docs/crystal-api.md) and
[examples](https://github.com/dsisnero/arrow-cr/blob/main/examples/README.md), and in
[`parquet-cr`](https://github.com/dsisnero/parquet-cr)'s
[runnable examples](https://github.com/dsisnero/parquet-cr/blob/main/README.md),
mostly keep working — you just call them on a `Series` or a batch instead of a
bare array.

This page ports the recipes that have a Prism-level answer, and names the ones
that stay with the dependency on purpose. Every snippet below is exercised by
[`examples/interop.cr`](../examples/interop.cr) (`PRISM_EXAMPLE_SPECS=1 make test`).

## Building a column

```crystal
require "prism"
include Prism::DSL

# `new`/`from_nullable` accept nil; `from_values` rejects it.
readings = Arrow::Float32Array.new([1.5_f32, nil, 3.0_f32])
labels = Arrow::StringBuilder.build do |builder|
  builder << "sensor-a" << nil << "sensor-b"
end

frame = Prism.from_columns({reading: readings, label: labels})
```

| Builder | Nulls | Dtype |
| --- | --- | --- |
| `Arrow::Int64Array.from_values([1_i64])` | rejected | `Int64` |
| `Arrow::Int64Array.from_nullable([1_i64, nil])` | accepted | `Int64` |
| `Arrow::Float32Array.new([1.5_f32, nil])` | accepted | `Float32` |
| `Arrow.array([1_i64, 2_i64])` | accepts a nilable element type | from the **static** Crystal type: `1` is `Int32`, `1_i64` is `Int64` |

`from_nullable`/`new` only declare a nullable field when a value really is null
(`Arrow::RecordBatch.from_columns` infers the flag from the data), so two chunks
of one column can disagree — one that happens to hold no nulls says non-null.
A frame **unions** those flags when it stacks chunks, frames or `concat`, so:

```crystal
loose  = Prism.from_columns({v: Arrow::Int64Array.from_nullable([1_i64, nil])})
strict = Prism.from_columns({v: Arrow::Int64Array.from_values([2_i64])})

chunked = Prism.from_batches([strict.to_arrow, loose.to_arrow])
chunked.schema.fields[0].nullable?   # => true
```

See [architecture.md](architecture.md#chunking) for the rule and why it is a
bound rather than an identity. `Prism.from_columns` also takes a
`Hash(String, Arrow::ArrayBase)` (useful when column names are runtime data),
and `Arrow.array` is the inference helper when the Crystal element type is
already the dtype you want.

## Reading a column

```crystal
series = frame["reading"]

series.size        # => 3, all rows
series.count       # => 2, non-null rows
series.null_count  # => 1
series.to_a        # => [1.5, nil, 3.0], Crystal values
series[1]          # => nil (a null slot)
series[9]?         # => nil (outside the column)
frame["missing"]?  # => nil, not a raise
```

`#to_arrow` returns the Arrow buffers unchanged for a one-chunk column and an
empty array for a column with no chunks (a schema-only frame). `ArrayBase` does
not expose `to_a`/`map` — those live on the typed array, so cast when you need
Arrow's collection API:

```crystal
doubled = series.to_arrow.as(Arrow::Float32Array).map { |value| value * 2 }
Prism::Values.extract(doubled)   # => [3.0, nil, 6.0]
```

Prefer the expression spelling (`col("reading") * 2`) for anything column-wide:
it is inspectable, typed before data is read, and runs the same kernel. Use the
Arrow spelling for a one-off over a materialized array (sampling, `each_slice`,
`compact_map`, pattern `select` — see the
[Crystal API guide](https://github.com/dsisnero/arrow-cr/blob/main/docs/crystal-api.md)).

`Series#sum`/`#min`/`#mean`/… mirror Arrow's aggregate semantics (nulls skipped,
`nil` when there is nothing to reduce) but refuse a dtype the aggregate cannot
take with a `Prism::DtypeError` naming the column, where the raw Arrow call
returns whatever its kernel does.

## Selecting, taking and filtering

| Arrow | Prism |
| --- | --- |
| `batch.select_columns(:label)` | `frame.select("label")` (or `frame[["label"]]`) |
| `batch.column_names` | `frame.column_names` |
| `batch["missing"]?` | `frame["missing"]?` |
| `array.take([2, nil, 0])` | `Arrow.take` on `series.to_arrow`; **null indices keep null rows** |
| `array.filter([true, nil, false])` | `frame.filter(mask)`; **null mask bits drop their row** |

`filter` accepts a boolean `Series` (the RedAmber spelling) or a block, and null
mask bits are dropped in both the mask and expression paths — an unjudgeable row
is not kept. `remove` is the complement with the opposite null rule (false **or**
null keeps the row), which is why it is not `filter(predicate.not)`.

## Membership and uniqueness

```crystal
frame.filter(col("reading").is_in([1.5_f32, 3.0_f32]))
frame["reading"].is_in([1.5_f32])                    # nulls stay null
frame["reading"].is_in([1.5_f32], nulls_equal: true) # null counts as a value
frame["reading"].unique
frame["reading"].n_unique
```

Arrow's raw `is_in` returns a non-null boolean and matches null against null by
default; Prism follows Polars instead (null propagates, `nulls_equal:` opts in),
and a dictionary column compares through its values. Both `unique` and
`n_unique` are the same `arrow-row` hash path the frame's `distinct` uses, so a
column and a frame cannot disagree.

## CSV

```crystal
frame.write_csv("out.csv")                 # header on by default
back = Prism.read_csv("out.csv")           # infer the schema...
as_text = Prism.read_csv("out.csv", infer_rows: 0)  # ...or guess nothing

schema = Arrow::Schema.new([
  Arrow::Field.new("reading", Arrow::DataType.float32, true),
  Arrow::Field.new("label", Arrow::DataType.utf8, true),
])
typed = Prism.read_csv("out.csv", schema: schema)
```

- CSV carries no dtypes, so inference reads a float column as `Float64` (an
  integer column as `Int64`); pass a `schema:` to keep a `Float32` or a date.
- `infer_rows` (default 100) is the window Polars calls
  `infer_schema_length`; a value outside the window that does not parse raises
  rather than becoming null. `infer_rows: 0` makes every column `Utf8`.
- `header:`, `delimiter:` and `batch_size:` are available on both the path and
  the `IO` overloads; a leading UTF-8 BOM is stripped so the first column stays
  reachable by name.
- `write_csv` refuses a dtype the format cannot express before opening the file,
  and a schema-only frame still writes its header.

A CSV-to-Parquet import, the `parquet-cr` CLI's job at the dependency level,
is two calls in Prism:

```crystal
Prism.read_csv("in.csv").write_parquet("out.parquet", compression: :zstd)
```

## Arrow IPC

```crystal
io = IO::Memory.new
Prism.write_ipc(io, frame)             # file format (random access, footer)
io.rewind
Prism.read_ipc(io)

stream = IO::Memory.new
Prism.write_ipc(stream, frame, stream: true)  # append-only stream format
stream.rewind
Prism.read_ipc(stream, stream: true)
```

`read_ipc` takes a path or an `IO`, and the stream flag must match the writer's.
`arrow-cr` also has a zero-copy mmap reader (`FileReader(Buffer)`) that retains
the mapped buffer; Prism reads batches into a frame, so use the dependency
directly when you need pointer-verified zero copy.
See [`zero_copy_ipc.cr`](https://github.com/dsisnero/arrow-cr/blob/main/examples/zero_copy_ipc.cr).

## Parquet

```crystal
frame.write_parquet("out.parquet",
  compression: :zstd,     # :uncompressed, :snappy, :gzip, :brotli, :lz4, :zstd
  compression_level: 3,   # codec-specific
  row_group_size: 1_000,  # rows per row group, for pruning
  statistics: true)       # page statistics, Polars' default

Prism.read_parquet("out.parquet",
  columns: ["label"],              # projection pushdown
  predicate: col("reading") > 1.0, # row filter inside the reader
  limit: 100, offset: 0,
  batch_size: 4_096)               # one chunk per reader batch
```

The columns a `predicate` reads are added to the read set and dropped from the
result, exactly as Polars does. A predicate with no column reference cannot be
pushed, so Prism filters after the read instead of lying about pushdown.

The lazy spelling is the same work with the plan in front of it:

```crystal
plan = Prism.scan_parquet("out.parquet")
  .filter(col("reading") > 1.0)
  .select("label")

plan.explain   # predicate: gt(col:reading,lit:1.0) under the scan
plan.collect
```

`row_group_size` on the writer is the knob for the row-group pruning the reader
does; `batch_size` is the chunking of the result, not a read size.

## Low-level recipes that stay in the dependency

These are real, runnable, and documented — they just are not part of Prism's
surface. Use the dependency, or file an issue:

| Recipe | Where it lives | Why not Prism |
| --- | --- | --- |
| Typed column readers/writers, generated metadata codecs | [`parquet-cr` typed columns](https://github.com/dsisnero/parquet-cr/blob/main/docs/typed-columns.md) | Prism writes frames, not physical columns |
| On-demand page indexes, bloom filters, modular encryption | [`parquet-cr` page index](https://github.com/dsisnero/parquet-cr/blob/main/docs/on-demand-page-index.md), its README | Reader options Prism does not expose |
| Metadata caching, snapshots and memory estimates | [`parquet-cr` metadata memory](https://github.com/dsisnero/parquet-cr/blob/main/docs/metadata-memory.md) and [snapshots](https://github.com/dsisnero/parquet-cr/blob/main/docs/metadata-snapshots.md) | Prism loads a file's metadata once per read and keeps no handle to share |
| Async/object-store reads, dedicated IO contexts | [`parquet-cr` object store](https://github.com/dsisnero/parquet-cr/blob/main/docs/object-store-example.md) and [`async storage`](https://github.com/dsisnero/parquet-cr/blob/main/docs/async-storage.md) | Object stores are a non-goal (see the README) |
| Explicit row-group fetching, `AsyncSeekableReader` | [`parquet-cr` row groups](https://github.com/dsisnero/parquet-cr/blob/main/docs/explicit-row-group-fetching.md) | Prism streams with `batch_size`; it has no fetch API |
| Tensor builders, `ArrayData`/`MutableArrayData`, buffer bit twiddling | [`arrow-cr` examples](https://github.com/dsisnero/arrow-cr/blob/main/examples/README.md) and its [API guide](https://github.com/dsisnero/arrow-cr/blob/main/docs/crystal-api.md) | Buffer-level APIs; Prism's unit is the column |
| Page/custom writers, rewrite and CSV-import CLIs | [`parquet-cr` README](https://github.com/dsisnero/parquet-cr/blob/main/README.md) | Read a frame and write it instead |

One virtual column maps cleanly: a Parquet reader's `row_number` is
`frame.with_row_index`, which appends a `UInt32` `index` column over the frame's
current row order.

```crystal
frame.with_row_index.select("index", "reading")
```

## Display

`puts frame` prints Prism's aligned table (dtypes, nulls, truncation for wide
frames), and `frame.to_s` returns the same text. `arrow-cr`'s
`Arrow.pretty_format_batches([batch])` is the batch-level printer; it is what
the dependency's examples use, and it is useful when you have a batch and no
frame.

Field metadata survives the frame: `from_arrow`/`to_arrow` and every verb keep
the schema's fields, so a `unit`/`source` key set with `Field#with_metadata`
reads back after `select` or `with_column`. Extension types are metadata on the
field; Prism carries them through as their storage dtype and leaves
classification to `arrow-cr`.

Schema-level metadata is the same idea one level up: `Arrow::Schema#metadata`
travels with the frame, and a Parquet write embeds the whole schema — root
metadata included — in the footer's `ARROW:schema`. Reading it back restores
those keys along with any other footer key/value pairs (a `pandas` entry, say),
while `ARROW:schema` itself is consumed as a hint rather than exposed. `select`,
`filter`, `with_column`, `drop`, `rename`, `cast` and `with_row_index` keep the
metadata; merges (`concat`, `hstack`, `join`, `group_by`) build a new table and
take the reference input's metadata rather than inventing a union. Files written
by pyarrow, Polars or DuckDB read the same way: the embedded `ARROW:schema` (a
UTC timestamp, a dictionary/categorical column), the field metadata, and any
footer key/value pairs all arrive on the frame schema.
