# Changelog

All notable changes to this project are documented here. This project adheres to
[Semantic Versioning](https://semver.org/) and the structure of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- `Expr#fill_null(strategy: :forward | :backward)`, the expression spelling of
  the direction fill: a column-level node (`StrategyFill`) consolidated like
  `shift`/`rank`, so the carry still crosses chunk boundaries; leading/trailing
  nulls survive as they do in the column verbs, and the kernel decides
  capability (a list/struct/dictionary column with holes raises a
  `Prism::DtypeError` naming it).
- Six examples following the Polars user guide chapter by chapter —
  `expressions.cr`, `missing_data.cr`, `aggregation.cr`, `joins.cr`,
  `time_series.cr` and `lazy.cr` — plus `make docs-lint` (`rumdl check .`,
  with `.rumdl.toml` exempting fenced output and the append-only
  `shard_issues/` reports). Both came from the pre-rewrite `main` during the
  Phase 68 reconciliation.
- Parquet schema metadata survives the round trip: a read now gives the frame
  the schema `parquet-cr` restored from the footer (the `ARROW:schema` payload's
  root keys, plus any other footer key/value pairs), where it used to build the
  schema from `ParquetRecordBatchReader#schema`, which upstream arrow-rs
  documents as metadata-stripped. Field metadata and `PARQUET:field_id` already
  survived. `select`, `filter`, `with_column`, `drop`, `rename`, `cast`,
  `fill_null`, `with_row_index` and the CSV `schema:` reordering keep the root
  metadata, eagerly and in the lazy plan; merges (`concat`, `hstack`, `join`,
  `group_by`) take the reference input's metadata rather than inventing a union.
  The embedded schema remains an advisory hint, not a contract: no new
  cross-validation, matching Arrow C++, Polars and DataFusion.
- `docs/arrow-interop.md` ports the runnable recipes from `arrow-cr`'s Crystal
  API guide/examples and `parquet-cr`'s examples to Prism's surface: building
  columns, `Series` accessors, CSV/IPC/Parquet reads and writes with pushdown,
  `with_row_index` in place of a reader's `row_number`, display and field
  metadata — plus a table of the low-level recipes that deliberately stay with
  the dependencies. `examples/interop.cr` is the runnable form of every snippet
  (`make examples`, `PRISM_EXAMPLE_SPECS=1`), and the README now carries the
  short version.
- `str_to_uppercase`, `str_to_lowercase`, `str_trim`, `str_trim_start` and
  `str_trim_end` expressions, over `arrow-cr`'s UTF-8 kernels (Unicode-aware, like
  Polars' default): `col("x").str_to_uppercase` maps `"héllo"` to `"HÉLLO"`, where
  the ASCII kernel would leave the accent alone. Dictionary columns decode through
  their values first, and a non-string operand raises `Prism::DtypeError` naming
  the column.
- Expression methods over kernels `arrow-cr` already ships, so no Prism-side loop:
  `str_length` (bytes), `str_contains` / `str_starts_with` / `str_ends_with`
  (literal), `str_slice(offset, length)`, `matches(pattern)` (regex), the ten
  `date_part` accessors (`year`, `quarter`, `month`, `week`, `day`, `day_of_year`,
  `weekday`, `hour`, `minute`, `second`), `shift(n)`, `diff(n)` and
  `rank(descending:)`. Dictionary columns decode through their values, every
  operand check raises `Prism::DtypeError` naming the column, and the plan's
  `Expr` table now lists what exists instead of advertising `str_to_uppercase`,
  `str_to_lowercase` and six math functions that were never implemented.
- `Utf8View`, `BinaryView`, run-end encoded and `Decimal256` columns materialize:
  `Values.extract`/`extract_at` gained the four cases, so `df["v"].to_a`,
  `df.rows` and `df.to_s` no longer raise `UnsupportedOperation` on a frame that
  could already be filtered, sorted, grouped and written. A run-end column
  materializes as its logical (run-expanded) values and `Decimal256` as a
  `BigDecimal` at its scale. These three dtypes also joined the IO round-trip
  matrix; run-end stays out of it because Parquet has no run-end encoding and
  widens such a column to its values dtype.
- `cast(strict: false)` on `DataFrame#cast`, `LazyFrame#cast`, `Series#cast` and
  `col("x").cast(...)`: a value the target dtype cannot represent becomes null
  instead of raising (Polars' `CastOptions::NonStrict`), for cleaning a dirty
  column. The column is declared nullable even when every value in the chunk
  happens to fit, because nullability describes what the expression can produce,
  and the node's `key` carries a `,non_strict` suffix so CSE cannot merge it with
  a strict cast. The default is unchanged and still strict.
- `LazyFrame#distinct` and `#drop_nulls` accept no arguments, meaning every
  column, matching the eager verbs; `LazyFrame#sort_by(keys :
  Enumerable(SortKey))` takes the key list the eager verb already accepted. All
  three used to be compile errors, because a Crystal typed splat cannot be called
  with zero arguments and the lazy surface had no separate no-argument overload.
- `spec/prism/parity_spec.cr` pins the lazy surface against the eager one with a
  24-row call-shape table (zero-argument forms, key lists, names/exprs,
  expr/block, both `cast` and `fill_null` forms, …), comparing schema and frame
  for each, so a verb that gains a shape eagerly cannot silently lack it lazily.
- `Prism::Series` arithmetic: `+`, `-`, `*`, `/`, `%` against another series or a
  literal, plus unary `-`. It is the expression under a column — the same
  `Prism::Coerce` rule, the same `Arrow` kernels, one call per chunk — so dtype
  widening, literal adoption, decimal scales and null propagation match
  `col("x") + ...` exactly (a spec runs seven dtype pairs through both and
  compares dtype and values). A pair with no arithmetic meaning raises
  `Prism::DtypeError` naming the column before any chunk is read.
- `Series#std(ddof = 1)`, `#variance(ddof = 1)` and `#median`, the statistical
  aggregates `Expr` already had. `std`/`variance` are `Arrow.stddev`/`variance`
  over a `ChunkedArray`, so the kernel merges per-chunk moments and a chunked
  column is never consolidated; `median` is global and sorts one consolidated
  column, like `#unique`. `ddof` defaults to 1 (Polars' `Series.var`/`std`), and
  boolean/`Float16` columns widen to `Float64` first. `Agg#eval` delegates to
  these methods, so the expression and column spellings share one
  implementation.
- Typed frames (`Prism.define_schema`) expose the row verbs the frame has:
  `tail`, `remove` (expression, mask or block), `distinct`, `drop_nulls` and the
  three `fill_null` shapes keep the typed type, and `drop`, `rename`, `cast`,
  `with_columns`, `select` by name, `group_by` and `join` return a plain
  `DataFrame`/`GroupBy` — the declaration no longer describes those columns, and
  `from_dataframe` is the way back in. Typed rows already matched
  `DataFrame#rows` for every declared dtype; the spec now compares them.
- Join keys accept a **lossless numeric common dtype**: `Int32` against `Int64`
  joins by matching in `Int64` (the rule Polars applies before hashing), the same
  for unsigned widths and `Float32`/`Float64`. The output keeps the left key's
  dtype; a coalesced `right`/`full` join refuses a right key the left dtype
  cannot hold (with the advice to cast) instead of wrapping it, and pairs with no
  lossless common dtype (integer against float, `UInt64` against a signed width)
  still raise `Prism::DtypeError`.
- `LazyGroupBy` one-call aggregates: `sum`, `mean`, `min`, `max`, `median`,
  `std`, `var`, `n_unique` and `count`, in both the named and the default
  ("every eligible column") forms, matching the eager `GroupBy` verb for verb.
  The naming, eligibility, key-exclusion and error rules now live in one place
  (`Prism::OneCall`), so a lazy caller gets the same `ColumnNotFound`,
  `DuplicateColumn` or `DtypeError` at plan time.
- `LazyFrame#top_n(count, *keys, order:, nulls:)` and `#with_row_index(name,
  offset:)`, the last two eager verbs without a lazy spelling. `top_n` is
  `sort_by(...).head(count)`, so the optimizer's bounded sort does the work;
  `with_row_index` is a plan node (`Plan::WithRowIndex`) because a row's number
  depends on the rows before it — filters and windows are never moved across it,
  and projection pruning still reaches the scan.
- `cast(overflowing: true)`, Polars' `wrap_numerical`: a numeric value that does
  not fit **wraps** (integers, two's complement) or truncates and saturates
  (floats, with NaN to zero) instead of raising or becoming null, on `DataFrame`,
  `LazyFrame`, `Series`, the `cast` expression and typed frames. It is a second
  flag, not a third strictness: every non-numeric pair still follows `strict`, so
  `overflowing: true, strict: false` wraps numbers and nulls parse failures. A
  wrapping pair adds no nulls, so its field keeps the operand's nullability even
  under `strict: false`, and the node's identity carries the flag so CSE cannot
  merge it with the other modes.
- `require "prism/bubbles"` adds `DataFrame#to_bubbles_table` and
  `Prism::BubblesTable.build`: an interactive `Bubbles::Table` model over a frame,
  opt-in like `prism/lipgloss`. It feeds the widget the same `Display.grid` cells
  (escaped, `null`, `max_string`, the `max_cols` window) but keeps every row for
  the viewport to scroll, measures column widths by terminal display width
  (`Ansi.string_width`) so wide characters line up, sizes the viewport from the
  cells (a zero width renders only the header), and passes `width:`/`height:`/
  `dtypes:`/`focus:` through. `examples/viewer.cr` now uses it instead of its own
  rows/columns formatter.
- `spec/prism/plan_matrix_spec.cr`, the lazy plan matrix: a 32-row lazy/eager
  parity table (schema and rows for every verb, both kinds of `select`, three
  `sort_by` shapes, both `distinct` shapes, three `fill_null` shapes, four
  `group_by` aggregations, `join`, and chained queries); the plan schema against
  the collected schema; projection pruning, predicate pushdown (and the
  column-level conjunct that stays), dead-column elimination, constant folding,
  and the optimized/unoptimized plan shapes; the scan-window composition; and ten
  pairs of windows checked against the eager answer.
- `spec/prism/roundtrip_spec.cr`, the Arrow round-trip matrix: a 35-case dtype
  table through `from_arrow`/`to_arrow` as one batch and as two, checking schema,
  nullability, row count, values and the zero-copy view; chunked dictionaries
  that disagree on their dictionaries; run-end encoding through concatenation;
  zero-row and schema-only frames; and the five schema-difference messages.
- `spec/prism/values_matrix_spec.cr`, the `Values` materialization matrix: one
  34-case dtype table (every numeric width, boolean, the string and binary
  layouts, `Float16`, all four decimals, the temporal dtypes with zones and
  units, intervals, every list shape including both views, struct, map,
  dictionary, run-end encoded and the null type) read whole, one index at a time
  and through a slice; exact values per family; the `Float16` and zoned-timestamp
  value shapes; chunked dictionaries, lists and run-end columns; the malformed
  `Time64(ms)` refusal; and the bounds rule.
- `spec/prism/group_by_keys_spec.cr`, the `group_by` key matrix: every numeric
  width signed and unsigned (`UInt64` above `Int64::MAX`, `Int64` extremes),
  boolean, the string and binary layouts, `Date32`, `Time32`/`Time64`,
  `Timestamp` (zoned and naive), `Duration`, `Decimal128`, intervals, dictionaries
  whose logical order disagrees with their codes, list/large-list/fixed-size-list,
  struct, map and all-null keys; chunked keys and chunked dictionaries, multi-key
  frames mixing scalar and variable-length keys, all three `null_keys` policies,
  sliced keys, discovery order at scale, and the missing-column message.
- `spec/prism/series_compare_spec.cr`, the `Series` comparison matrix:
  dtype-unification pairs (checked against the expression), nulls, the total-order
  float cases, the out-of-range literal fold on both sides, the nested refusal on
  both surfaces, chunk misalignment and the length error.
- `spec/prism/io/csv_inference_spec.cr`, the CSV inference matrix: integers
  (leading zeros, `-0`, overflow), floats, case-insensitive booleans, mixed
  columns, the text fallbacks (whitespace, underscores, `+2`, a precision-heavy
  decimal), dates and timestamps with the precision promotion, the two
  fallbacks, and the supplied-schema path.
- `spec/prism/fill_null_spec.cr`, the `fill_null` matrix: the value form's
  per-column flags and values (including a decimal taking an integer), the hash
  form and its errors, the strategy's cross-chunk carry, chunked-vs-whole
  equality, the strategy refusal on a dictionary column, the no-op null fill,
  zero-row/zero-batch frames and the `Series` forms.
- `spec/prism/combine_spec.cr`, the `concat`/`hstack` matrix: chunk collapse,
  zero-row seeds in both directions, the all-empty schema rule, nullability
  mismatches, the column/dtype diagnostics, column-less frames, and `hstack`'s
  per-side nullability, row-count and duplicate-name errors.
- `spec/prism/error_context_spec.cr`, the error-context matrix: sixteen
  missing-column paths, duplicate/reserved names, dtype errors (including the
  ones fixed above), mask lengths, aggregation/schema/writer errors and a typed
  field mismatch, each asserting the offending name is in the message.
- `spec/prism/styled_spec.cr` gained the styled renderer's matrix: every border
  (one display width per box line), wide-cell alignment, an escaped control
  character, the shared window and truncation, the 16-vs-17 header fallback, a
  header-only frame and the no-column shape.
- `spec/prism/display_spec.cr` gained a display matrix: escaped newline/tab/CR/
  escape cells with a constant column separator, an escaped column name, the
  no-column shape-only render, container truncation, and the odd/even limit
  split.
- `spec/prism/io/options_spec.cr`, the IO option matrix: every Parquet
  compression, `row_group_size`, `statistics: false`, the reader's `batch_size`,
  the CSV `header`/`delimiter`/`infer_rows`/`batch_size`, quoted newlines, CRLF,
  IPC file and stream, the no-batch header, the BOM, and the one cell CSV cannot
  carry (an empty string reads back as null).
- `spec/prism/join_spec.cr` gained a join key dtype matrix — every dtype
  `RowKeys` handles (all numeric widths, boolean, the string and binary layouts,
  temporal, interval, decimal, dictionary, list, fixed-size list) joined against
  hand-built rows — plus the lossless-widening cases around it.
- `spec/prism/join_spec.cr` gained a join option matrix: eleven combinations
  (`how` × `on`/`left_on`-`right_on` × `coalesce` × `nulls_equal` × `suffix`)
  with both sides chunked, each compared with the unchunked join.
- `spec/prism/scan_spec.cr`, the multi-row-group Parquet oracle: the reader's
  `limit`/`offset`/`predicate`/`columns` and the lazy pipelines over a
  three-row-group file are compared with the eager answer, and `explain` is
  checked for the pushdowns.
- `Series#sort(order:, nulls:)`, `#slice(offset, length)`, `#head(n)` and
  `#tail(n)`. `sort` uses `Prism::SortEngine` — the strategy behind `sort_by` and
  `group_by` — so a column orders exactly like a one-column frame for every dtype
  the engine handles, and collapses to one chunk; the window verbs slice the
  chunks, so a window inside one chunk stays a view.
- `spec/prism/temporal_arithmetic_spec.cr` pins the temporal half of arithmetic:
  `timestamp - timestamp` and `date - date` are durations, `timestamp ±
  duration`/`± interval` and `date ± interval` keep the temporal dtype, intervals
  add/subtract and scale by an integer (and by a float for `MonthDayNano`), and
  every pair the kernels do not implement is refused.

### Changed

- `Prism.concat` unions nullability instead of comparing it: a column is
  nullable in the result when any frame with rows declares it so, so a nullable
  frame stacks onto a non-null one in either order (previously refused in both
  directions). A zero-row frame still contributes nothing, so an empty seed
  never widens a column. `Prism.from_batches` folds the same union over its
  batches, and `DataFrame.new` accepts a batch that is *stricter* than the frame
  schema (non-null where the frame is nullable) by restamping it — the arrays are
  shared, nothing is copied. This matters because `Arrow::RecordBatch.from_columns`
  infers nullability from the data, so a chunk with no nulls declared a non-null
  field and a nullable column could not be split across batches at all. A
  nullable batch under a non-null field is still refused, naming the column.
- `group_by` declares the nullability it can prove instead of marking every key
  and aggregate nullable. A key follows the source field (`null_keys: :drop`
  makes it non-null, since the null-key rows are gone), and an aggregate goes
  through `Agg#nullable?`: `count`/`count_all`/`n_unique` never null;
  `sum`/`mean`/`min`/`max`/`median`/`first`/`last` follow their operand (a group
  has at least one row); `std`/`variance` stay nullable because a one-value group
  has no sample deviation. **Behaviour change**: a grouped frame's schema is
  stricter, so `Prism.concat` can place it next to a non-null frame of the same
  shape and a Parquet writer records the flag it can honour. The lazy
  `group_by` builds its schema through the eager verb, so both agree.
- Arithmetic dtype inference is one table for both surfaces
  (`Prism::Coerce.arithmetic_plan`), returning what each operand must be cast to
  and what the kernel produces. `Prism::Binary` declares that result, so
  `timestamp - timestamp` now declares `Duration` (it declared `Timestamp` and
  failed in `RecordBatch`), `date - date` declares a duration, and
  `timestamp + duration`/`± interval` and `date ± interval` work instead of being
  refused by coercion.
- `col("x").rank` accepts decimal columns, every width, matching Polars: a rank
  orders one column, which has one scale, so the kernel's physical order *is* the
  value order (nulls last, every row ranked). The `Prism::DtypeError` that had
  excluded decimals was a workaround for `arrow-cr`'s missing
  `Decimal128`/`Decimal256` rank branch, now fixed upstream; a dtype
  `Arrow.can_rank?` really refuses (a null column, for example) still raises
  `Prism::DtypeError` naming the column.
- `std`/`var` delegate to `Arrow.stddev`/`Arrow.variance`, a one-pass Welford
  kernel, instead of computing `sum((x - mean)^2)` with four kernel passes and two
  full-length temporaries per group: **22.3 ms → 6.2 ms** (3.6x) on 1e6 Float64
  with 20% nulls. The contract is unchanged (ddof, nulls skipped, nil when
  `count <= ddof`) and is pinned by `spec/prism/aggregates_spec.cr`. `mean` stays
  Prism's `sum / count`, which measures faster than the new `Arrow.mean` kernel
  (2.5 ms against 5.0 ms).

- `cast` never invents nulls: a value the target dtype cannot represent (`"abc"`
  to `Int64`, `300` to `Int8`, `NaN` to `Int64`) raises `Prism::DtypeError`
  naming the column, the count and a sample value instead of becoming null — on
  every surface (`DataFrame#cast`, `Series#cast`, `col("x").cast(...)` and the
  plan). Before, a lossy cast on a non-null column crashed inside Arrow
  (`Column 'x' is declared as non-nullable but contains null values`) and on a
  nullable one rewrote the data. This is Polars' strict-cast rule, which compares
  the null count before and after the cast. **Behaviour change**: a lossy cast
  used to return nulls.
- A column's `nullable` flag is inferred from its expression by one rule
  (`Expr#nullable?`, through `Prism.output_field`), shared by the eager verbs and
  the plan nodes: `cast` keeps its operand's flag, `fill_null` drops it, a
  comparison or arithmetic column is null only where an operand is, `coalesce` is
  non-null as soon as one operand is, `if_else` follows its branches and `is_in`
  follows its null rule. `df.cast(...)` and `df.lazy.cast(...).collect` now report
  the same schema, so `Prism.concat` accepts both; before, the lazy pipeline came
  back nullable and the concat raised `column x: expected non-null, got nullable`.
  **Behaviour change**: `with_column("copy", col("nn"))` and a filled column are
  now non-nullable, which is what `select(col("nn").alias("copy"))` already said.

### Fixed

- `Series#>` (and the other comparisons) against a literal now names the
  column when the dtypes cannot unify. The pair path already added the name;
  the literal path let `Coerce.with_literal`'s bare `cannot combine Utf8 and
  Int64` escape.
- `Series#to_arrow` answers an empty array of its dtype for a column with no
  chunks — every column of a schema-only frame — instead of raising
  `Prism::UnsupportedOperation`. The frame's own `to_arrow` already worked, so
  only the column accessor was unusable.
- A strict `Series#cast` on a chunked column reports the whole column in its
  failure message. The count and the sample came from the chunk the cast
  happened to fail in, so a six-row column split into three reported "2 of 2
  values do not fit".
- An aggregate's declared dtype is the one it can produce. `Agg#dtype` reported
  the operand's dtype for every function, so `col("s").sum` on a string,
  `col("d").mean` on a decimal and `min`/`max` on a binary column typed a plan
  and then raised from `eval` (which is a `Series` call). The declaration now
  mirrors `Series`' own support sets and raises `Prism::DtypeError` naming the
  column. The expression dtype matrix (`spec/prism/dtype_matrix_spec.cr`) covers
  every node over every operand family.
- `col("x").cast(target)` refuses a pair the cast kernel does not implement, with
  the column named, instead of declaring the target and letting `eval` raise.
  `Arrow.can_cast_types` was the wrong gate in both directions (`Utf8` → `Date32`
  works but is refused; `Interval` → `Int64` is allowed but raises); the pair is
  now asked of the kernel on a zero-row array.
- `str_slice` declares the width it returns for a `FixedSizeBinary` column
  (`FixedSizeBinary(2)` sliced to one byte is `FixedSizeBinary(1)`, not `(2)`),
  and a negative length raises `Prism::DtypeError` naming the column instead of a
  bare `ArgumentError` from the kernel.
- `fill_null(0)` on a string column refuses instead of turning the integer into
  `"0"`: `FillNull#eval` takes its target from `dtype`, the same way `coalesce`
  and `if_else` already did, so evaluation is never more permissive than the
  declaration. A `Null` operand also propagates through `not`, a boolean
  conjunct, a comparison of two `Null` columns and an `if_else` condition
  instead of raising from the boolean helper, and a strict cast of an all-null
  column no longer counts the `Null` layout's uncounted slots as invented nulls.
- A second limit on a Parquet scan composes with the window already there instead
  of replacing it. `Prism.scan_parquet(path).slice(2, 4).head(3)` read rows 0-2
  rather than 2-4, and `.head(10)` read every row, because `ScanParquet#with_limit`
  overwrote `offset`/`limit` while `Sort`/`GroupBy`/`Distinct` composed them.
  `Plan::Slice#then` now owns the composition and every landing spot uses it;
  in-memory frames were unaffected because their limits stay plan nodes.
- A batch whose schema disagrees with its frame names the first difference
  instead of printing two identical column-name lists. `DataFrame.new` and
  `Prism.from_batches` answered `(batch: ["v"], frame: ["v"])` for a dtype or
  nullability mismatch — the only ways two batches disagree once the names
  agree — and now say `column v: Int64 vs Utf8` or `column v: expected
  non-null, got nullable`, matching `concat` (whose diff logic moved into a
  shared `Prism::SchemaDiff` with the same wording).
- A temporal column whose unit Arrow does not define for it raises
  `Prism::UnsupportedOperation` naming the dtype instead of materializing every
  non-null cell as null. Arrow defines `Time32` as second/millisecond and
  `Time64` as microsecond/nanosecond, but `arrow-cr` will construct the malformed
  dtypes and its conversion returns nil for them, so `Time64(ms)` read as `[nil]`
  — a non-null value answered as null. Null cells still materialize as null.
- `LargeList` columns read again. `Values.extract` folded `List` and `LargeList`
  into one branch that cast to `Arrow::ListArray` (the `GenericListArray(Int32)`
  alias), so a `LargeList` column raised `TypeCastError` from `df["v"].to_a`,
  `df.rows`, `df.row` and `each_row` — grouping, sorting and joining the same
  column worked, only reading it did not. List view and large list view had the
  same split and are fixed with it. `group_by` on a large-list key now returns
  the key values like any other dtype.
- `group_by` reports a missing column against the whole frame. Pruning ran before
  the key was evaluated and shrank the column list first, so
  `group_by("nope").aggregate(n: col("v").count)` said `available: v` and a
  missing aggregate operand said `available: k`, hiding the columns the pruning
  had removed; the message now matches `select`/`filter` and lists every column.
- `Series` comparisons do what the expression does. Two series unify to a
  lossless common dtype (`Int32` against `Int64`, `Utf8` against `LargeUtf8`,
  decimals at the wider scale) instead of requiring identical dtypes; an integer
  literal the column's dtype cannot hold folds to a constant (`int32_series >
  9e9` is false, not null); and a nested comparison raises `Prism::DtypeError`
  naming the column instead of an Arrow "Nested comparison" error. Floats keep
  arrow-rs' total order (`NaN == NaN`, `-0.0 != 0.0`), now documented alongside
  the keyed operations that canonicalize both.
- `read_csv` falls back to text for a date- or timestamp-shaped column whose
  window cannot be parsed (`2024-13-45`), instead of inferring the temporal dtype
  and failing the whole read. A supplied `schema:` still raises, because there
  the dtype is the caller's contract.
- `fill_null(nil)` no longer widens the schema: filling nulls with null changes
  nothing, so a non-null column keeps its flag and a nullable one keeps its own
  (`FillNull#nullable?` now reads the operand first and the replacement only
  where the operand had holes). The same rule tightens the ordinary case where a
  non-null column is filled from a nullable expression.
- `hstack` of two column-less frames returns the empty frame instead of asking
  Arrow for a record batch with no columns (`ArrowError: must either specify a
  row count or at least one column`).
- error messages name what failed on the paths that did not: `filter(expr)` with a
  non-boolean predicate (eager and lazy, now validated at call/plan time) names
  the column, `if_else`'s condition names itself, lazy `select` and
  `group_by(...).aggregate` report a missing column at plan time instead of at
  `collect`, `Series#is_in` prefixes a membership dtype error with the series,
  `remove(mask)` names the caller's mask rather than an internal copy, and a
  grouped aggregate names its column instead of `"aggregate"`.
- `to_styled` renders a frame with no columns as its shape line alone, matching
  `to_s`, instead of drawing an empty 2x2 box under it.
- `DataFrame#to_s` escapes control characters in cells and column names, so a
  value with an embedded newline (a quoted CSV field, for one), a tab, a
  carriage return or an escape sequence can no longer split a row, shift the
  columns, or reach the terminal. Widths are computed on the escaped text.
- `to_s` renders a frame with no columns as its shape line instead of two blank
  lines, and truncates nested containers with `max_string` (an empty list still
  renders `[]`, a null `null`).
- `to_s` gives an odd `max_rows`/`max_cols` extra slot to the **head**: with
  `max_rows: 1` the first row is shown instead of the last. Even limits are
  unchanged.
- `write_csv` writes the header for a frame with no batches (a header-only file,
  a slice past the end, `filter(lit(false))`). It used to write an empty file, so
  reading it back gave zero columns; Parquet and IPC already kept the schema.
- `read_csv` strips a leading UTF-8 byte-order mark, so the first column is
  reachable by name — Arrow's decoder kept it as part of `"\uFEFFa"`.
- `read_csv`, `read_parquet` and `scan_parquet` reject a `batch_size` that is not
  positive instead of silently reading zero rows.
- `write_parquet(path, ...)` resolves its writer options before opening the path,
  so an invalid `compression` no longer truncates an existing file on its way
  out (the rule `write_csv` already followed).
- Join coalescing drops the right **key** column when `left_on`/`right_on` name
  different columns — `join(left_on: "id", right_on: "rid")` used to keep `rid`
  in the output, because the check asked whether the right column's *name* was a
  left key name. A right payload column that merely shares a name with a left key
  used to be dropped instead of suffixed, losing data; it now stays as
  `name_right`. `coalesce: false` keeps both key columns as before, and a full
  join still keeps them apart unless `coalesce: true` (which now also drops the
  right key and coalesces a right-only key into the left column).
- `group_by(key).count` counts rows from a real column when the key is aliased:
  `group_by(col("k").alias("key")).count` used to build its row count from
  `"key"`, which is not a column, and raised `ColumnNotFound`. The source is now
  the plain column the key reads, or the first column.
- Projection pruning no longer hands a Parquet scan an empty column list when the
  only required column is computed above it — `scan.with_column("x",
  lit(1)).select("x")` used to die with "select needs at least one column". An
  empty projection still has to carry the row count, so the rule keeps the first
  column in the read set, and `read_parquet(columns: [])` raises an
  `ArgumentError` that says why a frame cannot be zero-column.
- `Prism.define_schema` no longer lets a field name be swallowed by its own
  parameter list: the first parameter is now `__schema` (a field named `schema`
  used to fail with `undefined constant UserSchema`, pointing at the call rather
  than the field). Field names that are zero-argument methods of the generated
  frame — `frame`, `fields`, `schema`, `row_count`, `columns`, `rows`,
  `to_arrow`, `lazy`, `to_s`, `distinct`, `drop_nulls` — are rejected by the
  macro with a message naming the field and the list, instead of Crystal's
  override error pointing at the macro expansion. Names that only collide with
  verbs taking arguments (`head`, `filter`, `cast`, …) still work as fields.
- A millisecond duration no longer materializes 1000x too small. `arrow-cr`'s
  `as_duration_with_data_type` scales a `.millisecond?` value like a
  microsecond one, which nothing reachable produced until `date64 - date64`
  became expressible; `Prism::Values` now applies the unit itself (reported as
  `shard_issues/arrow-cr.6.md`, no `lib/` patch). `spec/prism/values_spec.cr`
  pins the same second in all four units.
- `Series#==` (and every element-wise operation) compares two series whose chunk
  boundaries differ row for row; it used to pair the chunks by count only, so
  `[2, 2]` against `[1, 3]` raised inside the kernel. `Series#n_unique` answers
  0 for a series with no chunks instead of raising, and unary `-` refuses a
  non-numeric column with a `Prism::DtypeError` naming it.
- `read_csv(schema:)` matches the schema to the file **by name**, not by
  position. A schema in another order used to swap two same-typed columns
  silently (`b` holding `a`'s values) and a schema whose names the file did not
  have quietly relabelled the frame; it is now reordered to the file's header,
  which is the order the frame keeps. A column on one side only raises
  `Prism::SchemaError` naming it — `CSV schema does not match the file: missing
  column "b"; the schema names column "c", which the file does not have (file
  columns: a, b)` — and two fields of one name raise `Prism::DuplicateColumn`
  instead of producing a frame with a duplicate column. `header: false` keeps
  positional meaning (there are no names to match) and checks the width with a
  Prism error. This matches Polars, which matches a supplied schema by name and
  raises `SchemaMismatch` for one-sided differences.
- `write_csv` refuses a column it cannot carry faithfully, before the file is
  opened: bytes (written as hex, a binary column read back as `Int64 [1, 203]`)
  and nested values (which raised `Csv error: Nested type List(Int64) is not
  supported in CSV`, naming the type but not the column). Both now raise
  `Prism::UnsupportedOperation` naming the column and dtype and pointing at
  Parquet or IPC. Polars' serializer refuses the same dtypes.
- CSV inference never returns a `Null` column. A column whose first `infer_rows`
  records were empty used to infer `Null`, which then read every later value as
  null — the 101st row's `5` disappeared silently; it now falls back to `Utf8`,
  the one dtype that cannot lose a value, which is what Polars infers for an empty
  window. A header-only file reads as strings instead of `Null` columns.
- `col("a").coalesce(col("b"))` compiles: the operand array inferred `Array(Col)`
  and only mixed-type operands type-checked, so two plain columns were a compile
  error.

### Added

- `spec/prism/io/roundtrip_spec.cr`, the format oracle: 29 dtypes (every numeric
  width, boolean, utf8/large-utf8, binary, date32/64, time32/64, timestamp with
  and without a timezone, duration, interval, decimal, null, dictionary, list,
  fixed-size list, struct, map) each with a null in the middle, round-tripped
  through Parquet, IPC and CSV, plus zero-row, chunked, all-null and
  quoted/unicode/empty-name frames. Parquet and IPC are exact; CSV is exact with
  `schema:` and value-preserving without it. The matrix lives in
  `spec/support/dtypes.cr`, so a new dtype joins the oracle instead of getting a
  fourth happy-path spec.

### Dependencies

- `arrow-cr` bumped to `fab3c36` (from `ca106f2`): 5 commits closing both filed
  reports. The CSV reader builds string columns from field byte slices, scans the
  plain run between special bytes unchecked, and validates UTF-8 without
  materialising a `String` per cell, so it no longer loses to a stdlib lexer plus
  the same builders — **0.62–0.66x** of that path, re-proved by
  `bench/csv_compare.cr` (`shard_issues/arrow-cr.done.4.md`). `rank` now orders
  the `Decimal128`/`Decimal256` storage too, so `can_rank?` and `rank` agree for
  every decimal width (`shard_issues/arrow-cr.done.5.md`, used by the `rank`
  change above). Nothing else Prism relies on moved: integer division still
  raises on a zero divisor (which `Binary#nullable?` depends on) and a safe cast
  still nulls an unfit value (so `Coerce.cast_exact` still raises).
- `arrow-cr` bumped to `ca106f2` (from `064ece4`): 55 commits, and the C++ extension
  track landed chunks 1–4 — dictionary/run-end encode+decode, the cumulative family
  (`cumulative_sum/prod/min/max/mean`), ASCII and UTF-8 string kernels (case, trim,
  character predicates), and statistics (`Arrow.mean`, `variance`, `stddev`), plus
  `fill_null_forward/backward`, `if_else`, list kernels (`list_flatten`,
  `list_parent_indices`, `list_value_length`) and a `ChunkedArray` container.
  Nothing Prism relies on moved: integer division still raises on a zero divisor
  (which `Binary#nullable?` depends on), a safe cast still nulls an unfit value
  (so `Coerce.cast_exact` still raises), and `can_rank?` still claimed decimals
  while `rank` raised for the two wide widths (`shard_issues/arrow-cr.done.5.md`
  records the fix). Two measured follow-ups are queued:
  `std`/`variance` delegation is **3x** (`Arrow.stddev` 16.5 ms against Prism's
  four-pass 50.2 ms on 1e6 rows), while `mean` **stays** Prism's `sum/count`
  (6.8 ms against the kernel's 11.7 ms).
- `arrow-cr` bumped to `064ece4` (from `78b0cd4`): 44 commits of
  `arrow-buffer`/`arrow-cast` reconciliation — a ported `BitIterator` and bit
  utilities, `arrow-cast` parse/format parity for date, time, decimal and
  timestamp, wider decimal kernels, and CSV/JSON reader fixes. No semantics Prism
  relies on changed, and the suite passes unchanged: a safe cast still turns a
  value that does not fit into null (so `Coerce.cast_exact` still raises), integer
  division and remainder still raise on a zero divisor (which `Binary#nullable?`
  depends on), and `Field#with_name` returns a copy, so the redundant
  `field.copy` before it is gone and C16 in the plan now says so.

## [0.2.0] - 2026-11-03

Rows and typed rows, intervals, conditionals, set membership, a rewritten sort
engine, vectorized grouped aggregation and a documented Polars mapping. `0.2.0`
closes every correctness gap the plan knew about, including the two a downstream
consumer reported (`is_in`, and `read_csv(infer_rows: 0)` reading all-string as
documented): the only deferred item left is the owner-gated repository rename.

### Added

- Row materialization: `DataFrame#each_row`, `#rows` and `#row` decode each row
  into `Prism::RowHash` (`Hash(String, Value)`), keeping nulls as `nil` and
  nested cells as containers. `define_schema` generates `S::Row` alongside
  `S::Frame` — nullable typed fields, positional constructor, `to_h`,
  `from_hash`, and `S::Frame#each_row`/`#rows`/`#row` that re-type the dynamic
  row, so both views agree on order, nulls and bounds.
- Interval columns materialize (`YearMonth`, `DayTime`, `MonthDayNano`) as
  `Prism::IntervalValue` and display in Arrow's `IntervalMonthDayNano` style, so
  intervals read through `to_a`, `[]`, rows, typed frames and `to_s` instead of
  raising.
- `Prism::Series` comparison operators: `==`, `!=`, `<`, `<=`, `>`, `>=` against
  another series or a scalar, producing a boolean column. Scalars follow the same
  coercion rule expressions use — the literal adopts the column's dtype when the
  cast is lossless, otherwise both sides widen — so `series > 10` on an `Int32`
  column stays `Int32`, and `series > 1.5` on an integer column widens instead of
  truncating the literal.
- `DataFrame#filter(mask : Series)`: a boolean column can be the filter directly
  (`df.filter(df["price"] > 10)`). Masks derived from the frame's own columns
  keep the chunking; the three fast paths (all true, none true, otherwise) are
  shared with the expression form.
- `DataFrame#remove` (expression, mask, or block), the inverse of `filter`: rows
  are kept where the predicate is false **or** null, which is deliberately not
  `filter(pred.not)` — a null predicate would otherwise drop a row the predicate
  could not judge. `LazyFrame#remove` matches.
- `DataFrame#top_n(count, *keys, order: :desc, nulls: :last)` — the eager spelling
  of `sort_by(...).head(n)` that bounds the sort instead of ordering every row.
  `order: :desc` is the default because "top" means largest, matching Polars'
  `top_k`; the rows come back sorted, where `top_k`'s order is unspecified.
  `TypedVerbs#top_n` keeps a typed frame typed.
- `Prism.if_else(condition, then_value, else_value)` and
  `Prism.case_when([{cond, value}, ...], otherwise)`: per-row conditionals as
  expressions, usable anywhere an expression is (`with_column`, `select`,
  `filter`, both eager and lazy). A null condition takes the else branch — Arrow's
  `zip` and Polars' `when/then/otherwise` agree on that — so `case_when` means
  "first branch that matches". Branch dtypes coerce like arithmetic, non-expression
  arguments are wrapped with `lit`, and a non-boolean condition is rejected before
  any data is read.
- `sort_by("-col")` descending shorthand (RedAmber), resolved by a shared
  `Prism.sort_key` so eager and lazy verbs agree; `nulls:` still applies to the
  prefixed key.
- Range row slicing: `df[1..3]`, `df[1...3]`, `df[..1]`, `df[2..]`, `df[-2..]`,
  plus `df.slice(range)`. Negative endpoints count from the end and bounds clamp,
  so an out-of-range range yields an empty frame rather than `nil`.
- Column indexing: `df[["region", "price"]]`, equivalent to `select`.
- One-call `GroupBy` aggregates: `sum`, `mean`, `min`, `max`, `count`,
  `n_unique`, `median`, `std`, `var`. Output columns keep their input names
  (Polars' rule); with no column names the aggregate covers every eligible
  column and never a grouping key; `count` with no columns is Polars' `count`
  (one `count` column of row counts per group).
- `col("x").is_in(values)` — set membership as an expression, and
  `series.is_in(values)` as a boolean mask, both routed through one helper
  (`Prism::Membership`) and `arrow-cr`'s hash-probe kernel so the two surfaces
  agree row for row. The set is encoded once when the expression is built, so a
  large list is one array rather than an OR-chain of literals. Nulls follow comparisons (a null cell yields
  null, so `filter` drops it and `remove` keeps it);
  `is_in(values, nulls_equal: true)` treats null as a value instead, matching
  Polars' `nulls_equal`. Accepts an `Enumerable` of Crystal values or a prebuilt
  `Arrow::ArrayBase`. The predicate pushes into the Parquet reader like any
  other, so a set-membership scan decodes only the rows it keeps.
- [`docs/polars-parity.md`](docs/polars-parity.md) — a verb and expression map for
  Polars users, with the semantics that differ on purpose (null placement, sort
  stability, `select`, group order, `concat`, joins) and the reason for each.

### Performance

- Grouped aggregation is vectorized: one pass across every group replaces one
  evaluation per group, and an operand named by several aggregates is evaluated
  once. On 1e6 rows and 1e5 groups, three aggregates cost what one used to
  (544 ms → 237 ms) and `count` alone 419 ms → 235 ms.
- Eager `group_by` prunes the columns it does not read before the key sort and
  the row gather (`GroupBy.required_columns`). A wide frame with a key-only
  aggregation is 12.5x faster (252.6 ms → 20.2 ms on 52 columns, 200k rows,
  1e5 groups).
- A sort with a pinned window (`LazyFrame#sort_by(...).head(n)`) now bounds the
  sort instead of ordering every row: `DataFrame#sort_by_slice` passes
  `offset + count` to `Arrow.lexsort_to_indices`, which selects that prefix with
  `partial_sort`. On 1e6 rows, `head(10)` went from 82 ms to 10 ms (8.1x) and the
  two-key form from 80 ms to 3 ms (26x). Requires `arrow-cr` `5b4b958`.
- The same bound reaches the eager surface: `top_n(10)` is 7.7 ms against 194 ms
  for `sort_by(...).head(10)`, which cannot see the `head` that follows it.
- A multi-key sort no longer uses one comparator proc per key per comparison.
  Unbounded sorts compose stable single-key passes (900 ms → 360 ms for two keys,
  964 ms → 482 ms for three), and with two or more variable-length keys they
  encode the keys into `arrow-row` bytes once and sort those (519 ms → 378 ms for
  two `Utf8` keys, and 616 ms → 485 ms for a `group_by` on two of them). The
  choice is `Prism::SortEngine`'s and is pinned by specs: one key is the
  dependency's specialized sort, a bounded window keeps the bounded lexsort,
  fixed-width keys keep the comparator chain.
- `group_by`'s key sort goes through the same dispatch, so a multi-key group-by is
  2.2x faster with a `Utf8` first key (1.18 s → 0.53 s) and 1.8x faster with three
  keys (1.49 s → 0.84 s) on 1e6 rows, with identical groups and group order.
- `distinct`, `unique` and `n_unique` use `arrow-row` keys, and a float key is
  canonicalized first, so keyed verbs agree on what one key is.
- `is_in` is a hash probe rather than a sorted-set binary search, after the gap
  was reported upstream (`arrow-cr` `78b0cd4`): on 1e6 rows against a 12k-title
  string set, `filter(col("title").is_in(titles))` went from 682 ms to 53.5 ms
  and the kernel alone from 673 ms to 33.7 ms, against 27.7 ms for a hand-written
  `Set(String)` probe — so the expression is 1.2x a hand-rolled filter instead of
  23x slower than one.

### Fixed

- Float keys nested inside a struct, list, list-view, fixed-size list or map now
  canonicalize like top-level floats, so `{NaN}` matches `{NaN}` and `{0.0}`
  matches `{-0.0}` in `distinct`, `n_unique`, `group_by` and joins.
- A dictionary-encoded float key is canonicalized through its values (keys, key
  type and `ordered?` preserved), so `distinct`, `n_unique`, `group_by` and joins
  agree with the plain float column on `-0.0`/`0.0` and NaN payloads.
- `group_by` (and `sort_by` / `top_n`) on a single unsortable key — struct, map,
  decimal, interval, union — no longer raises `Sort not supported for data type
  ...`. `arrow-cr` now sorts one column the way it sorts several (upstream's
  `can_sort_to_indices` guard on the fast path), so those keys reach the
  comparator chain; `top_n` on such a key selects a bounded prefix instead of
  sorting every row. Reported in `shard_issues/arrow-cr.done.2.md`.
- `fill_null` only fills a column with a value from its own family, through the
  new `Coerce.fillable?`: a frame-wide `fill_null(0)` fills integer and float
  columns and leaves strings, booleans and lists alone, where it used to cast the
  literal into every column Arrow could reach — a null string became `"0"`, a
  null boolean `false`, a null list `[0]`. A float literal no longer fills an
  integer column. The named form, `Series#fill_null` and `Expr#fill_null` raise
  `Prism::DtypeError` naming the column instead of coercing. **Behaviour change**:
  these used to return silently coerced values.
- `rename`, `select` and `group_by` reject output names that would collide,
  raising `Prism::DuplicateColumn` with the offending column: `rename("a", "b")`
  when `b` still exists, two renames onto one name, `select("a", "a")`, an alias
  that collides with another selected column, the same grouping key twice, and an
  aggregate named after a grouping key (eager and lazy). A frame with two columns
  of one name silently loses one to `df[name]` while `to_s`, `to_arrow` and a
  Parquet write all succeed; a key swap (`{"a" => "b", "b" => "a"}`) and two
  aliases of one column remain legal. **Behaviour change**: these used to return
  the duplicate frame.
- `Prism.concat` accepts a zero-row frame whose columns differ only in
  nullability (an empty seed is non-nullable by construction, a frame with nulls
  is nullable), and its `SchemaError` now names the column and the difference —
  `column score: Float64 vs Int64`, `missing column "score"`, `unexpected column
  "extra"` — instead of printing two identical column lists.
- `is_in` and `Series#is_in` accept a dictionary-encoded column (and a
  dictionary-encoded set), comparing through the dictionary's values as
  `distinct` and `group_by` already do. They used to raise `cannot combine
  Dictionary(Int32, Utf8) and Utf8; cast one side explicitly`, which a set
  literal cannot act on.
- `Prism::Coalesce#to_s` prints its canonical key instead of an object address,
  so every expression node is inspectable.
- `read_csv(infer_rows: 0)` now reads every column as a string, as documented
  and as Polars' `infer_schema_length=0` does. It used to forward `0` to Arrow's
  inferer, which infers nothing and returns every field as `Null`, producing a
  quiet all-null frame. A negative `infer_rows` is now an `ArgumentError`.

### Changed

- `Coerce` exposes `with_literal(column_dtype, literal_dtype)`, the column-vs-
  literal half of `#target`, so `Series` comparisons and expressions cannot drift.
- `Prism::DuplicateColumn` takes an optional reason, used when a one-call
  aggregate names a grouping key.
- The version lives in exactly two places (`shard.yml` and `Prism::VERSION`,
  checked by `spec/prism/version_spec.cr`); the suite no longer repeats the
  literal, so a release bumps one number instead of hunting copies.
- Sort strategy lives in `Prism::SortEngine` (`indices`, `strategy`), shared by
  `DataFrame#sort_by` and `GroupBy`, so the two cannot disagree about order.
- The `0.2.0` release notes cover phases 12–25; the plan
  ([`plans/plan.md`](plans/plan.md)) records each decision with the measurement or
  upstream reference behind it.

## [0.1.1] - 2026-11-02

A small follow-up to `0.1.0`: the two type families that were still bottoming
out in "unsupported dtype" now work end to end — decimals in arithmetic, and
nested (`list`/`struct`/`map`) columns as Crystal values.

### Added

- Decimal arithmetic: `+`, `-`, `*`, `/`, `%` and unary `-` on `Decimal32/64/128/256`
  columns now run on `arrow-cr`'s kernels, declaring exactly the dtype those
  kernels return (Hive's rules: `add`/`sub` take `max(s1, s2)` and one extra
  digit, `mul` adds both scales and both precisions plus one, `div` scales to
  `s1 + 4`, `rem` keeps the wider scale). Integer operands are promoted to
  decimal with scale 0, integer literals adopt the column's scale, a float
  operand falls back to `Float64`, and mixed decimal widths are promoted to the
  wider storage kind instead of failing inside the kernel. A product whose scale
  would exceed the kind's maximum raises `Prism::DtypeError` at planning time.
- A decimal column combined with a `Null` column (or `nil` literal) now yields an
  all-null result of the right dtype, for arithmetic and comparisons alike,
  instead of raising `DtypeError`.
- Nested materialization: `List`/`LargeList`/`ListView`/`LargeListView`/
  `FixedSizeList` become `Array(Prism::Value)`, `Struct` becomes a field-ordered
  `Hash(String, Prism::Value)`, and `Map` becomes `Hash(Prism::Value,
  Prism::Value)`, matching how Polars converts them (`to_list` semantics: a null
  list is `nil`, distinct from `[]` and from a list holding a null). `Value` is
  now a recursive alias through those containers, so nested columns also work as
  `distinct`/`n_unique`/`group_by` keys via the existing `arrow-row` encoding,
  and the table renders containers with nested strings quoted.

### Tests

- `spec/prism/decimal_arithmetic_spec.cr` pins every rule above against the
  kernel's own result dtype (the `dtype`/`eval` agreement check), and the coverage
  spec no longer asserts that decimal arithmetic is unimplemented.
- `spec/prism/nested_spec.cr` covers list/fixed-size-list/struct/map extraction,
  nulls at both levels, display, nested keys through `distinct`/`n_unique`, and
  arithmetic rejection; `values_spec` moved its "unsupported dtype" case from
  structs to intervals, which are still unsupported.

## [0.1.0] - 2026-11-01

The first release. Prism is a DataFrame library over Apache Arrow: chunked
record batches, an inspectable expression language, eager verbs, a lazy planner
that pushes work into the Parquet reader, grouped aggregation, joins, and
optional compile-time typed schemas.

### Added

**Tables and columns**

- `Prism::DataFrame` — chunked `Array(Arrow::RecordBatch)` plus one
  `Arrow::Schema`, with `from_arrow`, `from_batches`, `from_columns`, `[]`/`[]?`,
  `shape`, `column_names`, `dtypes`, `to_arrow`, `each_batch`, `head`, `tail`,
  `slice` and `row_count`.
- `Prism::Series` — a chunked column with null-aware `[]`/`[]?`, `to_a`,
  `each_chunk`, `sum`, `mean`, `min`, `max`, `unique`, `n_unique`, `is_null`,
  `fill_null`, `cast`, element-wise `==` and structural `same_as?`.
- `Prism::Values` — the single dtype-dispatch point for materializing Arrow
  values, so a null can never leak out as a zero.
- `Prism::Error` hierarchy — `ColumnNotFound`, `DuplicateColumn`, `SchemaError`,
  `DtypeError`, `UnsupportedOperation`, `MissingAlias`, each naming the column.

**Expressions**

- `Prism::Expr` AST (`Col`, `Lit`, `Binary`, `Neg`, `Not`, `IsNull`,
  `IsNotNull`, `Cast`, `Alias`, `FillNull`, `Coalesce`, aggregations) with
  `key`, `columns`, `same_as?`, and a total `dtype(schema)`.
- `Prism.col`/`Prism.lit` plus `Prism::DSL`; operator overloads and the
  precedence-safe `and`/`or`/`not` methods.
- Numeric coercion with literal-first casting, losslessly: a float literal
  against an integer column widens the column instead of truncating.
- Kleene boolean logic, `fill_null`, `coalesce`, and null-propagating
  comparisons.
- `Prism::TypeCache` and `Prism::Cse` — dtypes and coercion resolve once per
  execution, and repeated subexpressions evaluate once per chunk.

**Eager verbs**

- `select`, `filter`, `with_column`/`with_columns`, `drop`, `rename`, `cast`,
  `sort_by` (multi-key, `asc`/`desc`, null placement), `distinct`, `drop_nulls`,
  `fill_null`, `with_row_index`.
- `filter` fast paths: all-true returns the batch untouched, all-false returns an
  empty view, and `x & false` / `x | true` short-circuit without evaluating `x`.
- `group_by(...).aggregate(...)` and `#agg` over one or more keys with `sum`,
  `mean`, `min`, `max`, `count`, `count_all`, `n_unique`, `first`, `last`, `std`,
  `variance` and `median`, plus `null_keys: :first|:last|:drop` and
  `maintain_order`.
- `join` with `:inner`, `:left`, `:right`, `:full` (`:outer`), `:semi` and
  `:anti`, on one or several keys via `on:` or `left_on:`/`right_on:`, with
  `suffix`, `nulls_equal` and `coalesce`.
- `Prism.concat` (vertical) and `DataFrame#hstack` (horizontal).

**Lazy execution**

- `Prism.scan_parquet(path)` and `DataFrame#lazy` build a `Prism::Plan`;
  `#collect` executes it and `#explain(optimized:)` renders it.
- Plan nodes with schema propagation: `ScanParquet`, `ScanBatches`, `Filter`,
  `Select`, `WithColumn`, `GroupBy`, `Sort`, `Distinct`, `Join`, `Limit`, `Tail`,
  `Empty`.
- Optimizer passes: constant folding, predicate pushdown (conjunct splitting and
  `RowFilter` absorption), projection pruning (through `Select`, `WithColumn`,
  aggregations and joins), dead-column elimination, and limit pushdown.
- A window pinned to `Sort`/`GroupBy`/`Distinct` (`Plan::Slice`), with nested
  limits composing instead of stacking.

**IO**

- `read_parquet` / `write_parquet` with projection pushdown, row-group pruning,
  `batch_size`, `columns`, `predicate`, `limit`/`offset`, compression (`zstd`
  default at level 3), row-group size and statistics.
- `read_csv` / `write_csv` with schema inference or an explicit schema, header
  and delimiter control; `read_ipc` / `write_ipc` in file and stream formats.
- In-memory variants over `IO` for every reader and writer.

**Typed schemas and display**

- `Prism.define_schema` generates an Arrow schema, per-field expression
  accessors and a typed frame (`Name::Frame`) with block verbs, so a misspelt
  field is a compile error; `Name.from_dataframe` is the validated re-entry point.
- `DataFrame#to_s` / `#inspect` render an aligned table with a shape line, dtype
  row, `null` rendering and head/tail truncation, overridable via
  `to_s(max_rows:, max_cols:, max_string:)`.
- Optional styled tables via `require "prism/lipgloss"` (`Prism::Styled`,
  `DataFrame#to_styled`); `to_s`/`inspect` stay ANSI-free.

**Tooling and docs**

- `bench/` — a 1e6-row harness (`make bench`) covering verbs, row-keyed paths
  and Parquet pushdown, with results in `docs/benchmarks.md`.
- `examples/` — runnable README workflows (`make examples`) and an interactive
  `bubbletea` + `bubbles` table viewer, checked by `spec/examples_spec.cr`.
- `spec/prism/property_spec.cr` — seeded oracles comparing every verb against a
  hand-written reference, mutation-checked.
- `docs/` — architecture, benchmarks, testing, development, coding guidelines,
  PR workflow and resuming notes; `plans/plan.md` records every design decision.

### Performance

- `distinct`, `unique` and `n_unique` are O(n): key columns are encoded with
  `arrow-row` (`Prism::RowKeys`) and walked as a byte seen-set, replacing a
  sort-plus-partition (163 → 54 ms for `distinct` on 1e5 keys over 1e6 rows).
- Joins hash the same encoded rows instead of boxed `Array(Value)` keys
  (284 → 219 ms for a 1e6 → 1e5 join).
- `sort_by` + `head(n)` gathers only the window's indices instead of copying
  every row (229 → 130 ms through the planner).
- `n_unique` inside `group_by` counts distinct encodings rather than sorting each
  group.

### Changed

- `n_unique` counts null as one distinct value, matching Polars, so
  `n_unique == unique.size`.
- Float keys are canonicalized before encoding (`-0.0` becomes `0.0`, every NaN
  becomes one quiet NaN, as in Polars' `canonical_f64`), so `distinct`, joins and
  `group_by` agree on what one key is.
- `group_by` sorts *canonical* keys while emitting the original key values.
- `select` keeps a renamed bare column's nullability, so `rename` produces the
  same schema eagerly and through the planner.
- Parquet predicate pushdown is enabled again after `parquet-cr` `5883ff1` fixed
  its row filter shifting null-bearing columns.

### Breaking

- `Prism.scan(frame)` is gone; `DataFrame#lazy` is the only in-memory lazy entry,
  matching Polars' `df.lazy()` / `pl.scan_*` split (`Prism.scan_parquet` reads
  from a file).
- `shard.yml` now depends on `arrow-cr` and `parquet-cr` from GitHub rather than
  sibling `path:` checkouts, so `shards install` works for consumers.
- Decimal arithmetic raises `UnsupportedOperation` with a cast hint: `arrow-cr`'s
  decimal kernels grow precision per the Arrow spec, so a per-operator result
  dtype is needed before Prism can declare one.

### Known limitations

- Grouping is sort-based (`O(n log n)`) on purpose: it yields contiguous group
  views and deterministic order; a hash path is deferred until benchmarks
  justify it.
- Nested (`list`/`struct`) columns do not materialize as Crystal values yet; a
  tagged `Prism::Value` struct is the way in.
- A dictionary-encoded *float* key is compared by value but not canonicalized.
- Row-group pruning only pays off when the predicate correlates with the
  physical layout; on unclustered data a row filter costs more than it saves,
  which `docs/benchmarks.md` documents with numbers.

[0.2.0]: https://github.com/dsisnero/prism/releases/tag/v0.2.0
[0.1.1]: https://github.com/dsisnero/prism/releases/tag/v0.1.1
[0.1.0]: https://github.com/dsisnero/prism/releases/tag/v0.1.0
