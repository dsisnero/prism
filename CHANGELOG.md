# Changelog

All notable changes to this project are documented here. This project adheres to
[Semantic Versioning](https://semver.org/) and the structure of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- `fill_null(strategy: :forward | :backward)` on `DataFrame`, `LazyFrame`,
  `Series` and `Expr` — Polars' `fill_null(strategy=...)` over `arrow-cr`'s
  `fill_null_forward`/`fill_null_backward` kernels (C++ chunk 6). The window is
  the **whole column's**: a null run that crosses a chunk boundary borrows from
  the neighbouring chunk. `:forward` streams (the carry is the previous chunk's
  output); `:backward` evaluates the operand once for the frame and caches the
  per-chunk slices. A leading (`:forward`) or trailing (`:backward`) null stays
  null, so the column keeps its nullability; the frame-wide form fills every
  dtype with a kernel and skips the rest (lists, structs, maps, dictionaries,
  run-end), while `Series`/`Expr` raise `Prism::DtypeError` naming the column.
- `Series#+ - * / %` against another series or a `Number`, unary `-`,
  `Series#sort(order:, nulls:)`, and `Series#head`/`#tail`. Arithmetic and
  comparisons build the same `Binary`/`Neg` node `Expr` builds over a temporary
  frame, so `df["a"] / df["b"]` and `col("a") / col("b")` cannot disagree about
  dtype unification, nulls, integer division by zero, or the `DtypeError` a
  string operand raises. `sort` returns one chunk (the order changed);
  `head`/`tail` are views into the existing chunks.
- `examples/`: a runnable file per Polars user-guide chapter Prism covers —
  `expressions`, `missing_data`, `aggregation`, `joins`, `lazy` and
  `time_series` alongside the existing `quickstart` and `parquet`. Each is
  executed by `spec/examples_spec.cr` (`PRISM_EXAMPLE_SPECS=1`), and
  `docs/polars-parity.md` maps chapter to file.
- `make docs-lint` (rumdl over README, CLAUDE.md, `docs/` and `plans/`) is now a
  gate beside `make lint` and `make test`; it fails loudly when `rumdl` is
  missing instead of skipping.
- `Prism::EvalState` and `Expr#element_wise?` (internal, but they define the
  semantics below): one state per verb call carries the cross-chunk work, and
  `element_wise?` is the flag predicate pushdown, the Parquet reader and the
  grouping fallback read.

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

### Changed

- `shift`, `diff` and `rank` are the **column's**, not the chunk's. A chunk
  boundary used to start a new window, so `shift(1)` on `[1,2,3,4]` in two chunks
  returned `[nil,1,nil,3]` (now `[nil,1,2,3]`) and `rank` on `[5,1,4,2]` returned
  `[2,1,2,1]` (now `[4,1,3,2]`). **Behaviour change**: a multi-chunk frame now
  answers like the same rows in one chunk.
- `group_by` output fields claim what a group guarantees: a grouping key keeps
  its expression's nullability (`false` under `null_keys: :drop`) and an
  aggregate inherits its operand's, with count-like aggregates never null and
  `std`/`var` still nullable (`count <= ddof`). **Behaviour change**: an
  aggregate over a non-null column used to come back nullable.
- `Prism.concat` unions nullability instead of requiring it to match: a column is
  nullable when any row-carrying input is. Arrow permits a nullable field to hold
  no nulls, so the looser flag is always legal; refusing the mix made a computed
  non-null column unappendable to the same column read from a file.
  **Behaviour change**: a mixed concat used to raise `Prism::SchemaError`.
- A predicate that reads neighbouring rows is no longer pushed into a Parquet
  scan (predicate pushdown requires the whole predicate to be `element_wise?`),
  and `read_parquet(predicate:)` refuses such a predicate with
  `Prism::UnsupportedOperation` naming the node. **Behaviour change**: a windowed
  predicate used to run per reader batch and return different rows than the
  eager verb.
- A window or a strategy fill inside a group aggregate is evaluated **per
  group**, on that group's slice, instead of once over the whole sorted frame.
  **Behaviour change**: `col("v").shift(1).sum` used to borrow the previous
  group's last row.
- `Series` comparisons unify dtypes instead of demanding identical ones, so
  `df["i"] > df["f"]` widens to `Float64` as the expression already did.
  **Behaviour change**: a mixed-dtype comparison used to raise
  `Prism::DtypeError`.
- Typed frames validate what a row decodes, not the exact Arrow dtype: a
  `String` field accepts `utf8`/`large_utf8`/`utf8_view`, `Bytes` accepts every
  binary encoding, and `Time` accepts every timestamp, date and time dtype. The
  error names the field, the declared type and the accepted dtypes.
  **Behaviour change**: those columns used to be untypeable.
- `make examples` runs every example except the interactive viewer, and the
  examples are documented chapter by chapter.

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

- A comparison evaluated its computed operand **twice** per chunk: the
  out-of-range literal fold materialized the operand to read its dtype and then
  evaluated it again for the kernel. Harmless for a column reference, wrong for
  anything with per-execution state — a `shift`/`fill_null(strategy:)` predicate
  advanced its carry twice and answered for the wrong rows.
- Integer `Series#sum`/`#mean` raised `OverflowError` on a multi-chunk column
  whose total `Arrow.sum` wraps: the per-chunk fold used Crystal's checked `+`.
  The fold now uses `&+` for integers, so chunking cannot change a total.
- `read_parquet` and `Prism.scan_parquet(...).filter(...)` returned different
  rows from `DataFrame#filter` for a windowed predicate (see the pushdown change
  above).
- The typed-frame error message named only the dtype that arrived; it now names
  the declared Crystal type and what it accepts.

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

- `arrow-cr` bumped to `fab3c36` (from `ca106f2`): the CSV-reader performance
  report is closed. The reader now feeds the `Utf8`/`Utf8View` builders from the
  CSV byte slices (no per-cell `String`), scans plain runs without a per-byte
  call and validates UTF-8 without allocating; on the report's 1e6x4 all-Utf8
  probe it went from 367-511 ms to 201-227 ms, level with Crystal's stdlib
  `CSV.parse` plus the same four builders (201-258 ms, down from a 1.9x gap).
  A typed read stays at 1.44x the all-Utf8 read. No open shard reports remain.
- `arrow-cr` bumped to `59381cd` (from `ca106f2`): reconciliation batch 43 for
  `arrow-arith`'s `numeric.rs` (the 22 test IDs are ported, and the scalar
  `date32_*_opt`/`date64_*_opt` calendar helpers now exist), the Decimal128/256
  `rank` fix (`can_rank?` and `rank` agree again; upstream ranks the physical
  integer, so `shard_issues/arrow-cr.5.md` is fixed and now
  `arrow-cr.done.5.md`), and the first CSV-reader performance fix — the per-field
  `IO::Memory`, the per-cell validation `String` and the second `String` pass are
  gone, taking the all-Utf8 reader from 730-900 ms to 546-586 ms on a 1e6x4 probe
  (stdlib 277-310 ms; `shard_issues/arrow-cr.4.md` stays open against the 1.25x
  bar). Nothing Prism relies on moved: integer division still raises on a zero
  divisor, a safe cast still nulls an unfit value, and Prism's
  `require_rankable` still excludes decimals as a Polars-semantics choice rather
  than a workaround.
- `arrow-cr` bumped to `ca106f2` (from `064ece4`): 55 commits, and the C++ extension
  track landed chunks 1–4 — dictionary/run-end encode+decode, the cumulative family
  (`cumulative_sum/prod/min/max/mean`), ASCII and UTF-8 string kernels (case, trim,
  character predicates), and statistics (`Arrow.mean`, `variance`, `stddev`), plus
  `fill_null_forward/backward`, `if_else`, list kernels (`list_flatten`,
  `list_parent_indices`, `list_value_length`) and a `ChunkedArray` container.
  Nothing Prism relies on moved: integer division still raises on a zero divisor
  (which `Binary#nullable?` depends on), a safe cast still nulls an unfit value
  (so `Coerce.cast_exact` still raises), and `can_rank?` still claims decimals
  (`shard_issues/arrow-cr.5.md` stays open). Two measured follow-ups are queued:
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
