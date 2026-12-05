# Prism — implementation plan

> **How to resume:** read the **Where we are** block below, then run `make lint`
> and `make test`. Full checklist: [docs/resuming.md](../docs/resuming.md).

`Prism` is a Crystal DataFrame library built on
[`dsisnero/arrow-cr`](../docs/development.md#dependencies) (Apache Arrow) and
`dsisnero/parquet-cr` (Apache Parquet). It provides an expression-based,
column-oriented table type over Arrow record batches, with eager and lazy
execution, Parquet/CSV/IPC interchange, and optional compile-time typed
schemas.

The proposed sketch that started this project lives at the bottom of this file
under [Appendix A](#appendix-a--the-original-proposal). Where the implemented
design differs, the difference is recorded in
[§7 Deviations](#7-deviations-from-the-proposed-sample-api) rather than left
implicit.

---

## Where we are

*Updated 2026-12-05.*

**Start here:** `git status` (must be clean), then `make lint`, `make docs-lint`
and `make test` (964 examples, ~30 s warm). The table below is the only place
that tracks status; do not re-derive it from `git log`.

**Current focus:** none — Phases 0–68 are closed and nothing is queued. The next
unit of work is a new phase chosen from item 3 (the next probe below).

**State:** `0.2.0` is released — tagged `v0.2.0` on 2026-11-03, re-pointed the
same day at the commit that carries Phase 26 (`is_in`,
`read_csv(infer_rows: 0)`) because those closed two gaps a consumer was tracking
and the tag had not left the machine. Everything since is **Phases 27–68**, on
`main` and unreleased: the oracles and fixes for the sort engine, `concat`,
unique names, `fill_null`, nullability and casts, the IO round trip and option
matrix, the expression layer over `arrow-cr`'s kernels, the `Series` verbs and
statistical aggregates, typed-frame parity, lazy parity (`top_n`,
`with_row_index`, one-call aggregates), the join key dtypes and the coalesce
rule, `cast(overflowing: true)`, the display work (plain, styled, `bubbles`), the
error-context matrix, the CSV reader/inference fixes, the `Series` comparison and
`group_by` key matrices, the `Values` materialization and Arrow round-trip
matrices, the lazy plan matrix, the expression dtype matrix, the chunk boundary
matrix (with the nullability union that makes chunked frames buildable), the
Arrow/IO guide that ports the dependencies' own examples, the Parquet schema
metadata round trip (Phase 67), and the reconciliation with the pre-rewrite
`main` (Phase 68: the six Polars-chapter examples, `make docs-lint`, and
`Expr#fill_null(strategy:)`). The phase table below is the record; no phase is
open.

**Dependencies verified against:** `arrow-cr` `4cea6a1` (bumped 2026-11-06 by a
full `shards update` from `fab3c36`: 28 commits of `arrow-ord` comparison/sort
reconciliation (batches 44–49, the families `SortEngine` and the row keys lean
on), `arrow-arith` parity, and extension chunk 7: `Arrow.cast_overflowing` —
Polars' `CastOptions::Overflowing` as a kernel, which Phase 53 exposes). The
semantics Prism relies on are unchanged and the suite is green against the pin:
integer division still raises on a zero divisor, a safe cast still nulls an unfit
value (so `Coerce.cast_exact` still raises), `rank` agrees with `can_rank?` for
every decimal width, and the bounded sort, the `can_sort_to_indices?` guard
(Phase 23) and the `is_in` hash probe behave as before. `parquet-cr` `25a889e`
(both `branch: main`, resolved from GitHub). `shard.lock` and `lib/` are
gitignored, so this line is the record of what the suite below was run against.

**Next up, in order** (each is one atomic commit):

1. **One open report, nothing queued.** `shard_issues/arrow-cr.6.md` (a
   millisecond duration materializes 1000x too small) is with upstream; Prism
   scales the value itself in `Values.duration_value`, and both spec that pin it
   become the regression proof when `arrow-cr` fixes it (then rename it
   `.done.6`). Everything else deferred is in [§17](#17-deferred-work) with an
   explicit trigger: Polars' CSV `extra_columns`/`missing_columns` (when a caller
   hits either), the three
   kernel-gated items (`fill_null` a dictionary value, `fill_null(strategy:)` on
   containers, `overflowing:` on a decimal→integer pair), and the local folder
   rename (owner action). None of them waits on Prism code.

2. **Upstream, in this order** (a report or a bumped dependency, not a Prism
   phase). `ca106f2` closed the string-case/trim and statistics asks, `fab3c36`
   the CSV reader and decimal-rank reports, and `4cea6a1` the wrapped cast; what
   remains is:
   - **PL-1 uniqueness/value_counts** (`is_unique`, `is_duplicated`, `n_unique`,
     `value_counts`, `mode` for a whole column). Prism hand-rolls all of it with
     row-encoded hash sets — measured 104 ms per 1e5 groups for `n_unique`
     against 46 ms for `sum` — and has no `value_counts` verb at all.
   - **PL-2 `median`/`quantile`** (then `arg_min`/`arg_max`): 178 ms per 1e5
     groups against 46 ms for `sum`, because Prism filters and sorts per group.
     (`mean`/`variance`/`stddev` landed; `mean` is slower than Prism's
     `sum/count`, so only `std`/`var` are worth using.)
   - **Nested comparison kernels** (found in Phase 59): `Arrow.eq`/`lt`/… refuse
     list/struct/map (`Nested comparison … hint: use make_comparator`), so Prism
     refuses those comparisons with a `DtypeError` naming the column. A port of
     the nested comparator, or a documented refusal, would let one side stop
     special-casing it.
   - **Fill kernels for dictionary/containers** (Phase 57): forward/backward
     cover the primitive, string and binary layouts only.
   - **C++ chunk 3 deferred tail** `replace`/`split`/`find`/`count_matches` — the
     case and trim kernels landed, these did not.
   - **Unary math** (`abs`/`sign`/`round`/`floor`/`ceil`/`sqrt`/`pow`/`log`):
     still absent from `arrow-cr`, still promised nowhere.
   - **Not worth asking for**: `is_between`/`is_close` (composable), `top_k`
     (bounded sort already, Phases 18/20), `mean`/`count` (at the floor), hash
     aggregates (Prism's one-pass grouped aggregation is faster), `pivot`/`melt`
     (shape, and a non-goal).

3. **A new Prism phase starts from a probe.** One screen of calls across a
   surface the oracles do not reach has found something in most phases since 27;
   Phases 48–65 alone turned up the join coalesce rule, the join-key dtype gap,
   the display grid break, the typed-frame verb surface, a column-less `hstack`,
   the no-op `fill_null`, the invalid-date read, the three `Series` comparison
   gaps, the `LargeList` materialization crash, the pruned `group_by` error
   context, the silently-null malformed temporal dtype, the names-only schema
   mismatch, the scan window a second limit replaced, the aggregate and cast
   dtypes that `dtype` promised but `eval` could not produce, and the nullability
   inference that made a chunked frame almost impossible to build. Each probe
   leaves its matrix behind (`multi_batch_spec`, `scan_spec`, the display,
   combine, fill_null, csv_inference, series_compare, group_by_keys,
   values_matrix, roundtrip, plan_matrix, error_context, bubbles, dtype_matrix,
   chunk_matrix and schema_metadata specs), so a later change fails a spec
   instead of a downstream
   query. The expression dtype matrix (Phase 64) guards the `dtype`/`eval`
   agreement for every node and the chunk matrix (Phase 65) guards the chunk
   boundaries and the nullability union; the next oracle comes from a fresh probe
   over a surface those matrices do not reach.

4. **`0.2.1` waits for a consumer.** `0.2.0` is tagged; Phases 27–66 are
   unreleased and the changelog's `[Unreleased]` section already describes them
   (`Series` verbs and aggregates, typed-frame and lazy parity,
   `cast(overflowing:)`, `bubbles`, the IO/display/compare fixes, the schema-diff
   message, the `LargeList` read fix, the scan-window composition, the expression
   dtype matrix, the nullability union and the Arrow/IO guide). The tag
   goes on when a consumer needs one, not on a schedule; before tagging, run
   `PRISM_COMPILE_SPECS=1 PRISM_EXAMPLE_SPECS=1 make test` and refresh
   [docs/benchmarks.md](../docs/benchmarks.md) if the numbers moved.

**Closed, do not re-open:** hash-based grouping. Measured twice. Before Phase 15
the sort was under 4% of a 1e5-key group-by; after Phase 15 the aggregates are
nearly free and the sort plus the row gather *is* the floor — and the contiguous
ranges it produces are exactly what lets one pass reduce every group (§14). A
hash table would trade one sort for a per-group gather, which is the work
vectorization just removed.

**Gates:** `make lint` + `make docs-lint` + `make test` green, **964 examples**.
`PRISM_COMPILE_SPECS=1` adds the two compile-failure specs (**966**, ~13 s) and
`PRISM_EXAMPLE_SPECS=1` adds the eleven example specs (**975**, ~2 min); with both
set the suite is **977**. Run both before a release.

**Last commits:** `v0.2.0` is tagged on the release commit (changelog merged for
phases 12–25, version at `0.2.0` since `66d11a8`, the Polars page linked from the
README). Per phase, on `main`: `326a0b4` ergonomics, `a7f1cd7` rows,
`2eac6e4` intervals and dictionary float keys, `414cf68` vectorized aggregation,
`cd473ea` group_by pruning, `b308373` nested float keys, `36aa01b` list-view keys
plus the `arrow-cr` report, `30f28a9` the bounded sort, `79a035b` `top_n`,
`297ff04` multi-key passes, `820d447` `SortEngine`, `2125335` single nested keys,
`8a2cd37` the `arrow-cr` fix, `6e573ae` row-encoded sort, `ab6429c` conditionals,
`01f63e4` the `fill_null` rule and `d3ca061` the Polars/arrow-rs verification of
phases 27–30; then `5739801` the Phase 31 nullability rule, `5e21632` the
`arrow-cr` `064ece4` bump (and the C16 correction), `ff3327d` the Phase 32 IO
round-trip oracle and `2220ccf` the status-block record; phases 33–68 follow
them, the last being the reconciliation with the pre-rewrite `main`
(`4cd4c70`, Phase 68).
Everything is on `main`, `v0.2.0` is the current release, and nothing is pending,
so a new feature starts from a clean tree.

**Owner actions, not code:**

- Optional: rename the local checkout folder `dataframe/` → `prism/` (Phase 10).
  The repository is already `dsisnero/prism`; nothing references the folder name.

| Phase | Scope | Status |
| --- | --- | --- |
| 0 | Project scaffolding, dependency wiring, gates | **done** |
| 1 | Foundation: `DataFrame`, `Series`, schema, construction | **done** |
| 2 | Expressions: AST, DSL, evaluation, coercion | **done** |
| 3 | Eager verbs: `select`, `filter`, `with_column`, `sort_by`, … | **done** |
| 4 | `group_by` + aggregations | **done** |
| 5 | Joins and row/column concatenation | **done** |
| 6 | IO: Parquet, CSV, IPC (read + write, streaming) | **done** |
| 7 | `LazyFrame` + optimizer (projection/predicate pushdown) | **done** |
| 8 | Compile-time typed schemas | **done** |
| 9a | Display: plain table, optional `lipgloss` styling | **done** |
| 9b | API parity: lazy verbs, `Series` element-wise methods | **done** |
| 9c | Expression coverage: literal folding, decimals, dictionaries | **done** |
| 9d | Optimizer and performance parity (joins, slice, benchmarks, `arrow-row`) | **done** |
| 9e | Examples, memory notes, property oracles, v0.1.0 tag | **done** |
| 10 | Repo/GitHub rename `dataframe` → `prism` | **done** (local folder optional) |
| 11 | Post-v0.1.0: decimal arithmetic, nested materialization, `v0.1.1` | **done** |
| 12 | RedAmber ergonomics: masks, `remove`, ranges, `-` sorts, one-call aggregates | **done** |
| 13 | Rows: `DataFrame#rows` and `define_schema`-generated `S::Row` | **done** |
| 14 | Value coverage: interval materialization and dictionary float keys | **done** |
| 15 | Vectorized grouped aggregation: one pass across all groups | **done** |
| 16 | Eager `group_by` prunes unread columns before the sort and gather | **done** |
| 17 | Nested float keys canonicalized (struct, list, list-view, fixed-size list, map) | **done** |
| 18 | Bounded sort: a pinned window passes its limit to `lexsort_to_indices` | **done** |
| 19 | `v0.2.0` release prep: changelog for Phases 12–18, benchmark refresh | **done** (tag owner-gated) |
| 20 | Eager `top_n`: the fast spelling of `sort_by(...).head(n)` | **done** |
| 21 | Multi-key sort as stable single-key passes | **done** |
| 22 | Sort strategy by dtype, shared by `group_by` (`Prism::SortEngine`) | **done** |
| 23 | Single nested keys sort, so `group_by` accepts them (fix landed in `arrow-cr`) | **done** |
| 24 | Row-encoded multi-key sort for two or more variable-length keys | **done** |
| 25 | Conditional expressions: `if_else` and `case_when` | **done** |
| 26 | `is_in` set membership, and `read_csv(infer_rows: 0)` as documented | **done** |
| 27 | Property oracles for the sort engine, and `is_in` on dictionary columns | **done** |
| 28 | `concat` diagnostics, and zero-row frames in a schema check | **done** |
| 29 | Unique output names in `rename`, `select` and `group_by` | **done** |
| 30 | `fill_null` fills only what the value fits | **done** |
| 31 | One nullability rule: `Expr#nullable?`, and casts that never invent nulls | **done** |
| 32 | IO round-trip oracle, and CSV stops losing values | **done** |
| 33 | A CSV `schema:` names columns (by name, not by position) | **done** |
| 34 | The lazy verbs take every call shape the eager ones do | **done** |
| 35 | `cast(strict: false)`: the nulling opt-out, on all four surfaces | **done** |
| 36 | View, run-end and `Decimal256` columns materialize and print | **done** |
| 37 | Expressions over the kernels that already exist (string, temporal, shift/diff/rank) | **done** |
| 38 | Use the kernels `ca106f2` landed: string case/trim, and `std`/`var` delegation | **done** |
| 39 | `fill_null(strategy:)`: forward/backward fill over Arrow's kernels | **done** |
| 40 | Column-level expressions (`shift`/`diff`/`rank`) on a chunked frame | **done** |
| 41 | `rank` accepts decimal columns, now that the kernel ranks every width | **done** |
| 42 | `Series` verbs: arithmetic, `sort`, `slice`/`head`/`tail`, and one arithmetic dtype table | **done** |
| 43 | `Series#std`/`#variance`/`#median`, the aggregates `Expr` already had | **done** |
| 44 | Typed frames expose the frame's row/schema verbs; reserved field names are rejected up front | **done** |
| 45 | `group_by` keys and aggregates declare the nullability `Expr#nullable?` can prove | **done** |
| 46 | `LazyFrame#top_n`/`#with_row_index`, and the multi-row-group scan oracle | **done** |
| 47 | Lazy one-call aggregates over the rule both `GroupBy` surfaces share | **done** |
| 48 | Join coalescing drops the right key column, whatever the keys are called | **done** |
| 49 | IO options round-trip; an empty frame keeps its CSV header; BOM and batch_size handled | **done** |
| 50 | Join keys match through a lossless numeric common dtype; the key dtype matrix | **done** |
| 51 | Display matrix: cells escape control characters, containers truncate, odd limits favour the head | **done** |
| 52 | `require "prism/bubbles"`: `DataFrame#to_bubbles_table`, and the viewer uses it | **done** |
| 53 | `cast(overflowing: true)`: Polars' `wrap_numerical` on all four surfaces | **done** |
| 54 | Styled-renderer matrix: every border, wide cells, the labelled fallback, no empty box | **done** |
| 55 | Error-context matrix: every failure path names the column, mask or expression | **done** |
| 56 | `concat`/`hstack` matrix: chunking, nullability, seeds, and a column-less `hstack` | **done** |
| 57 | `fill_null` matrix: the three forms, flags, chunk carry, and the no-op fill | **done** |
| 58 | CSV inference matrix: value shapes, and a date shape that cannot parse reads as text | **done** |
| 59 | `Series` comparison matrix: dtype unification, the literal fold, and nested refusal | **done** |
| 60 | `group_by` key matrix: every dtype, chunking and null policy; plus the `LargeList` read crash | **done** |
| 61 | `Values` materialization matrix: every dtype, slices, chunks; and malformed temporal units refused | **done** |
| 62 | Arrow round-trip matrix: every dtype through `from_arrow`/`to_arrow`, and schema diffs that name the column | **done** |
| 63 | Lazy plan matrix: eager parity, plan shape, pushdowns; and limit windows that compose on a scan | **done** |
| 64 | Expression dtype matrix: every node's declared dtype against the one it produces; aggregates and casts refuse what they cannot feed | **done** |
| 65 | Chunk boundary matrix: one batch and many agree; nullability is a bound, so stacking batches and frames unions it | **done** |
| 66 | The dependencies' examples, ported: an Arrow/IO guide, a runnable interop example, and the README refreshed | **done** |
| 67 | Parquet schema metadata round trip: the footer's `ARROW:schema` keys and schema-level metadata reach the frame, and the verbs that preserve a table keep them | **done** |
| 68 | Reconciliation with the pre-rewrite `main`: the Polars-chapter examples, `make docs-lint`, `Expr#fill_null(strategy:)`, and the remote oracle cases folded into one matrix each | **done** |

---

## 1. What we are building

A library that makes Arrow-backed tabular data pleasant in Crystal:

- **Column-oriented.** A table is a logical sequence of named, typed columns;
  physical values live in Arrow arrays.
- **Expression-based.** Transformations are values (`col("price") * col("qty")`),
  not callbacks, so they can be inspected, type-checked, composed, and pushed
  down into readers.
- **Streaming-friendly.** Chunked storage means a multi-gigabyte Parquet file
  can be filtered and projected without materialising it — Parquet's
  `ProjectionMask` and predicate pushdown do real work.
- **Interoperable by construction.** Every boundary type is an `arrow-cr` type.
  There is no separate DataFrame schema dialect and no row-conversion tax.

## 2. Non-goals for v0.1

- No index/row-label semantics (pandas `set_index`). Rows are positional.
- No `pivot`, `melt`, window functions, or time-series resampling.
- No SQL surface, no query-string parser.
- No multi-threaded execution engine; the optimizer is rule-based and
  single-threaded.
- No async/object-store IO (`parquet-cr` has it; we expose only the sync path).
- No Arrow Flight.
- No pandas/Polars API emulation beyond the verbs listed in §6.

## 3. Ground rules from the dependencies (verified)

These were confirmed by compiling and running against the sibling checkouts, not
read off documentation. They drive several design decisions.

### 3.1 What `arrow-cr` already gives us

| Need | Available | Notes |
| --- | --- | --- |
| Typed columns | `Arrow::Int64Array`, `Float64Array`, `BooleanArray`, `StringArray`, … | `PrimitiveArray(T)` aliases |
| Schema | `Arrow::Schema`, `Arrow::Field`, `Arrow::Fields`, `Arrow::Metadata` | field lookup by name/index |
| Type introspection | `Arrow::DataType` + `Kind` enum, `#integer?`, `#floating?`, … | one class, not a union |
| Row chunk | `Arrow::RecordBatch` | `#column`, `#[]`, `#select_columns`, `#slice`, `#project` |
| Predicate filter | `Arrow.filter_record_batch(batch, mask)` | kernel, not a batch method |
| Row gather | `Arrow.take_record_batch(batch, indices)` | |
| Sort indices | `Arrow.lexsort_to_indices([SortColumn, …])` | multi-key, per-key options |
| Group boundaries | `Arrow.partition(columns) : Partitions` | requires pre-sorted input |
| Aggregates | `Arrow.sum_array/min_array/max_array`, `sum/product/min/max` | numeric; no `mean`/`count` kernel |
| Arithmetic | `Arrow.add/sub/mul/div/rem/neg` | **same dtype only** |
| Comparison | `Arrow.eq/neq/lt/lt_eq/gt/gt_eq/distinct/not_distinct` | propagates nulls |
| Cast | `Arrow.cast(array, dtype)`, `Arrow.cast_with_options` | |
| Combine chunks | `Arrow.concat_batches(schema, batches)` | identical dtypes required |
| Display | `Arrow.pretty_format_batches`, `Arrow.print_batches` | usable as a starting point |

### 3.2 What `parquet-cr` gives us

| Need | Available |
| --- | --- |
| Read batches | `Parquet::Arrow::ParquetRecordBatchReaderBuilder.try_new(file_reader).build` → `Iterator(Arrow::RecordBatch)` |
| File handle | `Parquet::File::SerializedFileReader.new(Parquet::File::FileChunkReader.new(path))` |
| In-memory handle | `…BytesChunkReader.new(bytes)` |
| Projection pushdown | `Parquet::Arrow::ProjectionMask.columns(builder.parquet_schema, names)` |
| Predicate pushdown | `with_row_filter(RowFilter.new(ArrowPredicateFn.new(mask) { |batch| … }))` |
| Slice pushdown | `with_offset(n)`, `with_limit(n)` |
| Row-group pruning | `with_row_groups([0, 2])`, `with_row_selection(...)` |
| Batch sizing | `with_batch_size(n)` (default 1024) |
| Write batches | `Parquet::Arrow::ArrowWriter.try_new(io, schema, props)`, `#write`, `#close` |
| Compression | `Parquet::Compression::SNAPPY`, `.zstd(3)`, `.gzip(9)`, … |
| Writer props | `Parquet::File::Properties::WriterProperties.builder` |

### 3.3 Constraints this imposes (and how we handle each)

#### C1. There is no `Arrow::Table`

`arrow-cr` exposes `RecordBatch` only. A multi-chunk table must be built here.
**Decision:** `Prism::DataFrame` owns `Array(Arrow::RecordBatch)` plus one
`Arrow::Schema`; `#to_arrow` concatenates on demand.

#### C2. Kernels are free functions, batches have no verbs

`RecordBatch` has `slice`/`project`/`select_columns` but no `filter`, `take`,
`sort`, or `concat`. **Decision:** `Prism::DataFrame` verbs wrap the kernels;
no monkey-patching of `Arrow` anywhere (see
[docs/coding-guidelines.md](../docs/coding-guidelines.md)).

#### C3. Mixed-dtype arithmetic raises

`Arrow.mul(Float64Array, Int64Array)` raises
`ArrowError: Invalid arithmetic operation`. **Decision:** the expression engine
performs explicit numeric coercion (§8.2) and inserts `Arrow.cast` before
calling kernels. Users never see the raw error.

#### C4. `ArrayBase` has no generic value extraction

`to_a`, `size`, `count` live on the *typed* leaf classes (`Collection(V)`), not
on `ArrayBase`, and the return type depends on the dtype. **Decision:** add
`Prism::Values.extract(array : Arrow::ArrayBase) : Array(...)` with a
`DataType::Kind` dispatch mirroring `Arrow.make_array`, used by `Series#to_a`
and by display formatting. This is a Phase 1 deliverable, and the single place
where dtype dispatch is allowed to live.

#### C5. `Arrow.partition` needs pre-sorted, pre-grouped input

It returns row ranges only when equal keys are adjacent, and `SortOptions`
defaults to *ascending, nulls first*. **Decision:** `group_by` is
`lexsort_to_indices` → `take_record_batch` → `partition` → per-range aggregate.
Null keys form their own group; placement is configurable
(`null_keys: :first | :last | :drop`, §8.1).

Polars has the same two representations and picks by data shape: hash-based
(`GroupsType::Idx`, first index + index list) by default, sort-based
(`GroupsType::Slice`, contiguous `[start, len]` pairs) when keys are sorted. We
always take the slice path because it yields `RecordBatch#slice` views instead
of index lists, and because it makes output order deterministic instead of
unspecified. Two measurements have since closed the hash alternative on
evidence: before Phase 15 the key's sort was under 4% of a 1e5-group `group_by`,
and after it the aggregates are nearly free, so the contiguous ranges are what
let one pass reduce every group — a hash table would trade the sort for a
per-group gather (§14).

#### C6. No `mean`, `count`, or `count_distinct` kernels

**Decision:** compose them. `mean = sum / non_null_count` with the result
promoted to `Float64` (integers included); `count` uses `ArrayBase#count`
(non-null rows) with an explicit `count_all` for `len`.

#### C7. Named arguments become a `NamedTuple`, not a macro

Crystal methods accept a double splat: `def f(**named)` collects call-site
named arguments into a `NamedTuple` (verified). A **macro** with `**named` also
works, but is the wrong tool here: a macro defined inside a class expands at the
call site *without the receiver*, so `df.with_columns(a: x)` would expand to a
receiverless call. **Decision:** named-argument APIs (`with_columns`,
`GroupBy#aggregate`) are plain methods using `**named`, each also offering a
`Hash` overload for runtime-built names.

```crystal
def with_columns(**named) : DataFrame
  named.each { |name, expr| ... }
end
```

#### C8. A macro parameter named `name` breaks named arguments

`macro define_schema(name, **fields)` called as
`define_schema(User, name: String)` fails to compile ("undefined constant
User") because `name:` binds to the positional parameter. **Decision:** the
schema macro's first parameter is `schema`, never `name`; this is recorded as a
comment in the macro source.

#### C9. `&` binds tighter than `==` in Crystal

Verified: `a == b & c > d` parses as `((b & c) > d)`. **Decision:** boolean
expression composition must use parentheses, and `Expr#and` / `Expr#or` are
provided as the safe spelling. Documented as the number-one user gotcha (§8.5).

#### C10. `Parquet` and `Arrow` writers/readers are strict about types

`ArrowWriter#write` (not `write_batch`) rejects mismatched schemas;
`with_projection` does not coerce. **Decision:** `write_parquet` validates the
target schema first and raises `Prism::DtypeError` with the column name, rather
than letting `Parquet::ArrowError` surface without context.

#### C11. `value`/`value?` are not null-aware

Verified in `arrow-cr`: `PrimitiveArray#value(i)` returns the *physical* slot
(`0.0` for a null float) and `value?(i)` only guards the bounds. The null-aware
accessors are the `Collection` ones: `arr[i]` → `T?` (raises `IndexError` out of
range) and `arr[i]?` → `T?` (returns `nil` out of range). **Decision:**
`Prism::Series#value`/`#[]` use the null-aware path, and `Prism::Values` — the
single dtype-dispatch point (C4) — reads through `[]?` so a null can never leak
out as a zero. Specs assert this explicitly.

#### C12. `arrow-cr` has no `ChunkedArray`, and that is deliberate

`arrow-rs` does not implement a chunked-array type; it recommends
`Vec<ArrayRef>` and leaves rechunking to the consumer. Verified: no
`ChunkedArray` exists anywhere in `arrow-cr`. **Decision:** `Prism::Series` holds
`Array(Arrow::ArrayBase)` — one entry per frame batch — and every aggregate
reduces each chunk with the Arrow kernel, then folds the partials (Polars does
the same with its own `ChunkedArray`). **Verbs never call `#to_arrow`.** Only the
edges do: `#to_a`, `#to_arrow`, `#each`, display, and file writers.

#### C13. `Arrow.merge` compacts its inputs; `Arrow.zip` is row-aligned

Verified by running it: `merge(mask, truthy, falsy)` consumes `truthy` only at
`true` positions, in order — the arrow-rs contract. Passing a full-length array
to fill nulls silently shifts values and drops the tail (a 3-row fill produced
`[1.5, 0.0, nil]`). `zip` requires full-length arrays or length-1 scalars and
selects per row, which is what expressions produce. **Decision:**
`fill_null`/`coalesce` use `Arrow.zip`; `merge` is only for compacted inputs.

#### C14. `!` is a Crystal pseudo-method and cannot be overloaded

`def !` fails to compile ("'!' is a pseudo-method and can't be redefined"), so
`!expr` can never build an expression. **Decision:** boolean negation is
`.not`; `&`/`|` operators remain available for composition with mandatory
parentheses (C9).

#### C15. Arrow kernels reject a `Datum` union argument

The kernels are untyped methods that resolve `numeric_datum`/`zip_datum`
overloads against static types, so passing `ArrayBase | Scalar(ArrayBase)`
fails to compile even though both members are supported. **Decision:**
`Prism::Kernels.apply_op` narrows the union, then calls a generic `apply` that
Crystal instantiates once per operand-type pair — one written op table, four
compiled variants, and scalars still broadcast inside Arrow.

#### C16. `Field#with_*` return copies, and `with_schema` only adds fields

`Field#with_name`, `with_data_type`, `with_nullable` and `with_metadata` return
a copy and leave the receiver alone (verified against `arrow-cr` `064ece4`; the
earlier note that they mutate was wrong and Prism's `field.copy.with_name(...)`
was belt-and-braces — the copy was dropped in the `064ece4` bump). Only the two
in-place spellings mutate: `metadata_mut` hands out the metadata, and
`with_dict_is_ordered` assigns to the receiver and returns `self`.

`RecordBatch#with_schema` requires the new schema to be a **superset** of the
current one, so it cannot express a rename. **Decision:** rename does
`field.with_name(...)` and rebuilds each batch with
`Arrow::RecordBatch.new(schema, batch.columns, batch.num_rows)`; that keeps the
arrays and copies nothing.

#### C17. `select` is a Crystal keyword

`select` starts the channel-select expression, so a receiverless `select(...)`
inside `DataFrame` is parsed as the keyword and fails with "expecting when, else
or end". **Decision:** internal calls use `self.select(...)`; the public method
name is unchanged because `df.select(...)` parses fine.

#### C18. There is no dedupe kernel, and `uniq` is the slow path

Verified in `arrow-cr`: no `unique`/`count_distinct`/`value_counts` kernel exists
(nor in `arrow-rs`). What exists is:

| API | What it actually is |
| --- | --- |
| `Arrow.partition` | typed boundary detection via `cmp::distinct` on adjacent rows — the Arrow-native primitive |
| `Arrow.sort_to_indices` | typed per-dtype sorts (`sort_primitive`, `sort_byte_items`, …) |
| `ArrayBase#uniq` | a **Crystal-level** sort driven by a `DynComparator` closure, allocating one `Int32` per row |
| `Arrow.distinct(lhs, rhs)` | element-wise comparison of two arrays, *not* dedupe |

**Decision:** distinct goes through sort → `partition` → `take`, and `n_unique`
uses `Aggregates.count_distinct` (typed sort + partition) rather than
`array.uniq`. Polars' `unique_stable` uses a Rust hash set instead; its
non-stable `unique` sorts, which is the shape used here. The stable path is
therefore O(n log n) rather than O(n).

**Correction after checking `arrow-rs` directly:** the missing piece is not a
*hashing* kernel. `arrow-rs` has none either — hashing is not part of the Arrow
specification, which defines memory layout and IPC only, and `arrow-rs` uses
`ahash` internally for dictionary interning. What `arrow-rs` does provide is the
**`arrow-row` crate**: `RowConverter`/`Row`, a canonical byte encoding of one or
more columns (1-byte null sentinel, big-endian values, sign bit flipped for
signed integers, IEEE `totalOrder` for floats, block encoding for strings) built
so that `memcmp` gives the correct ordering. That — not a hash function — is the
primitive that makes O(n) distinct and unboxed join keys possible.

**Resolved 2026-11-01:** `arrow-row` landed in `arrow-cr` (Phase 13 there), so
`Prism::RowKeys` uses `Arrow::RowConverter` for joins, `distinct`, `unique` and
`n_unique`. The earlier sort-based distinct path and the boxed `Array(Value)`
join keys are gone; see [§14](#native-row-encoding-for-keys). Because the row
format is `totalOrder`, float key columns are canonicalized before encoding, so
keying follows `==` (`-0.0 == 0.0`, every NaN one key) and `group_by` — which
sorts canonical keys — agrees with `distinct`.

#### C19. `Arrow.take_record_batch` reuses the source schema

`take_record_batch` gathers columns and then validates them against the *source*
schema, so taking with a null index into a non-nullable column raises
`ArrowError: Column 'id' is declared as non-nullable but contains null values`.
Outer joins need exactly that. **Decision:** `Prism::Join` gathers column by
column with `Arrow.take` and rebuilds the batch against a relaxed (all-nullable)
schema, then `compose` restores the precise nullability on the final schema.

#### C20. `parquet-cr`'s row filter corrupted null-bearing columns (fixed)

**Resolved 2026-11-01** in `parquet-cr` `5883ff1` ("port: Align row-filter
skips with definition levels"), merged to `main`, which aligns the skip with
definition levels in `src/parquet/column/reader.cr`. Prism re-enabled
`with_row_filter`, so Parquet predicates prune per row group again, and
`spec/prism/io/parquet_spec.cr` keeps the reproduction as a permanent guard.
The report lives at
[`shard_issues/parquet-cr.done.2.md`](../shard_issues/parquet-cr.done.2.md).

Original finding, kept because it explains the guard: a row filter used to shift
columns containing nulls by one row per null while leaving null-free columns
correct. Write a 5-row frame (`region` Utf8 with
a null, `price` Float64 with a null, `qty` Int64) and read it with
`with_row_filter(RowFilter.new([ArrowPredicateFn.new(qty_mask) { ... }]))` for
`qty > 2`, where the mask logged by the predicate is `[F,F,T,T,T]`:

| Column | Result | Correct |
| --- | --- | --- |
| `qty` (Int64) | `[3, 4, 5]` | yes |
| `flag` (Boolean) | `[true, false, true]` | yes |
| `region` (Utf8) | `["east", "west", "east"]` (rows 0,1,2) | no |
| `price` (Float64) | `[30.0, 40.0, 10.0]` (rows 2,3 then row 0) | no |

The predicate's own mask is correct, so the fault is in how the reader applies
the selection to the other column readers, not in predicate evaluation.
**Decision:** Prism does not call `with_row_filter`; the `predicate:` argument
filters in memory after a projected read. Projection pushdown, the other half of
the win, still applies. `spec/prism/io/parquet_spec.cr` keeps the reproduction as
a regression guard, and re-enabling pruning is one commented block in
`src/prism/io/parquet.cr`.

**Upstream action:** the report is written as
[`shard_issues/parquet-cr.done.2.md`](../shard_issues/parquet-cr.done.2.md) (numbered per
shard, continuing from `parquet-cr.1` in `amazon_data`), with a standalone
reproducer verified against the pinned checkout. Root cause narrowed: selections
that span a null in a column shift that column's values by one row per null,
while columns without nulls in the same batch are correct.

#### C21. `def select` cannot be written inside a macro body

Reproduced while generating the typed frame: a macro body containing

```crystal
def select(& : {{schema}} -> ::Prism::Expr)
```

fails with "unterminated macro", because the parser reads `select` as the
channel-select keyword whenever it appears in macro-expanded code. A named block
parameter (`&fn`) fails the same way; renaming the method (`pick`) works, and the
same `def select` in ordinary code is fine. **Decision:** `Prism::TypedVerbs(S)`
declares the shared typed-frame verbs in ordinary code, and the generated struct
only `include`s that module plus the per-field accessors. `define_schema` also
lives inside `module Prism` (a top-level macro cannot be called as
`Prism.define_schema`).

#### C22. A bare `Range` restriction loses dispatch to `Enumerable(T)`

Verified while adding row slicing: with both overloads present,

```crystal
def [](range : Range) : DataFrame            # loses
def [](names : Enumerable(T)) forall T       # wins for Range(Int, Int)
```

`df[1..3]` dispatched to the column-list overload, because a `Range` *is* an
`Enumerable` and the bare generic restriction is not ranked more specific. Naming
the type parameters fixes the ordering: `def [](range : Range(B, E)) forall B, E`.
(The reverse order of the definitions does not help.) **Decision:** the row
overload carries explicit type parameters, with a comment in
`src/prism/dataframe.cr` so nobody "simplifies" it back.

#### C23. A type-restricted splat requires at least one argument

`def sum(*columns : String | Symbol)` cannot be called as `sum` — the compiler
reports "wrong number of arguments (given 0, expected 1+)". An *unrestricted*
splat (`*columns`) accepts zero, but then the element type is unconstrained and
a typo becomes a runtime `ColumnNotFound` instead of a compile error.
**Decision:** one-call aggregates declare the no-argument form as a second
overload, generated alongside the splat by a macro in
`src/prism/group_by.cr`.

### 3.4 Verified end-to-end sketch

This runs today against the sibling checkouts (it is the basis for Phase 1–4
specs):

```crystal
require "arrow-cr"
require "parquet-cr"

region = Arrow::StringArray.from_nullable(["east", "west", "east", nil, "west"])
price  = Arrow::Float64Array.from_nullable([10.0, 20.0, 30.0, 40.0, 50.0])
qty    = Arrow::Int64Array.from_nullable([1_i64, 2_i64, 3_i64, 4_i64, nil])
batch  = Arrow::RecordBatch.from_columns({region: region, price: price, qty: qty})

# predicate -> filter
mask     = Arrow.gt(batch["price"], Arrow::Float64Array.new_scalar(15.0))
filtered = Arrow.filter_record_batch(batch, mask)

# mixed-dtype arithmetic requires an explicit cast (C3)
promoted = Arrow.cast(batch["qty"], Arrow::DataType.float64)
total    = Arrow.mul(batch["price"], promoted).as(Arrow::Float64Array)

# group-by machinery (C5)
idx    = Arrow.lexsort_to_indices([Arrow::SortColumn.new(batch["region"])])
sorted = Arrow.take_record_batch(batch, idx)
Arrow.partition([sorted["region"]]).ranges.each do |range|
  slice = sorted.slice(range.begin, range.size)
  Arrow.sum(slice["price"].as(Arrow::Float64Array))
end

# parquet round trip
sink = IO::Memory.new
props = Parquet::File::Properties::WriterProperties.builder
  .set_compression(Parquet::Compression.zstd(3)).build
writer = Parquet::Arrow::ArrowWriter.try_new(sink, batch.schema, props)
writer.write(batch)
meta = writer.close
```

## 4. Naming and namespace decisions

| Decision | Choice | Rationale |
| --- | --- | --- |
| Top-level module | `Prism` | Owner's choice; short, no clash with Crystal stdlib |
| Table type | `Prism::DataFrame` | Explicit, greppable |
| Lazy table | `Prism::LazyFrame` | Mirrors Polars; unambiguous |
| Column type | `Prism::Series` | Distinguishes a 1-D column from `Arrow::ArrayBase` |
| Expression type | `Prism::Expr` | |
| Entry-point functions | `Prism.read_parquet`, `Prism.read_csv`, `Prism.from_arrow`, `Prism.concat`, `Prism.scan_parquet` | Constructors do not hang off the table type |
| Lazy entry points | `df.lazy` for an in-memory frame, `Prism.scan_parquet` for a file | One per source, matching Polars: `df.lazy()` and `pl.scan_*`. A `Prism.scan(df)` alias existed and was removed (Phase 9e) — "scan" means "read a source lazily", so it was both redundant and misleading; there is no `pl.scan(df)` either, only `pl.LazyFrame(df)`. |
| Bare expression builders | `Prism::DSL` (`include Prism::DSL`) | Keeps `col`/`lit` out of the global namespace |
| Errors | `Prism::Error` and subclasses | See §8.4 |
| Column projection verb | `select` | Relational π. SQL `SELECT` also lists columns, and dplyr, Polars and Arquero all call it `select` |
| Row restriction verb | `filter` | Relational σ. `select` never filters rows in this API |

**`select` means projection, not filtering.** `df.select("a", "b")` keeps rows
and picks columns; `df.filter { ... }` keeps columns and picks rows. The two are
deliberately disjoint, matching SQL/Polars/dplyr. Note the collision with
RedAmber, which uses `select` for row filtering and `pick` for column selection:
a RedAmber habit maps to `filter` and `select` respectively here. The plan node
for projection is `Plan::Select`, and for restriction `Plan::Filter`. Because
`select` is a Crystal keyword (C17), receiverless calls inside the class spell
`self.select`.

**No `Arrow::*` reopening.** `arrow-cr` owns that module. Extending it from a
downstream shard would make `Prism` requireable-but-broken (types defined only
after a second `require`) and would couple us to another shard's names.

**Shard name:** `shard.yml` declares `name: prism` and the entrypoint is
`src/prism.cr`, so consumers write `require "prism"`. The GitHub repository is
`dsisnero/prism` (Phase 10); only the local checkout folder may still be named
`dataframe/`, which is cosmetic and deliberately not part of any commit.

## 4.1 Design influences

Crystal is Ruby-shaped syntax on a statically typed, LLVM-compiled language with
macros, so no single reference library fits. Each contributes one axis:

| Library | Axis | Adopted as | Deliberately not adopted |
| --- | --- | --- | --- |
| [Polars](https://deepwiki.com/pola-rs/polars) | Execution | Expression engine; lazy plan; pass ordering (projection pruning, predicate pushdown, slice pushdown, constant folding, dead-column elimination); contiguous-slice groups (`GroupsType::Slice`) reduced in one pass across all groups (`agg_first`/`agg_last` as a single take, `agg_valid_count` over validity bits) | Common-subplan elimination via `Cache` nodes, join reordering, sort collapse — no payoff at v0.1 scale, and they need plan-level cost modelling |
| [Kotlin DataFrame](https://deepwiki.com/Kotlin/dataframe) | Type safety | Declared schema → generated typed accessors and compile-time column names | Pipeline-wide schema *refinement* (see below) |
| [RedAmber](https://github.com/heronshoes/red_amber) | API feel | Block verbs returning new frames; Arrow as the storage substrate | Ruby-only dynamic typing; we pair blocks with typed `Expr` values |
| [Arquero](https://deepwiki.com/uwdata/arquero) | Verb vocabulary | Small relational verb set (`select`, `filter`, `derive`, `groupby`+`rollup`, `orderby`, `join`) | Its expression-string parser and its "no-copy" claims |
| [Explorer](https://deepwiki.com/elixir-explorer/explorer) | Layering | dplyr-style verbs over a lazy backend, with `collect` as the explicit execution boundary | Backend NIF boundary; Crystal has no runtime boundary to cross |

### The Kotlin limitation, stated plainly

Kotlin DataFrame's typed columns work because of a **compiler plugin**: it hooks
the FIR frontend, uses `@Refine`/`@Interpretable`/`@DataSchema`, and rewrites
return types so that `df.filter { … }.select { … }` tracks the schema through
every call.

Crystal macros have no equivalent. A macro expands at the call site, but it
cannot refine the return type of an arbitrary method based on the schema flowing
through it. Therefore:

- `UserSchema::Frame` is typed **at the declaration boundary**. A misspelt
  field is a compile error, and accessors are typed.
- A verb that changes the schema (`with_column`, `select`, `join`) returns a
  plain `DataFrame`, not a refined frame. Re-declare or re-wrap with
  `S.from_dataframe(...)` to regain typed access.
- This is a hard limitation, not a missing feature to be "fixed later" — it
  would require compiler-plugin support in Crystal. Recorded here so nobody
  plans Phase 8 around it.

Designing a new verb or optimizer pass: read the relevant DeepWiki page in
[`CLAUDE.md`](../CLAUDE.md#design-influences), then add the decision to this
plan rather than leaving it implicit.

## 5. Architecture

### 5.1 Layers

```text
  user code            df.filter { col("a") > 1 }
                              |
  verbs (eager)        DataFrame#filter, #select, #group_by, #join
                              |
  expressions          Expr AST -> eval(batch) -> Arrow::ArrayBase
                              |
  kernels              Arrow.filter_record_batch, take_record_batch,
                       lexsort_to_indices, partition, cast, add/mul, aggregates
                              |
  storage chunks       Array(Arrow::RecordBatch) + Arrow::Schema
                              |
  IO                   parquet-cr (ArrowWriter, ParquetRecordBatchReaderBuilder)
```

The lazy layer wraps the same verbs: `LazyFrame` builds a plan of the same
logical operations and executes it through the same kernels after optimizing.

### 5.2 Module layout

```text
src/prism.cr                # entrypoint: requires everything, Prism::VERSION
src/prism/error.cr
src/prism/dtype.cr          # dtype predicates/helpers over Arrow::DataType
src/prism/values.cr         # C4: dtype-dispatched value extraction
src/prism/row_keys.cr       # arrow-row keys for joins, distinct, n_unique
src/prism/series.cr
src/prism/dataframe.cr
src/prism/construction.cr   # Prism.from_arrow / from_batches / from_hash
src/prism/expression/expr.cr
src/prism/expression/dsl.cr
src/prism/expression/eval.cr
src/prism/expression/coerce.cr
src/prism/verbs/select.cr
src/prism/verbs/filter.cr
src/prism/verbs/mutate.cr
src/prism/verbs/sort.cr
src/prism/verbs/distinct.cr
src/prism/verbs/concat.cr
src/prism/group_by.cr
src/prism/grouped_agg.cr      # Phase 15: one pass across all groups
src/prism/agg.cr
src/prism/join.cr
src/prism/lazy/frame.cr
src/prism/lazy/plan.cr
src/prism/lazy/optimizer.cr
src/prism/lazy/executor.cr
src/prism/io/parquet.cr
src/prism/io/csv.cr
src/prism/io/ipc.cr
src/prism/display.cr
src/prism/typed.cr
```

Splitting by verb keeps files under ~400 lines and mirrors the phase list, so a
resuming session can jump straight to the relevant file.

### 5.3 Type map

| Prism | Representation |
| --- | --- |
| `Prism::DataFrame` | `@batches : Array(Arrow::RecordBatch)`, `@schema : Arrow::Schema` |
| `Prism::Series` | `@chunks : Array(Arrow::ArrayBase)`, `@name : String`, `@dtype : Arrow::DataType` |
| `Prism::Expr` | immutable AST (§5.4) |
| `Prism::GroupBy` | `@frame : DataFrame`, `@keys : Array(String)`, `@options` |
| `Prism::LazyFrame` | `@plan : Plan::Node` |
| `Prism::Schema` (typed) | macro-generated struct with `Expr` accessors, plus a `Row` struct |
| `Prism::RowHash` | `Hash(String, Value)`; one materialized row |

### 5.4 Expression model

```crystal
module Prism
  abstract struct Expr
    # structural identity for `same_as?` / plan dedup
    abstract def key : String
    # static type inference; raises Prism::ColumnNotFound upstream
    abstract def dtype(schema : Arrow::Schema) : Arrow::DataType
    # evaluate against one chunk
    abstract def eval(ctx : EvalContext) : Arrow::ArrayBase
  end

  struct Col    < Expr; getter name : String; end
  struct Lit    < Expr; getter value : Literal; end
  struct Unary  < Expr; getter op : Op; getter operand : Expr; end
  struct Binary < Expr
    getter op : Op
    getter left : Expr
    getter right : Expr
  end
  struct Agg    < Expr; getter fn : AggFn; getter operand : Expr; end
  struct Cast   < Expr
    getter operand : Expr
    getter target : Arrow::DataType
  end
  struct Alias  < Expr; getter operand : Expr; getter name : String; end
end
```

Design rules:

- `Expr` is a **struct hierarchy over an abstract struct**, so values are cheap
  to copy and cannot be mutated; no reference cycles in a plan.
- `dtype(schema)` is total: every expression can report its output dtype before
  any data is read. This is what makes typed schemas, planning, and coercion
  possible without evaluating.
- `eval` never sees a whole table, only one `RecordBatch` plus an optional
  group range. Aggregating expressions return a length-1 array; the group
  executor broadcasts them.
- `Expr#key` gives a canonical string (`"col:price"`, `"bin:mul(col:price,col:qty)"`)
  used for deduplication and `explain` output.

`Literal` is a small union of the Crystal values we accept:
`Int64 | Float64 | Bool | String | Time | Nil | Bytes`.

### 5.5 Chunk model and invariants

- All batches in `@batches` share the same `@schema` (verified at construction).
- A `DataFrame` may be empty (`batches == []`, `schema` still meaningful) or
  zero-column (`schema` empty). No separate row-count field is needed:
  `Arrow.concat_batches` already sums `num_rows` for an empty field list and
  returns `RecordBatch.new_empty(schema)` for an empty chunk list (verified in
  `lib/arrow-cr/src/arrow/concat.cr`). `#to_arrow` therefore just delegates.
- Element-wise verbs (`filter`, `select`, `with_column`, `cast`, `drop`) map
  over batches and **preserve chunking** — no concatenation, no copy of
  untouched buffers.
- Aggregates on a `Series` (`sum`, `mean`, `min`, `max`) reduce each chunk with
  the Arrow kernel and fold the partials, so they never build a consolidated
  column (C12, §14).
- Row-reordering verbs (`sort_by`, `group_by`, `distinct`, `join`) concatenate
  to a single batch first. Phase 9 may revisit this if benchmarks justify it.
- `#each_batch` yields stored chunks; `#to_arrow` returns one concatenated
  batch. Both are public so users can choose memory behaviour.

## 6. Public API (target for v0.1)

```crystal
require "prism"
include Prism::DSL       # optional: enables bare col(...) / lit(...)

# --- construction -------------------------------------------------------
df = Prism.from_arrow(record_batch)
df = Prism.from_batches(batches)
df = Prism.from_columns({"id" => Arrow::Int64Array.from_values([1, 2, 3])})
df = Prism.read_parquet("data/sales.parquet")
df = Prism.read_csv("data/sales.csv")
df = Prism.scan_parquet("data/sales.parquet")   # LazyFrame, pushdown-ready
lazy = df.lazy                                 # the in-memory lazy entry (no Prism.scan)

# --- inspection ---------------------------------------------------------
df.shape            # => {rows: 3, columns: 4}
df.column_names     # => ["id", "region", ...]
df.dtypes           # => {"id" => Arrow::DataType.int64, ...}
df.schema           # => Arrow::Schema
df["region"]        # => Prism::Series
df.to_arrow         # => Arrow::RecordBatch
df.to_s             # aligned text table
df.head(5); df.tail(5); df.slice(1, 10)
df.rows             # => [{"id" => 1, ...}] one Prism::RowHash per row
df.row(0)           # => Prism::RowHash; IndexError outside the frame
df.each_row { |row| ... }   # one hash per row, one chunk at a time

# --- expressions --------------------------------------------------------
col("price") * col("qty")
col("price").sum
col("status").eq("completed")                        # method form
(col("status") == "completed") & (col("price") > 10) # operator form (parens!)
col("name").cast(Arrow::DataType.large_utf8)

# --- eager verbs --------------------------------------------------------
df.filter { (col("status") == "completed") & (col("price") > 10.0) }
df.filter(col("age") >= 21)
df.select("order_id", "region")
df.select(col("region"), (col("price") * col("qty")).alias("total"))
df.with_column("total_amount", col("price") * col("quantity"))
df.with_columns(total: col("price") * col("qty"))     # macro, named args
df.drop("tmp")
df.rename("old" => "new")
df.sort_by("total_revenue", order: :desc)
df.sort_by(col("a").desc, col("b").asc, nulls: :last)
df.sort_by_slice([col("a").desc], 0, 10)  # sorts, gathers only rows 0..10
df.distinct
df.distinct("region")
df.drop_nulls("region")
df.fill_null(0)
df.fill_null(strategy: :forward)   # carries the last valid value; no Expr form
df.cast("qty" => Arrow::DataType.float64)

# --- ergonomics (RedAmber-derived, §17 / Phase 12) ----------------------
df.filter(df["price"] > 15)        # a boolean Series is a mask
df.remove(col("region") == "west") # keeps rows the predicate rejects or can't judge
df.sort_by("-total_revenue")       # descending shorthand
df[1..3]                           # rows by range; df[..2], df[-2..], df[1...3]
df[["region", "price"]]            # columns by name

# --- grouping -----------------------------------------------------------
df.group_by("region", "category").aggregate(
  total_revenue: col("price").sum,
  avg_price:     col("price").mean,
  order_count:   col("order_id").count,
).sort_by("total_revenue", order: :desc)

df.group_by("region").agg(col("price").sum.alias("total"))

df.group_by("region").sum("price", "qty")  # => region, price, qty
df.group_by("region").mean                 # every numeric column
df.group_by("region").count                # one `count` column of row counts

# --- combining ----------------------------------------------------------
df.join(other, on: "id", how: :inner)
df.join(other, left_on: "id", right_on: "user_id", how: :left)
Prism.concat([df1, df2])       # vertical
df.hstack(other)               # horizontal

# --- lazy ---------------------------------------------------------------
result = Prism.scan_parquet("data/sales.parquet")
  .filter(col("created_at") >= Time.utc(2026, 1, 1))
  .select("user_id", "department", "salary")
  .group_by("department")
  .aggregate(mean_salary: col("salary").mean)
  .collect

puts Prism.scan_parquet("data/sales.parquet").filter(col("price") > 10).explain

# --- typed schemas ------------------------------------------------------
Prism.define_schema UserSchema, id: Int64, name: String, active: Bool, salary: Float64

typed = UserSchema.from_arrow(record_batch)   # Prism::TypedFrame(UserSchema)
typed.filter(&.active).select(&.salary)       # compile error on a misspelt field
typed.salary                                  # => Arrow::PrimitiveArray(Float64)
typed.rows                                    # => Array(UserSchema::Row)
typed.row(0).salary                           # => Float64? (nullable)
UserSchema::Row.from_hash(df.row(0))         # dynamic -> nominal row
UserSchema.schema                             # => Arrow::Schema
```

### 6.1 `Expr` surface

| Category | Methods |
| --- | --- |
| Arithmetic | `+ - * / %` and unary `-` |
| Comparison | `== != < <= > >=` |
| Boolean | `&` / `\|` (operators, parenthesise), `and` / `or` / `not` (methods; `!` is not overloadable) |
| Null | `is_null`, `is_not_null`, `fill_null(v)`, `coalesce(*exprs)` (no `fill_null(strategy:)` — a strategy fills a column, see §4 and `Prism::FillStrategy`) |
| Cast | `cast(dtype, strict: true)`, `is_in(values)` |
| String | `str_length`, `str_contains`, `str_starts_with`, `str_ends_with`, `str_slice(offset, length)`, `matches(pattern)`, `str_to_uppercase`, `str_to_lowercase`, `str_trim`, `str_trim_start`, `str_trim_end` |
| Temporal | `date_part(part)`, plus `year quarter month week day day_of_year weekday hour minute second` |
| Position | `shift(n)`, `diff(n)`, `rank(descending: false)` |
| Conditional | `if_else`, `case_when` |
| Aggregate | `sum min max mean count count_all n_unique first last std var median` |
| Naming | `alias(name)` |
| Introspection | `dtype(schema)`, `nullable?(schema)`, `column_level?`, `columns : Array(String)`, `key`, `same_as?(other)` |

Not implemented, and not expressible without a kernel `arrow-cr` does not have:
`// ** abs round floor ceil sqrt pow log exp clip`, and of the string transforms
`replace`/`split`/`find`/`count_matches`. A Crystal per-row loop would break §14,
so these wait for the kernel rather than being hand-rolled.

### 6.2 `Series` surface

`name`, `dtype`, `size`, `count`, `null_count`, `to_a`, `to_arrow`, `each`,
`each_chunk`, `sum`, `mean`, `min`, `max`, `std`, `variance`, `median`, `unique`,
`n_unique`, `[]`/`[]?`, `is_null`, `is_in`, `fill_null` (value or `strategy:`),
`cast`, `sort`, `slice`, `head`, `tail`, element-wise `== != < <= > >=` against
another series or a scalar, and element-wise arithmetic (`+ - * / %`, unary `-`,
series or literal).

All of the above is implemented (Phases 1–4 for the aggregates and access,
Phase 9b for `is_null`, `fill_null`, `cast` and element-wise `==`, phase 12 for
the remaining comparison operators and scalar coercion, Phase 39 for
`fill_null(strategy:)`, Phase 42 for arithmetic and the row-selecting verbs,
Phase 43 for the statistical aggregates).
Every verb follows the same rule as its expression or frame counterpart —
arithmetic through `Prism::Coerce.arithmetic_plan` and the same `Arrow` kernels,
`sort` through `Prism::SortEngine`, `slice`/`head`/`tail` through chunk views —
rather than re-deciding dtype, null or ordering semantics on a third surface.

## 7. Deviations from the proposed sample API

| # | Proposed | Implemented | Why |
| --- | --- | --- | --- |
| D1 | `Arrow::DataFrame` | `Prism::DataFrame` | Owner chose the `Prism` namespace; reopening `module Arrow` couples this shard to `arrow-cr` (§4) |
| D2 | `Arrow::DataFrame.from_arrow(batch)` | `Prism.from_arrow(batch)` | Constructors read better at module level; avoids a type-level factory for every entry point |
| D3 | `Arrow.define_schema UserSchema, id: Int64, name: String` | `Prism.define_schema` (same shape) | namespace only; macro signature verified (C7, C8) |
| D4 | `col(&.active)` | `typed.filter(&.active)` / `typed.select(&.salary)` | `col(&.x)` needs a receiver of unknown schema type at the call site. Passing the schema to the *frame verb* gives the same compile-time guarantee with a type Crystal can infer |
| D5 | `aggregate(name: expr, ...)` as a method | instance **macro** with `**named` (+ hash overload) | Crystal has no keyword splat on methods (C7) |
| D6 | `df.filter { col("age") >= 21 }` works bare | requires `include Prism::DSL` | Blocks do not change the receiver; a global `col` would pollute the namespace |
| D7 | `_ & _` without parentheses | parentheses required (or `.and`/`.or`) | `&` binds tighter than `==` (C9) — silent wrong parse otherwise |
| D8 | `.mean` "just works" | `mean` = `sum / non-null count`, promoted to `Float64` | no Arrow mean kernel (C6) |
| D9 | `df.lazy` on any frame | plus `Prism.scan_parquet(path)` | `df.lazy` cannot push anything into a file it never read; the scan node is what makes pushdown real |
| D10 | "zero-copy slicing" for `filter`/`select` | Slices are zero-copy; `filter`/`sort`/`take` allocate new buffers | Arrow semantics: `filter`/`take` produce new arrays. Only `slice`/`project` are view-level. Documented honestly in `docs/architecture.md` |

## 8. Semantics

### 8.1 Nulls

- Arrow validity bitmaps are the only null representation. There is no NaN-as-
  null, no sentinel values, no per-column "missing" enum.
- Comparison kernels propagate nulls: `null > 5` is `null`, not `false`.
  `filter` drops null-predicate rows (Arrow kernel behaviour). `drop_nulls`
  and `fill_null` exist for explicit control.
- `group_by` groups null keys together; policy is `null_keys: :first` (default,
  matches Arrow's ASC NULLS FIRST), `:last`, or `:drop`.
- Aggregates skip nulls; a group whose values are all null yields a null
  aggregate value, never `0`.
- `count` counts non-null rows; `count_all` counts rows.
- `n_unique` is the exception: null counts as one distinct value (Polars'
  contract, so `n_unique == unique.size`), and an all-null column reports `1`.
  `first`/`last` and `median` still follow the skip-nulls rule.
- A column's **nullable field flag is an upper bound**, not part of its identity.
  A batch built from data (`Arrow::RecordBatch.from_columns`) declares a
  non-null field when the column happens to hold no nulls, so combining batches
  (`Prism.from_batches`) or frames (`Prism.concat`) takes the **union** of the
  flags: a nullable field accepts data without nulls, and a column that may hold
  nulls can only be described by a nullable field. `DataFrame.new` restamps a
  batch that is stricter than the frame's schema to the frame schema (the arrays
  are shared); the opposite direction is refused with the column named, because
  the result must never claim a non-null field that holds nulls.

### 8.2 Numeric coercion matrix

Applied by the expression engine before calling a kernel (C3). `Int` literals
default to `Int64`, `Float` literals to `Float64`.

| Left | Right | Result |
| --- | --- | --- |
| `Int8/16/32/64` | `Int8/16/32/64` | widest of the two |
| `UInt*` | `UInt*` | widest of the two |
| `UInt*` | `Int*` | `Int64` if the unsigned width is narrower, else `Int128` |
| integer | float | widest float (`Float32` widens to `Float32`; `Float64` wins) |
| decimal | decimal | higher precision/scale per Arrow rules |
| decimal | integer | decimal |
| decimal | float | `Float64` (documented precision loss) |
| anything | `Null` | the non-null side |

Before unifying, the engine checks whether one side is a literal. If it is, the
literal is cast to the column's dtype instead of the column being widened —
`col("i32") + 1` stays `Int32` and copies nothing. This mirrors Polars'
`modify_supertype`. The cast only happens when both dtypes are in the same
family, so `col("name") == 1` raises instead of comparing a string to "1".

The cast must also be **lossless**: a float literal in an integer column widens
the column instead (`col("i64") * 1.5` is `Float64`, not `Int64` with `1.5`
truncated to `1`), and a `Float64` literal does not narrow into a `Float32`
column. Without that guard the "cast the literal" rule silently changes values.

Decimal ⊕ decimal does **not** unify to comparison precision: Arrow's kernels
implement Hive's rules and derive the result dtype from both operands, so Prism
declares exactly what the kernel returns.

| Operation | Result scale | Result precision |
| --- | --- | --- |
| `+`, `-` | `max(s1, s2)` | `max(s1, s2) + max(p1 - s1, p2 - s2) + 1` |
| `*` | `s1 + s2` | `p1 + p2 + 1` |
| `/` | `s1 + 4` | `(s1 + 4 - s1 + s2) + p1` |
| `%` | `max(s1, s2)` | `max(s1, s2) + min(p1 - s1, p2 - s2)` |
| `-x` | `s1` | `p1` |

Precision caps at the kind's maximum (38 for `Decimal128`); a product whose scale
would exceed it raises `Prism::DtypeError` before any data is read. Integer
operands are promoted to scale 0 with their width's digit count (19 for `Int64`),
integer *literals* adopt the column's scale, and mixed decimal widths are
promoted to the wider storage kind (a lossless cast).

Non-numeric operands (`Utf8 + Int64`) raise `Prism::DtypeError` at
`dtype(schema)` time — before any data is touched. The same check now reaches
same-typed non-arithmetic pairs (`Utf8 + Utf8`), which used to reach the kernel
and raise an `Arrow::ArrowError` naming no column.

Temporal pairs follow the pairs the kernels actually implement, in one table
(`Coerce.arithmetic_plan`) that `Prism::Series` shares with `Prism::Binary`:

| Pair | Operation | Result |
| --- | --- | --- |
| `Timestamp(u)` − `Timestamp(u)` | `-` | `Duration(u)` |
| `Timestamp(u)` ± `Duration(u)` | `+`/`-` | `Timestamp(u)` |
| `Duration(u)` + `Timestamp(u)` | `+` | `Timestamp(u)` |
| `Timestamp(u)` ± `Interval` | `+`/`-` | `Timestamp(u)` |
| `Duration(u)` ± `Duration(u)` | `+`/`-` | `Duration(u)` |
| `Date32` − `Date32` | `-` | `Duration(Second)` |
| `Date64` − `Date64` | `-` | `Duration(Millisecond)` |
| `Date32`/`Date64` ± `Interval` | `+`/`-` | the date dtype |
| `Interval` ± `Interval` (same unit) | `+`/`-` | the interval dtype |
| `Interval` × `Int64`, `Int64` × `Interval` | `*` | the interval dtype |
| `Interval(MonthDayNano)` × `Float64` | `*` | `Interval(MonthDayNano)` |

Anything else (`Timestamp + Timestamp`, `Date + Date`, a mixed date/timestamp
subtraction, a float times a non-nanosecond interval) raises `Prism::DtypeError`
naming both dtypes, because the kernel would refuse it after the first chunk.

### 8.3 Temporals

- Timestamps compare against `Time` literals; the `Lit` node converts `Time` to
  the column's `TimeUnit` and timezone.
- `date32`/`date64` compare against `Time::Span`-free `Time` values at UTC
  midnight; naive wall-clock comparison is documented as UTC-only for v0.1.
- Duration arithmetic follows `arrow-cr`'s `duration`/`timestamp` kernels.

### 8.4 Errors

```crystal
class Prism::Error < Exception; end
class Prism::ColumnNotFound < Prism::Error; end
class Prism::DuplicateColumn < Prism::Error; end
class Prism::MissingAlias < Prism::Error; end
class Prism::DtypeError < Prism::Error; end
class Prism::UnsupportedOperation < Prism::Error; end
```

Rules: raise `Prism::*` for dataframe-level misuse (unknown column, bad
argument combination, dtype mismatch we can detect. Let `Arrow::ArrowError` and
`Parquet::ParquetError` propagate untouched when the failure is genuinely in
that layer — they carry precise context and users may match on them. Every
raised `Prism::Error` names the offending column.

### 8.5 Deliberate hazards, documented

- **`Expr#==` returns an `Expr`, not a `Bool`.** This is required for
  `col("a") == 1`. Consequences: never use `expected == actual` in specs on
  `Expr` (any non-nil object is truthy, so `should eq` would pass vacuously),
  and never use `Expr` as a `Hash` key by `==` semantics. Specs use
  `Expr#same_as?` or compare `Expr#key` (see
  [docs/testing.md](../docs/testing.md#expressions)).
- **`&` precedence** (C9): parentheses are mandatory. `and`/`or` are the safe
  spelling.
- **`!` cannot be overloaded** (C14): `!expr` is always a `Bool`, so negation is
  `.not`.
- **`and`/`or` are Kleene**, not bitwise: null AND false is false. This matches
  SQL and Polars' logical operators, and differs from `Arrow.and`/`or`.
- **`Series#==`/`!=`/`<`/`<=`/`>`/`>=` are element-wise** and return a boolean
  series, so comparing two series with `==` is always truthy, and `series == nil`
  builds an all-null mask rather than testing for `nil`. Use `Series#same_as?`
  for structural comparison and `Series#is_null` for null tests, exactly as with
  `Expr`.
- **`Value` is a recursive alias**, so an *inferred* container of values is not
  always the same type as the alias: build tuples/arrays of values with an
  annotation (`[a, b] of Prism::Value`, `.as(Prism::Value)`), or Crystal will
  infer the one-level-expanded union and refuse the assignment. `to_a` and
  `Values.extract` return the alias itself, so ordinary iteration is unaffected.
- **Nested values are containers, not cells.** A `List` row is an `Array(Value)`
  and a `Struct`/`Map` row is a `Hash`, so `Value` can no longer be assumed
  scalar: arithmetic, `to_f64`, and aggregation kernels reject containers with a
  `Prism::DtypeError`, and display renders them as `[1, 2]` / `{x: 1, y: "a"}`.
- **Intervals lose their unit when materialized.** An interval row is an
  `Arrow::IntervalValue` (`months`, `days`, `nanos`) whatever the column's Arrow
  unit, so a year-month interval displays as months (`14 mons`) instead of
  Arrow's `1 years 2 mons`. Cast the column to `Utf8` for the unit-specific
  text; day-time values are nanoseconds by then (`millis × 1e6`).

## 9. Lazy execution and optimization

### 9.1 Plan nodes

```crystal
Prism::Plan::ScanParquet  # path, projection, predicate, batch_size, limit
Prism::Plan::ScanBatches  # in-memory Array(RecordBatch), projection, predicate
Prism::Plan::Filter       # Expr
Prism::Plan::Select       # Array(Expr) (aliased or bare column)
Prism::Plan::WithColumn   # name + Expr
Prism::Plan::GroupBy      # keys + Array({name, agg Expr})
Prism::Plan::Sort         # Array({Expr, descending, nulls_first})
Prism::Plan::Distinct     # keys
Prism::Plan::Join         # other plan, keys, how
Prism::Plan::Limit        # offset + n
```

Each node exposes `schema(upstream : Arrow::Schema) : Arrow::Schema` so the
whole plan is typed before execution.

### 9.2 Optimizer passes (in order)

1. **Predicate pushdown** — move `Filter` below `Select`/`WithColumn`, split on
   `&` into conjuncts, push each conjunct as far down as its dependencies
   allow. For `ScanParquet`, conjuncts whose columns are all in the scan's
   output become an `ArrowPredicateFn` on a `RowFilter`; the rest stay as a
   post-scan `Filter`.
2. **Projection pruning** — collect the columns each node actually needs
   (Polars also prunes unused aggregation expressions out of a `GroupBy` node)
   (`Expr#columns`), intersect down to the scan. For `ScanParquet`, emit
   `ProjectionMask.columns(parquet_schema, needed)`. `Join` attributes each
   output name to its side (keys always kept; a suffixed name pins the right
   column, and the shadowed left column is retained so the suffix stays valid),
   so both join inputs prune.
3. **Limit pushdown** — `Limit` merges into a scan as `with_limit` +
   `with_offset` when no intervening `Sort`/`GroupBy`/`Join` reorders or grows
   rows. A limit that meets `Sort`/`GroupBy`/`Distinct` is pinned to that node
   instead of staying above it (Polars' "limit 10 after the sort"); nested
   limits compose on the node.
4. **Constant folding** — evaluate literal-only subtrees at plan time.
5. **Dead column elimination** — drop `WithColumn` nodes nobody reads (after
   pruning), keeping order semantics if the removed expression is pure (it
   always is; expressions have no side effects).
6. **Common subexpression elimination** — Polars' CSEE counts occurrences and
   substitutes temp columns. Prism already memoizes duplicate subexpressions per
   chunk (§14); the plan-level version is deferred to this phase so `explain`
   shows the rewrite.
7. **Boolean simplification** — collapse literal predicates and identities
   (`x & false` → false). Already applied at eval time (§14); at plan level it
   lets a `Filter` with a constant false predicate become an empty scan.

`explain` prints the unoptimized and optimized plans side by side, including
which predicates and projections reached the scan — this is the observable proof
that pushdown happened, and the optimizer specs assert on it.

A frame becomes a plan through exactly one call per source: `df.lazy` for what is
already in memory, `Prism.scan_parquet` for a file, then verbs, then `collect`.
No verb is implicitly lazy, and no block form is involved — blocks in this
library are expression sugar (`filter { … }`), typed-schema accessors
(`typed.filter(&.active)`) and iteration, never a laziness switch.

### 9.3 Executor

A plan node yields an `Array(RecordBatch)` (the scan streams via `Iterator`;
`DataFrame` materializes per node). Grouped aggregation sorts once, then reduces
each aggregate across **all** ranges in one pass (`Prism::GroupedAgg`, Phase 15);
joins build a hash table on the right side keyed by each row's
`arrow-row` encoding (`Prism::RowKeys`), and the same encoding answers `distinct`
and `n_unique`.

## 10. Typed schemas

```crystal
Prism.define_schema UserSchema, id: Int64, name: String, active: Bool, salary: Float64
```

`define_schema` expands to a **struct** with:

- `UserSchema.schema : Arrow::Schema` — the Arrow schema, built once at load.
- per-field `def salary : Prism::Expr` returning `Col.new("salary")`.
- `UserSchema.from_arrow(batch)` and `from_dataframe(df) : UserSchema::Frame`.
- `Prism::TypedVerbs(S)` verbs whose blocks receive an `S` instance, enabling
  `typed.select(&.salary)` and `typed.filter(&.active)`; a misspelt field is a
  compile error (`undefined method 'salry'`).
- `Frame#salary : Prism::Series` for column access, plus `Frame#rows`/`#row`/
  `#each_row` for the nominal `S::Row`.
- The schema-preserving verbs (`head`, `tail`, `limit`, `slice`, `filter`,
  `sort_by`, `top_n`, `remove`, `distinct`, `drop_nulls`, `fill_null`) keep the
  frame type; the schema-changing ones (`select`, `with_column`, `with_columns`,
  `drop`, `rename`, `cast`, `group_by`, `join`) return plain types.
- Field names that are zero-argument methods of the frame are reserved and
  rejected by the macro with a message naming the field (Phase 44).

Type mapping: `Int8/16/32/64`, `UInt8/16/32/64`, `Float32/64`, `Bool`, `String`,
`Bytes`, `Time`, `Nil` (null column) → the matching `Arrow::DataType`. Anything
else is a compile error naming the supported set.

**Scope limit (see §4.1):** typing holds at the declaration boundary only.
`schema`-changing verbs on a `TypedFrame` return a plain `DataFrame`; call
`S.from_dataframe(...)` to re-enter the typed layer. Kotlin achieves
pipeline-wide refinement with a compiler plugin; Crystal macros cannot.

### Why `Values` returns containers instead of structs

A struct row materializes as `Hash(String, Value)` (field-ordered) rather than a
generated `struct`/`class`, and that is a boundary constraint, not an omission:

- **The schema is runtime data.** `Values.extract(array)` sees an
  `Arrow::DataType` it learns at run time. A generated struct would have to be one
  type *per nested schema*, so the return type of `extract` would become an open
  union (`Value | Point | Address | …`) — every consumer (`to_a`, display, joins,
  specs) would have to handle arbitrary user types, and `Values`, the single
  dtype-dispatch point (C4), would need a macro per schema. A closed alias is what
  keeps one representation for every frame.
- **`NamedTuple` is not an option either.** Its keys are compile-time
  literals, so
  a runtime field list cannot build one.
- **Containers match Polars.** `to_list`/`to_dicts` convert a struct to a
  dict, a
  map to a dict and a list to a list, so "struct row → `Hash`" is the same shape
  other tools hand back, and it keeps field *order* and per-level nulls.
- **What a struct would buy** — nominal typing (`row.x`), no string keys, fewer
  allocations — only exists where the schema is known at compile time. That is
  exactly the `define_schema` boundary, so the honest split is: dynamic
  boundary → containers; static boundary → typed accessors. A generated `S::Row`
  struct is therefore possible *for a declared schema*, with the same caveat as
  typed frames: it stops applying the moment a verb changes the schema.
  **Implemented in Phase 13** (`typed.rows`, `S::Row.from_hash`), alongside the
  dynamic `DataFrame#rows` the typed row mirrors; the runtime path still returns
  containers, exactly as argued here.

## 11. IO

- `Prism.read_parquet(path, columns:, batch_size:, predicate: nil) → DataFrame`
  — streams the reader, so memory stays bounded by `batch_size`.
- `Prism.scan_parquet(path) → LazyFrame` — no reads until `collect`.
- `df.write_parquet(path, compression: :zstd, row_group_size:, ...)`
  — writes each chunk with `ArrowWriter#write`, validates schema first (C10),
  always calls `#close` (a `begin/ensure` — a dropped writer loses the footer).
- `Prism.read_csv(path, infer_schema: true)` via `arrow-cr`'s CSV reader.
- `read_ipc` / `write_ipc` via `arrow-cr`'s IPC file/stream.
- `write_csv(path)`.
- In-memory variants (`read_parquet(io : IO)` / `write_parquet(io : IO)`) exist
  because tests and pipelines use `IO::Memory`.

## 12. Phases

Every phase ends with: gates green, specs added, this file's **Where we are**
block updated, one commit.

### Phase 0 — scaffolding (done)

- [x] `shard.yml` with sibling `arrow-cr` / `parquet-cr` path dependencies
- [x] Module renamed to `Prism`; baseline spec green
- [x] `CLAUDE.md`/`AGENTS.md`, `docs/`, `Makefile`, `.ameba.yml`, `.rumdl.toml`
- [x] Verified dependency API end to end (C1–C10 recorded above)

### Phase 1 — foundation (done)

- [x] `Prism::Error` hierarchy (§8.4), plus `SchemaError` for batch/schema
      disagreement
- [x] `Prism::Values` dtype dispatch (C4): one place that switches on
      `DataType::Kind`, null-aware via `[]?` (C11), unsupported dtypes raise
- [x] `Prism::Series`: name, dtype, size, count, null_count, `to_a`, `[]`/`[]?`,
      `sum`/`mean`/`min`/`max`, `to_arrow`
- [x] `Prism::DataFrame`: `from_arrow`, `from_batches`, `from_columns`,
      `schema`, `shape`, `column_names`, `dtypes`, `[]`/`[]?`, `to_arrow`,
      `each_batch`, `head`, `tail`, `slice`, `row_count`, `==`
- [x] Chunk invariants enforced at construction (schema equality, dtype
      agreement)
- [x] Zero-column and empty frames behave

**Acceptance:** a batch can round-trip `Arrow → DataFrame → Arrow` unchanged
(schema and values), including nullability and nulls. Specs:
`spec/prism/dataframe_spec.cr`, `spec/prism/series_spec.cr`,
`spec/prism/values_spec.cr` — 54 examples.

**Notes for later phases:**

- Single-value access on a series is `[]`/`[]?`, never Arrow's `value?` (C11).
- Aggregates reduce chunk-by-chunk and fold the partial scalars, so they never
  consolidate a column (C12). The zero-chunk spec pins this: `#to_arrow` raises
  for that shape, so an aggregate that rechunked could not return `nil`.
- A series over zero chunks cannot be materialized to a typed empty array; it
  raises `Prism::UnsupportedOperation` and points at `#to_a`. A zero-row frame
  produced by `head(0)`/`filter` keeps its chunks, so this only affects frames
  built from an empty batch list.

### Phase 2 — expressions (done)

- [x] AST nodes + `key`, `columns`, `same_as?`: `Col`, `Lit`, `Binary`, `Neg`,
      `Not`, `IsNull`, `IsNotNull`, `Cast`, `Alias`, `FillNull`, `Coalesce`
- [x] `dtype(schema)` for every node, including coercion (§8.2)
- [x] `eval(ctx)` for column, literal, arithmetic, comparison, boolean, cast
- [x] `Prism::DSL` with `col`, `lit`, and `Prism.col`/`Prism.lit` entry points
- [x] Operator overloads with the C9 caveat documented
- [x] `and`/`or`/`not` methods as the precedence-safe form
- [x] Null predicates and `fill_null`/`coalesce`

**Acceptance:** expressions evaluate identically to the equivalent Arrow kernel
calls, and `dtype` matches `eval(...).data_type` for every spec case (asserted
via the `checked` helper in `spec/prism/expr_spec.cr`).

**Notes carried forward:**

- Literals evaluate to `Arrow::Scalar`, not to a broadcast array, so
  `col("price") * 2` never builds an n-element array of 2s (C12 policy).
- Coercion prefers casting **the literal** to the column dtype when the cast is
  possible and both are in the same family, matching Polars' `modify_supertype`
  behaviour. Out-of-range literals therefore raise from the safe cast rather
  than widening the column; Polars folds them to a constant instead (open, §15).
- `and`/`or` use Arrow's **Kleene** kernels (`and_kleene`/`or_kleene`), matching
  SQL and Polars' logical operators: a known `false` wins over null in AND.
- Boolean negation is `.not`, because `!` is a Crystal pseudo-method and cannot
  be overloaded (C14).
- Arrow's `merge` compacts its inputs, so `fill_null`/`coalesce` use `zip`,
  which is row-aligned (C13).

### Phase 3 — eager verbs (done)

- [x] `select` (names, exprs, aliased exprs), `filter`, `with_column`,
      `with_columns`, `drop`, `rename`, `cast`, `sort_by`, `distinct`,
      `drop_nulls`, `fill_null`, `with_row_index`
- [x] Chunk-preserving execution for element-wise verbs (§5.5)
- [x] `sort_by` multi-key with per-key direction/null placement via
      `lexsort_to_indices` + `take_record_batch`, with `Expr#asc`/`#desc`
- [x] Column-name validation everywhere (`Prism::ColumnNotFound`)

**Acceptance:** each verb has a spec that checks values *and* schema, plus
chunk-count assertions: element-wise verbs keep their chunks, `sort_by` and
`distinct` collapse to one. Specs: `spec/prism/verbs_spec.cr` (39 examples).

**Notes carried forward:**

- `rename` cannot use `RecordBatch#with_schema`: it requires the new schema to
  be a superset, so a rename is rejected. Batches are rebuilt around the same
  arrays instead, which stays copy-free (C16).
- `Field#with_name` returns a copy (C16), so rename never touches the source
  frame's schema.
- `select` is a Crystal keyword (channel select). `df.select(...)` is fine,
  but a receiverless `select(...)` inside the class parses as the keyword;
  internal calls use `self.select` (C17).
- `distinct` keeps the *smallest original row index* per key group rather than
  trusting sort stability, then restores the original order (C18).
- `Series#unique` and `Series#n_unique` reuse the same machinery for a single
  column, and `n_unique` in `group_by` uses `Aggregates.count_distinct` instead
  of the slow `ArrayBase#uniq` (C18). Phase 9d replaced that machinery with
  `arrow-row` keys, so both are O(n) now.

### Phase 4 — group_by + aggregation (done)

- [x] `GroupBy` with multi-key grouping (C5)
- [x] Aggregate functions: `sum mean min max count count_all n_unique first last
      std variance median`
- [x] `null_keys` policy (§8.1): `:first`, `:last`, `:drop`
- [x] `maintain_order`: `true` (default) returns discovery order, `false` sorts
      by key
- [x] `aggregate(**named)` (C7) + Hash overload, and `agg(*aliased_exprs)`
- [x] Aggregation result schema derived from `Expr#dtype`, not from data

**Acceptance:** grouped results match a naive per-key reference implementation
over the same data, including all-null groups and empty input (zero rows in →
zero rows out, correct schema). Specs: `spec/prism/group_by_spec.cr`
(20 examples).

**Notes carried forward:**

- Grouping is **sort-based**, which is Polars' `GroupsType::Slice` path: keys are
  lexsorted, `Arrow.partition` yields contiguous ranges, and each range is a
  `RecordBatch#slice` view. No group is copied out and no index list is built.
  Polars hashes by default and sorts only when keys are already sorted; we always
  sort because it gives deterministic output order and view-based groups, at
  O(n log n). Phase 15 kept this shape and made it pay: contiguous ranges let one
  pass reduce every group, and only `n_unique`/`median`/`std`/`var` still walk
  per group.
- All aggregations in one `aggregate` call walk the same ranges, so several
  aggregates cost one sort, not one per aggregate — and since Phase 15 they also
  cost one pass each rather than one evaluation per group.
- `first`/`last` are a single `Arrow.take` of the group's edge rows (Phase 15 —
  before that they were one slice per group).
- `std`/`variance`/`median` use Arrow kernels on the group (`cast` to Float64,
  `sub`/`mul`/`sum` for variance, `sort` + middle row for median) rather than
  materializing Crystal values.
- `n_unique` counts **null as one value**, which is Polars' contract and makes
  `n_unique == unique.size`. It is the one aggregate that does not skip nulls
  (`sum`/`mean`/`min`/`max`/`count` do), and it therefore diverges from SQL's
  `COUNT(DISTINCT …)`; that was fixed in Phase 9d after checking upstream.
- Null keys form **one** group, not one per null row. Polars' wiki text is
  ambiguous on this; our behavior is pinned by a spec.
- `maintain_order` defaults to `true` (discovery order), matching dplyr/pandas
  intuition. Polars leaves order unspecified by default and offers
  `maintain_order: true` for the same result.

### Phase 5 — joins and concatenation (done)

- [x] `join` inner/left/right/full/semi/anti on one or more keys
- [x] `left_on`/`right_on` with differing names; `suffix` handling for collisions
- [x] `Prism.concat` (vertical, schema-compatible) and `hstack` (horizontal)
- [x] `:outer` accepted as an alias for `:full`; no `vstack` alias (would shadow
      `concat` for no benefit)

**Acceptance:** join cardinality and null-fill behaviour asserted per join type,
including duplicate keys (many-to-many) and empty inputs. Specs:
`spec/prism/join_spec.cr` (24 examples).

**Notes carried forward:**

- Hash join with the **right side as the build side**, matching Polars' model.
  Polars samples both sides and picks the smaller; we always build right, which
  keeps the output order = left order + unmatched right rows. Choosing the
  smaller side is a later optimization (it needs the output order reversed back).
- **Null keys never match** unless `nulls_equal: true`, matching Polars and SQL.
  `nulls_equal` applies to every join type.
- **Coalescing:** key columns are merged (right copy dropped) for inner/left/
  right, and kept apart for `full` unless `coalesce: true` — the same defaults as
  Polars, where `coalesce=None` coalesces except for full joins.
- **Column order** is left columns then right columns (suffixed where they
  collide), which is Polars' rule and is why a full join reads
  `[id, name, score, id_right, label]`.
- **Semi/anti are membership filters**: they emit left rows and left columns
  only, so repeated right keys cannot duplicate rows.
- Only the key columns are encoded (as `arrow-row` bytes, Phase 9d), so joins
  hash canonical byte rows instead of boxed values. Payload columns stay in
  Arrow and are gathered with `Arrow.take`.

### Phase 6 — IO (done)

- [x] `read_parquet` / `read_parquet(io)` with `columns`, `batch_size`, and
      `predicate` (projection and row-group pruning both pushed down)
- [x] `write_parquet` / `write_parquet(io)` with compression, row-group size,
      statistics, and `close` on the success path (C10)
- [x] `read_csv` / `write_csv` with schema inference (`infer_rows`), explicit
      schema, header and delimiter control
- [x] `read_ipc` / `write_ipc` in both file and stream formats
- [x] Round-trip specs through `IO::Memory`
- [x] File-based specs reading and writing under `temp/` (gitignored)

**Acceptance:** `write_parquet` → `read_parquet` preserves schema (including
nullability and timestamp units), values, and row count for a table with nils
and mixed column types. Specs: `spec/prism/io/{parquet,csv,ipc}_spec.cr`
(21 examples).

**Notes carried forward:**

- Defaults follow Polars, not the Parquet crate: **zstd level 3** and page
  statistics on. `:uncompressed`, `:snappy`, `:gzip`, `:brotli`, `:zstd`,
  `:lz4`, `:lz4_raw` are accepted.
- Projection pushdown goes through
  `ProjectionMask.columns(parquet_schema, names)`, and **predicate columns are
  added to the read set then dropped** afterwards, which is Polars' rule.
- `batch_size` decides the chunk count of the returned frame: the reader's
  batches become the frame's chunks, so a 5-row file with `batch_size: 2` yields
  3 chunks.
- **Row-group pruning is enabled**: `predicate:` is pushed through
  `with_row_filter`, evaluated per row group over only the columns it
  references. It was disabled while C20 was open and re-enabled once
  `parquet-cr` `5883ff1` landed.
- IPC writers use `ScopedWriter#open`, which finishes the writer on normal block
  completion, so the footer or end-marker is not something callers can forget.
- CSV `infer_rows` mirrors Polars' `infer_schema_length`; `0` types every column
  as string.

### Phase 7 — lazy + optimizer (done)

- [x] Plan nodes with schema propagation: `ScanBatches`, `ScanParquet`,
      `Filter`, `Select`, `WithColumn`, `GroupBy`, `Sort`, `Distinct`, `Join`,
      `Limit`, `Empty`
- [x] `collect`, `explain(optimized:)`
- [x] Optimizer passes: constant folding, predicate pushdown, projection
      pruning (with dead-column elimination), limit pushdown
- [x] Equivalence specs: lazy results match the eager pipeline for
      filter+select, group_by, sort+limit, distinct and join
- [x] Pushdown specs assert `explain` output: `predicate:`, `projection:`,
      `limit:`, and that a sort blocks a limit, a computed column blocks a
      predicate, and `&`-conjuncts split

**Acceptance:** a scan with `filter` + `select` + `head` produces a plan whose
scan node carries a projection, a predicate and a limit — asserted via `explain`
— and the result equals the eager pipeline's. Specs:
`spec/prism/lazy_spec.cr` (15 examples).

**Notes carried forward:**

- Nodes execute by delegating to the eager verbs, so there is exactly one
  implementation of each operation's semantics.
- `GroupBy` and `Join` derive their output schema by running the eager verb
  against zero-row frames. Joins recompute the suffix/coalesce layout otherwise,
  and this keeps the two paths in agreement.
- Projection pruning originally stopped at joins: mapping a suffixed output name
  back to the side that produced it was not implemented in this phase, so both
  join inputs kept full schemas. Phase 9d closed it.
- Limit pushdown crosses only `Select`/`WithColumn`. Polars additionally pins a
  slice *to* `Sort`/`GroupBy`/`Distinct` instead of pushing below them; Phase 9d
  added that (`Plan::Slice`).
- Plan-level CSE is deliberately absent: repeated subexpressions are already
  memoized per chunk (§14), so a plan rewrite would add complexity without a new
  saving.
- `read_parquet` grew `limit:`/`offset:` so the scan node can push a window.
- Keyword landmines hit again: `select` cannot be a parameter name, `Enumerable`
  cannot appear in an ivar union (join keys are normalized to `Array(String)`),
  and leaf `rebuild` must be the identity rather than raising.

### Phase 8 — typed schemas (done)

- [x] `define_schema` macro (C8: first parameter `schema`, and C21: verbs live
      outside the macro)
- [x] Typed frame (`S::Frame`) with block verbs and per-field `Series` accessors
- [x] Schema-changing verbs return a plain `DataFrame`; `S.from_dataframe` is the
      re-entry point (§4.1)
- [x] Compile-time safety proven by a `crystal build` spec that asserts a
      *failure* naming the field

**Acceptance:** the happy path compiles and runs; a misspelt field fails to
compile with a message naming it; `typed.with_column(...)` returns a
`DataFrame` and `S.from_dataframe` restores typed access. Specs:
`spec/prism/typed_spec.cr` (15 examples, 16 with `PRISM_COMPILE_SPECS=1`).

**Notes carried forward:**

- The generated frame is `UserSchema::Frame`, not `TypedFrame(UserSchema)` as
  §10 originally had it. A generic wrapper cannot carry per-field accessors, and
  the generated struct keeps `typeof` honest (`"UserSchema::Frame"`), which the
  specs assert.
- Shared verbs live in `Prism::TypedVerbs(S)`, included by the generated struct,
  because `def select` cannot be written inside a macro body (C21).
- `Typed.dtype_for` overloads map Crystal types to Arrow dtypes; the `forall T`
  fallback uses `{% raise %}`, so `id: Int65` is a compile error naming the type.
- `from_dataframe` validates every **declared** field (present and correct dtype)
  and accepts a superset of columns, so a typed view can wrap a wider frame.
- Per-field accessors return `Prism::Series` rather than a typed Arrow array:
  columns are chunked, and `Series` is this library's column type. Typed array
  access is `typed.salary.to_arrow`.
- The compile-failure spec is gated behind `PRISM_COMPILE_SPECS=1` because it
  shells out to the compiler; run it before a release.

### Phase 9 — parity, performance, display, release

Everything deferred during Phases 1–7 lands here, grouped so each item has an
owner phase rather than living in prose. §17 lists the same items with their
origin.

#### 9a. Display (done)

- [x] `DataFrame#to_s` / `#inspect` aligned table with a dtype row, head/tail
      truncation for wide and tall frames, and `null` rendering
- [x] `DataFrame#to_s(max_rows:, max_cols:, max_string:)` for explicit limits
- [x] `Series#to_s` summary line and `LazyFrame#explain` were already adequate
- [x] Optional styled CLI table through `lipgloss`
      (`require "prism/lipgloss"`, `DataFrame#to_styled`)

**Notes:** defaults follow Polars — 10 rows, 8 columns, 30 characters per string
cell, with `max/2` head and `max/2` tail plus an ellipsis row or column. The plan
originally said "dtype footer"; the dtype sits in a row under the header
(Polars' layout), which reads better than repeating every column name in a
footer. The core table is plain ASCII: `ljust` pads by bytes, so box-drawing
characters would misalign with any wide value.

**Styled output is opt-in.** `Prism::Styled` renders a bordered table through
`dsisnero/lipgloss`, sharing selection and formatting with the plain renderer
via `Display.grid`. It is a separate require (`require "prism/lipgloss"`) and
`lipgloss` is only a *development* dependency here, so consumers who want boxes
add it to their own `shard.yml`. `to_s`/`inspect` stay plain on purpose: logs,
pipes and specs must not receive ANSI escapes. `Table#headers` takes a splat
only, so the call is macro-generated for up to 16 columns; wider tables fall back
to a header row in the body.

#### 9b. API completeness (done)

- [x] `LazyFrame` verb parity with eager: `drop`, `rename`, `cast`,
      `fill_null`, `drop_nulls`, `with_columns`, `tail`, `slice(offset, count)`
- [x] `Series`: `is_null`, `fill_null`, `cast`, element-wise `==`, and
      `same_as?` for structural comparison (§6.2)
- [ ] Plan-level CSE — still not implemented, deliberately: per-chunk
      memoization (§14) already removes the recompute, and Phase 9d decides with
      benchmarks whether a plan rewrite buys anything

**Notes:** most lazy verbs are built from existing nodes rather than new ones —
`drop` and `rename` become a `Select` (rename uses `Alias`), `cast` and
`fill_null` become `WithColumn` per column, and `drop_nulls` becomes a `Filter`.
Only `tail` needed a node, because a trailing window cannot be pushed into a
scan: the row count is unknown until the source runs.

`Series#==` is element-wise and returns a boolean series, so comparing two
series with `==` is always truthy — `same_as?` exists for structural comparison
(§8.5).

This phase also fixed a real bug: `select` marked every aliased column nullable,
so `rename` through the planner produced a different schema from the eager
verb. Aliasing a bare column now keeps its nullability (the renamed field is a
copy, C16).

#### 9c. Expression coverage (done, two deferrals)

- [x] Decimal **comparison**: decimals unify at the wider scale with
      `Decimal128(38, s)`, and `Prism::Values` materializes them as
      `BigDecimal` so the scale survives (the raw scaled integer would drop it)
- [x] Out-of-range literal folds to a constant boolean, as Polars does
- [x] Dictionary arrays materialize as their decoded values
- [x] Decimal **arithmetic**: `Coerce.arithmetic_operands` keeps each side's
      precision and scale, `Coerce.arithmetic_dtype` applies Arrow's Hive rules
      (the same rules the kernels implement, so `dtype` equals `eval`'s dtype),
      integers promote to scale 0, floats fall back to `Float64`, and a scale
      overflow raises at planning time. Done post-v0.1; see
      `spec/prism/decimal_arithmetic_spec.cr`.
- [x] Nested (`list`/`struct`/`map`) materialization: `Value` gained
      `Array(Value) | Hash(String, Value) | Hash(Value, Value)`, which is a
      recursive alias **through containers** and is legal in Crystal (`JSON::Any`
      is built the same way — the earlier claim in §17 that aliases cannot
      recurse was wrong, and this needed no new value type). Done post-v0.1; see
      `spec/prism/nested_spec.cr`.

**Notes:** the fold is Polars' rewrite
`when(col.is_not_null()).then(constant).otherwise(null)`. It matters because
`arrow-cr`'s *safe* cast turns an overflowing literal into null, so without it
`Int32 col > 3_000_000_000` quietly compares null on every row. Arithmetic with
such a literal raises `Prism::DtypeError` instead, rather than nulling silently.

`Value` gained `BigDecimal`, which is why the "unsupported dtype" spec now uses
a struct array: decimals materialize instead of raising.

#### 9d. Performance

- [x] Projection pruning through joins: map suffixed output names back to the
      side that produced them
- [x] Slice attached to `Sort`/`GroupBy`/`Distinct` as Polars does (`Plan::Slice`),
      with nested limits composing instead of stacking, and `DataFrame#sort_by_slice`
      gathering only the window's indices
- [x] Benchmarks: `filter`, `select`, `group_by` on 1e6 rows, Parquet read/write
      with and without pushdown — `make bench`, results in
      [`docs/benchmarks.md`](../docs/benchmarks.md) (§14)
- [x] Window gather for a pinned slice: `DataFrame#sort_by_slice` collects only
      the window's indices, so `sort_by + head(10)` no longer copies every row
      (229 ms → ≈160 ms per the benchmarks). A bounded-heap top-k stays an
      `arrow-cr` kernel, not a Prism change.
- [x] Switch join/distinct keys to `arrow-row` (`Prism::RowKeys`): joins hash
      canonical byte rows from `Arrow::RowConverter` instead of boxed values,
      `distinct`/`unique`/`n_unique` became O(n), and float keys are
      canonicalized (`-0.0`/`0.0` one key, every NaN one key) so keying follows
      `==` and `group_by` agrees (C18, §14)

#### 9e. Release

- [x] `examples/` for the README workflows: `quickstart.cr` (expressions,
      `group_by`, join), `parquet.cr` (write/read, projection + predicate
      pushdown, `explain`) and `viewer.cr`, an interactive table browser on
      `dsisnero/bubbletea` + `dsisnero/bubbles` (table viewport) with
      `dsisnero/ultraviolet` — the TUI counterpart to `to_styled`. All three are
      development-dependency only, and compile-or-run checked by
      `spec/examples_spec.cr` (`PRISM_EXAMPLE_SPECS=1`).
- [x] Memory notes: `#to_arrow` copy cost documented in
      [docs/architecture.md](../docs/architecture.md#memory-what-to_arrow-costs),
      including what is free (one chunk, zero rows), what copies (one chunked
      concatenation), and how to avoid it (`each_batch`, larger `batch_size`).
- [x] Property checks: `spec/prism/property_spec.cr` compares `distinct`,
      `group_by` (one and two keys), `join` (inner/left/semi/anti), `sort_by` on
      nullable floats, float keys, lazy-vs-eager and chunked-vs-single-batch
      against hand-written references over seeded random frames
- [x] API cleanup: removed `Prism.scan(frame)`; `df.lazy` is the only in-memory
      lazy entry (one per source, matching Polars' `df.lazy()` / `pl.scan_*`),
      with all 22 call sites migrated and the rule recorded in §4 and §9
- [x] v0.1.0 tag — published on `dsisnero/prism` after the opt-in suites went
      green (340 examples at the time; a version-consistency spec followed)
- [x] v0.1.1 tag — the two post-0.1.0 features (decimal arithmetic, nested
      materialization) released on `2026-11-02` after
      `PRISM_COMPILE_SPECS=1 PRISM_EXAMPLE_SPECS=1 make test` went green (365),
      and verified as a consumer: a fresh project with
      `prism: github: dsisnero/prism` resolves `0.1.1` and runs `group_by`
- [x] v0.2.0 tag — tagged and pushed on `2026-11-03` after
      `PRISM_COMPILE_SPECS=1 PRISM_EXAMPLE_SPECS=1 make test` went green (503;
      498 without the opt-in suites, against `arrow-cr` `744f9ae` /
      `parquet-cr` `25a889e`). The changelog was re-merged for phases 12–25 (it
      had been assembled by prepending, so `[Unreleased]` carried two `Fixed` and
      two `Performance` headings), and the release adds
      [`docs/polars-parity.md`](../docs/polars-parity.md). `shard.yml` and
      `Prism::VERSION` both say `0.2.0` and the suite checks them against each
      other. Verified as a consumer after the push: a fresh project with
      `prism: github: dsisnero/prism` and `version: 0.2.0` installs `prism 0.2.0`
      (`arrow-cr` from GitHub, `parquet-cr` `25a889e`) and runs `group_by`,
      `if_else` and `sort_by`, with `Prism::VERSION` reporting `0.2.0`.
      **Re-pointed** the same day to the Phase 26 commit (519/524 examples,
      `arrow-cr` `78b0cd4`) — the changelog folded `[Unreleased]` into `[0.2.0]`
      first, so the tag, the notes and the tree agree — and the consumer check
      was re-run against the moved tag: a fresh project installs `prism 0.2.0`
      with `Prism::Membership` present and gets `[false, true, nil, true]` from
      both `col("title").is_in(titles)` and `frame["title"].is_in(titles)`, the
      mask filter `[2, 4]`, and `read_csv(infer_rows: 0)` as `Utf8`
      `["1989", "1993"]`.

**Notes:** the examples are run, not eyeballed: `spec/examples_spec.cr` compiles
and executes each one and asserts the summary lines it prints (`rows: 5, columns:
4`, `rows read: 5`, `projection: [region, qty]`), so a README snippet that stops
working fails a spec. Compiling one example costs a full dependency build, hence
the `PRISM_EXAMPLE_SPECS=1` gate, matching `PRISM_COMPILE_SPECS`.

The viewer needed a dependency change: `lipgloss` moved from `path: ../lipgloss`
to `github: dsisnero/lipgloss` because `bubbletea` depends on it and shards
refuses one shard name from two sources (the sibling checkout is at the same
commit, `cdf2115`). `bubbletea` and `bubbles` are development dependencies, so a
consumer installs none of it.

### Phase 10 — repository rename (done)

- [x] `shard.yml` `name: prism`; `src/dataframe.cr` → `src/prism.cr`
- [x] `spec/spec_helper.cr` require path; README/docs `require "prism"`
- [x] GitHub repository is `dsisnero/prism` (created at v0.1.0)
- [x] `shard.yml` dependencies switched from `path:` to `github:` so
      `shards install` works for consumers, and the README install block uses the
      published form
- [x] The sibling `parquet-cr` had to stop pointing at `path: ../arrow-cr` too:
      shards refuses one shard name from two sources, so a transitive path
      dependency made the whole graph unresolvable (fixed in `parquet-cr`
      `25a889e`)
- [ ] Local checkout folder `dataframe/` → `prism/` — cosmetic, and moving the
      working tree mid-session buys nothing. Do it whenever convenient; nothing
      in the repo references the folder name.

### Phase 12 — RedAmber ergonomics (done)

The RedAmber-derived surface from §17, landed after `v0.1.1`. Every item is sugar
over existing verbs; none adds a new execution path.

- [x] `Series` comparison operators (`== != < <= > >=`, series or scalar), with
      the column-vs-literal dtype rule factored out of `Coerce#target` into
      `Coerce.with_literal` so `series > 10` coerces exactly like
      `col("x") > 10`
- [x] `DataFrame#filter(mask : Series)` — boolean masks keep the same three fast
      paths and the chunking when the mask comes from the frame's own columns
- [x] `DataFrame#remove(expr)` / `#remove(mask)` and `LazyFrame#remove(expr)`:
      keep rows where the predicate is false **or null**, which is not
      `filter(pred.not)`
- [x] `sort_by("-col")` descending shorthand through `Prism.sort_key`, shared by
      eager and lazy verbs
- [x] `slice(range)` plus `df[range]` and `df[[names]]`: negative and omitted
      endpoints, `...` exclusive, bounds clamp instead of returning `nil`
- [x] One-call `GroupBy` aggregates — `sum mean min max count n_unique median std
      var` — named columns or every eligible column, input names kept, keys never
      aggregated (`Prism::DuplicateColumn` if asked explicitly)

**Acceptance:** each shorthand produces the rows the long form produces: mask
filtering and `remove` are compared against `filter` on frames with nulls and
across chunk boundaries, range slicing is compared against `slice(offset,
length)`, `-col` against `order: :desc`, and one-call aggregates against the
equivalent `aggregate(...)`. Specs: `spec/prism/{verbs,dataframe,group_by,
series,lazy}_spec.cr` (405 examples total).

**Notes carried forward:**

- A **bare `Range` restriction is not more specific than `Enumerable(T)`** (C22),
  so `def [](range : Range)` silently loses dispatch to the column-list overload
  and `df[1..3]` is read as column names. The row overload must declare its type
  parameters: `def [](range : Range(B, E)) : DataFrame forall B, E`.
- A **type-restricted splat requires at least one argument** (C23), so
  `def sum(*columns : String | Symbol)` cannot be called as `sum`. The empty form
  is a separate overload, generated by a macro with the no-argument twin.
- `Enumerable(T)` is invariant in `T`, so `Array(String)` does not satisfy
  `Enumerable(String | Symbol)`. The column-list overload is
  `Enumerable(T) forall T` and maps each name through `Prism.col`, which is where
  a non-name type becomes a compile error.
- `select` is a keyword (C17) and bites inside `[]` too: the projection overload
  spells `self.select(...)`.
- Preferring a `Series` overload of `filter` means the block form must stay
  overload-free (`filter(&)`), because the block's return type decides between
  the expression and mask paths.

### Phase 13 — Row materialization (done)

The §17 "typed row structs" candidate, plus the dynamic row API it is the typed
counterpart of. Rows are an edge (§14), so nothing here changes execution: it is
the `Value` shape that `Series#to_a` already produces, one row at a time.

- [x] `DataFrame#each_row` / `#rows` / `#row` — the dynamic boundary: one
      `Prism::RowHash` (`Hash(String, Value)`) per row, columns materialized once
      per batch, values following `Value` (nulls `nil`, nested cells containers,
      timestamps `Time`), `IndexError` outside the frame
- [x] `Prism::RowHash` alias names the dynamic row type, so a hand-built row can
      be annotated without repeating the `Value` union
- [x] `define_schema` generates `S::Row`: typed nullable fields, positional
      `initialize`, `to_h` back to `RowHash`, `S::Row.from_hash`, and
      `S::Frame#each_row` / `#rows` / `#row`; field-wise `==`/`hash` come from
      Crystal's struct defaults, so a row is usable as a `Hash`/`Set` key
- [x] Typed rows decode every declared dtype: `Int`/`UInt` widths, `Float32/64`,
      `Bool`, `String`, `Bytes`, `Time` (microsecond timestamp)

**Acceptance:** the same frame of values, reached both ways, yields the same row:
`typed.rows` equals `typed.row(i)`, `Row#to_h` equals `DataFrame#row(i)`, rows
stream in frame order across chunk boundaries, nulls stay `nil` in typed fields,
and `row` raises `IndexError` out of range. Empty, zero-column and zero-chunk
frames are covered. Specs: `spec/prism/dataframe_spec.cr` (37 examples, 7 new)
and `spec/prism/typed_spec.cr` (25 examples, 10 new); the suite is 422.

**Notes carried forward:**

- **Two row shapes, one rule.** The dynamic row is a `Hash(String, Value)`; the
  nominal row exists only where the schema is compile-time data. That is §10's
  boundary restated at row granularity: `Values.extract` learns its dtype at run
  time and must return one closed type, while `S::Row` is generated per
  declaration.
- **Typed fields are nullable** (`T?`) because `define_schema` declares every
  Arrow field nullable, so a decoded row must be able to say "null". A non-null
  declaration would need either a schema-level `nullable:` option or a runtime
  check; both are out of scope here.
- **`each_row` extracts each column once per batch**, then indexes into those
  arrays — no per-cell dtype dispatch. `S::Frame#row(i)` delegates to
  `DataFrame#row(i)` and re-types the hash through `S::Row.from_hash`, so the two
  views cannot disagree about order, nulls or bounds.
- **A literal partial hash is a compile error.** `S::Row.from_hash({"id" => 1_i64})`
  infers `Hash(String, Int64)` and fails where a field's cast cannot apply, which
  is the right outcome (a row must cover every declared field) but reads oddly;
  the runtime `Prism::DtypeError` for a missing field only fires for a hash
  already typed as `Prism::RowHash`. Build the hash with the alias when testing
  that path.
- **`Row` needs no generated `==`/`hash`.** Crystal already compares and hashes
  structs field by field (verified with heap strings and `Bytes`, not just
  literals), so emitting them would only restate an inherited default. A spec
  pins the behaviour — equality, `uniq` and hashing — because the row API
  promises rows work as `Hash`/`Set` keys.
- **`DataFrame#row` takes no negative index**, matching `Series#[]`; Ruby-style
  negative positions live in `#slice(range)` only.

### Phase 14 — Value coverage: intervals (done)

Closes the two gaps the Phase 13 resume block named: interval columns could not
materialize, and a dictionary-encoded float key was compared by value but not
canonicalized.

- [x] `Value` gains `Arrow::IntervalValue`, so `Values.extract`/`extract_at`,
      `Series#to_a`/`#[]` and `DataFrame#rows`/`#row`/`#each_row` all handle
      interval columns (a `define_schema` schema still cannot *declare* one:
      an interval dtype needs a unit, which the macro has no syntax for)
- [x] All three Arrow interval units decode to the same shape: year-month keeps
      its months, day-time converts its milliseconds to nanoseconds, and
      month-day-nano is already `(months, days, nanos)`; packing goes through
      `Arrow.interval_*` rather than a Prism copy
- [x] Display renders intervals in Arrow's `IntervalMonthDayNano` style
      (`1 mons 2 days 0.000000003 secs`, `2 hours 2 mins`, `0 secs`)
- [x] `RowKeys.canonical` canonicalizes a dictionary's float *values* and keeps
      the keys and dtype, so `distinct`, `unique`, `n_unique`, joins and
      `group_by` agree on `-0.0`/`0.0` and NaN payloads for dictionary-encoded
      float keys too

**Acceptance:** every interval unit extracts consistently (`extract` equals
`extract_at` per index) with nulls intact; display and `rows` agree on the
canonical text; a dictionary-encoded float column yields 2 distinct values for
`[0.0, -0.0, NaN, NaN]` instead of 3, keeps its dtype through `Series#unique`,
and groups like the equivalent plain float column. Specs:
`spec/prism/{values,display,dataframe,distinct,group_by}_spec.cr`; the suite is
429.

**Notes carried forward:**

- **One interval shape, no unit.** `Arrow::IntervalValue` is `(months, days,
  nanos)`, so the original interval unit is not part of a materialized value: a
  year-month interval of 14 months renders `14 mons`, not Arrow's
  `1 years 2 mons`. That is the price of one closed `Value` alias for every
  frame (§10 "Why `Values` returns containers"); `Series#cast` to `Utf8` gives
  the unit-specific Arrow text. A per-unit value type would make a row's shape
  depend on the column's dtype, which is exactly what the alias avoids.
- **Day-time intervals become nanoseconds** because that is the narrower
  representation: every millisecond value is exactly representable as
  nanoseconds in `Int64`, so the conversion loses nothing and keeps the three
  units comparable.
- **`Value#to_f64` still rejects intervals**, and no arithmetic kernel accepts
  them. Interval arithmetic (the `arrow-cr` kernels for adding intervals to
  timestamps) is not exposed by Prism yet; materialization is a row-edge
  feature, not a numeric one.
- **Dictionary float keys canonicalize values, not keys.** A rebuild keeps the
  original keys, the key type and `ordered?`, so `Series#unique` can gather rows
  from the canonical array without the dtype shifting under it.
- **Floats nested in list/struct/map keys are still total-order.** Reaching a
  float child means rebuilding the parent layout; the gap is documented in
  `Prism::RowKeys` and in `docs/architecture.md` rather than silently fixed for
  one container type.

### Phase 15 — Vectorized grouped aggregation (done)

The §17 candidate the Phase 12 follow-up measured and could not justify
touching until the numbers said where the time went: ~95% of a 1e5-key
`group_by` was per-group overhead, not the sort.

- [x] `Prism::GroupedAgg` reduces one operand across **every** group in one pass
      instead of evaluating the aggregate expression per group: the operand is
      evaluated once over the whole sorted batch (and shared between aggregates
      that name it), and the result is one typed array
- [x] Vectorized tier: `count` (validity-bitmap popcount per range, as Polars'
      `agg_valid_count` does), `count_all` (range lengths), `first`/`last` (one
      `Arrow.take` of the boundary rows), `sum`/`mean` (one fold per group,
      wrapping integers and IEEE floats), `min`/`max` (one fold per group, IEEE
      total order for floats, `bool_and`/`bool_or` for booleans, byte order for
      strings)
- [x] `n_unique`/`std`/`variance`/`median` keep the per-group Arrow kernel but
      start from the already-evaluated operand and build one result array, so no
      expression is re-evaluated and no `Arrow.concat` happens
- [x] A nested aggregation (`col("a").sum.mean`) and any dtype `Series#min` itself
      rejects keep the original per-group evaluation, so error messages and
      undefined shapes are unchanged
- [x] `GroupBy#execute` no longer keeps `Arrow.concat`-of-pieces on the common
      path; `concatenate_groups` survives only as that last resort

**Acceptance:** `make bench` with the same harness before and after: on a
1e6-row/1e5-group frame, `count` 419 → 235 ms, one `sum` 326 → 235 ms, three
aggregates 544 → 237 ms, `n_unique` 469 → 329 ms. One aggregate and three cost
the same, which is the whole point — the aggregate layer is no longer where a
group-by spends its time. Results are unchanged: the full suite is green and
`group_by_spec.cr` gained parity specs for wrapping integer sums, IEEE total-order
float extremes, boolean extremes, null-at-the-edge `first`/`last`, all-null
groups, and a counting expression that proves the operand is evaluated **once**
for all groups (shared by `sum` and `count` over the same operand).
`property_spec.cr` adds a per-key oracle for `first`/`last`/`count`/`count_all`.
Suite: 436 examples.

**Notes carried forward:**

- **Contiguous ranges are what make this possible**, and that is the strongest
  argument yet for sort-based grouping: `first`/`last` collapse to one `take`,
  `count` to a popcount, and each numeric fold to one pass. A hash grouping
  (`GroupsType::Idx`) would need a gather per group — the exact cost this phase
  deleted. Polars draws the same line: its `GroupsType::Slice` path is the fast
  one, and its per-group `_agg_helper_slice` fallback preallocates the output,
  which is the shape the remaining per-group kernels here use.
- **`count` reads validity bits, not rows.** `ArrayBase#count` is
  `len - logical_null_count`, so counting valid bits in the group's sliced
  validity buffer gives the same answer with one bit operation per eight rows.
  Using `logical_nulls` (not `nulls`) keeps dictionary arrays agreeing with
  `Series#count`.
- **Empty and all-null groups are pinned.** `first`/`last` return the group's
  edge row even when it is null (they are views, not "first non-null"), and an
  all-null group's `sum`/`min`/`max`/`mean` is null, not zero.
- **The remaining cost is the sort and the full-width gather**, not the
  aggregation, which is what moves column pruning in eager `group_by` to the top
  of the next-up list.

### Phase 25 — Conditional expressions (done)

The one expression family the library was missing: derived columns could be
arithmetic, comparisons, `fill_null` or `coalesce`, but there was no per-row
choice, so "label these rows" needed a `with_column` per case or a mask filter.

- [x] `Prism.if_else(condition, then_value, else_value)` — one node, `IfElse`,
      evaluated with `Arrow.zip`
- [x] `Prism.case_when([{cond, value}, ...], otherwise)` — folded into nested
      `if_else` calls, first match wins, so it reads like SQL `CASE` or Polars'
      `when().then().when().then().otherwise()`
- [x] Non-expression arguments are wrapped with `Prism.lit`, so both branches can
      be plain values; the `Prism::DSL` mixin exposes both functions
- [x] Branch dtypes coerce through `Coerce.target`, the rule arithmetic uses: a
      literal adopts the column's dtype when the cast is lossless
      (`if_else(cond, int32_col, 7)` stays `Int32`), and mismatched families widen
      (`if_else(cond, int_col, 1.5)` runs in `Float64` instead of truncating)
- [x] `if_else(cond, a, b).to_s` is its canonical key, and `Coalesce` gained the
      same `to_s` — it printed an object address until this phase, which
      contradicted "expressions are values"

**Acceptance:** a null condition takes the else branch, pinned from both sides —
`Arrow.zip` treats a null mask as false (verified directly: mask
`[true, false, nil]` over `[1,2,3]`/`[10,20,30]` returns `[1, 20, 30]`) and
Polars' `when/then/otherwise` does the same, so `case_when` means "first branch
that matches" without a special null rule. Specs cover per-row selection, null
conditions, nulls inside the selected branch, scalar branches, dtype coercion
(`Int64`+`Float64` widens, `Int32`+`Int64` literal stays `Int32`), use inside
`filter`/`select`, nesting, two
chunks, the lazy plan, `key`/`columns`/`dtype` without data, and the error paths
(non-boolean condition, branches with no common dtype, unknown column).
`spec/prism/conditional_spec.cr` plus the `Coalesce` printing spec. Suite: 498
examples.

**Notes carried forward:**

- **The kernel already had the semantics.** `Arrow.zip`'s null-mask rule is
  Polars' rule, so the conditional needed no divergence note — worth checking
  before writing one, since the intuition ("null condition → null result", which
  is what R's `if_else` does) is wrong for both Arrow and Polars.
- **Nesting is the implementation, not a second semantic.** `case_when` is
  `reverse_each` over `if_else`, so the two can never drift; a null condition
  falls through because the inner call takes the else branch.
- **`filter` needs no null special case.** `if_else(...) > 5` on a row whose
  selected branch is null yields a null comparison, and `filter` already drops
  those — the same rule as any other expression.

### Phase 26 — `is_in`, and a CSV contract that holds (done)

Both gaps came from a downstream consumer's issue tracker (`prism.1.md` for set
membership, `prism.2.md` for `read_csv`), where each had forced a workaround:
a hand-written `Arrow::BooleanArray` row filter for a 9.2 GB scan, and an explicit
all-`utf8` schema when reading a CSV.

- [x] `Expr#is_in(values, nulls_equal: false)` and `Expr#is_in(array)`: one
      `IsIn` node holding a **constant** set encoded once, evaluated with
      `arrow-cr`'s `ArrayBase#is_in`
- [x] `Series#is_in(values, nulls_equal: false)` for the mask surface
      (`df.filter(df["title"].is_in(titles))`), sharing
      `Prism::Membership.matches` with the node so the coercion rule, the null
      rule and the kernel cannot drift — and validating the dtype up front, so
      an empty column rejects a mismatched set instead of passing silently
- [x] nulls follow comparisons (a null cell yields null) unless
      `nulls_equal: true`, which is Polars' `nulls_equal` flag and Arrow's
      kernel rule — so `filter` and `remove` behave exactly as for any predicate
- [x] the set is a constant, so `key` carries its length and a digest of its
      values instead of the values: plans and CSE keys stay short, and two
      different sets of the same size still differ
- [x] predicate pushdown needed no new code: the Parquet row filter evaluates
      the expression over the projection, so `read_parquet(path, columns: [...],
      predicate: col("title").is_in(titles))` decodes only matching rows, and the
      lazy optimizer pushes it into `ScanParquet` like any conjunct
- [x] `read_csv(infer_rows: 0)` builds an all-`utf8` schema from the header
      instead of forwarding `0` to `infer_schema`, which infers nothing and
      returns every field as `Null` — the documented contract actually holds now,
      and a negative `infer_rows` is an `ArgumentError` instead of nonsense

**Acceptance:** both surfaces run one helper over one kernel — measured on the
phase's fixture, the kernel alone is 34.1 ms for 1e6 rows against a 12k-title
set, `Series#is_in` 36.1 ms, and `filter` through either form 61–63 ms (it was
682 ms before `78b0cd4`), with identical rows out. Membership matches the column
dtype after `Coerce.unify`, so
`col("b").is_in([10, 30])` works against an `Int64` column with `Int32` literals;
nulls are pinned in both modes, `is_in([] of String)` is all-false, a 5,000-value
set keeps a key under 80 characters, and a set with no common dtype with the
column raises `DtypeError` from `dtype(schema)`. The Parquet specs read a real
file with a set predicate (dropping the null-key row), with `nulls_equal: true`
(keeping it), and with the downstream shape — one set tested against two columns
and OR'd — since that is what the consumer's scan actually writes; the lazy specs
pin the pushdown in `explain` and compare the collected rows against the eager
reader. CSV specs cover the all-string schema, a value round-tripping as its
source text, an explicit schema winning over `infer_rows: 0`, and the negative
argument, and `series_spec` pins column/expression parity, chunking, dtype
coercion and the empty-series dtype check. Suite: 519 examples.

**Notes carried forward:**

- **The kernel is the cost, not the expression — and it moved in a day.** At this
  phase's first measurement `filter(is_in)` was 682 ms for 1e6 rows against a 12k
  string set, of which 673 ms was `ArrayBase#is_in` sorting the set and binary
  searching per row (`O(n log m)` comparator calls), against 29.6 ms for a plain
  `Set(String)` probe. Filed as
  [`shard_issues/arrow-cr.done.3.md`](../shard_issues/arrow-cr.done.3.md) rather than
  duplicating a kernel in Prism, and fixed upstream in `78b0cd4` (hash probe for
  the leaf dtypes, comparator fallback for nested/dictionary/run-end/interval/
  null, float keys by bit pattern, zero-copy byte slices). Re-measured from Prism
  on the same input: kernel 673.2 → 33.7 ms, `filter(is_in)` 682.0 → 53.5 ms,
  against a 27.7 ms `Set` baseline — 1.2x the hand-written probe, so switching
  the downstream scan to the expression is now a simplicity call, not a trade.
  The lesson is the one §14 keeps teaching: report the kernel gap with numbers
  instead of growing a second one.
- **Arrow has no `is_in` to be faithful to.** `arrow-rs` 60.0.0 has no such
  kernel, so the algorithm is `arrow-cr`'s own choice — which is why "port the
  upstream behaviour" is not the answer here, and the report asks for a hash fast
  path rather than a parity fix.
- **A constant set belongs in the expression, not in a chain.** `is_in` exists
  because 12k values × 2 columns as `|` terms would be 24k expressions compiled,
  type-checked and CSE-scanned per scan; one encoded array is one node.

### Phase 27 — property oracles for the sort engine, and dictionary membership (done)

The plan's next-up was empty, so this phase went looking for a failing case
instead of picking a fresh feature: oracles for the newest surface, then a probe
across dtypes the oracles do not reach.

- [x] `property_spec.cr` gains four oracles: multi-key `sort_by` (four key sets
      that exercise all three `SortEngine` strategies), `top_n` against the prefix
      of that same reference order, `is_in` against a `Set` probe (both surfaces,
      nulls and `nulls_equal`), and `if_else` against a per-row choice
- [x] the sort oracle is a lexicographic reference with the input order as the
      tie-break, so a strategy that disagrees about direction, null placement or
      stability fails the same file the optimizer tests live in
- [x] probing beyond the oracles found a real gap: `is_in` raised on a
      dictionary-encoded column —
      `cannot combine Dictionary(Int32, Utf8) and Utf8; cast one side explicitly`
      — although `sort_by`, `group_by`, `distinct` and joins all accept one, and
      a set literal has no side to cast. `Prism::Membership.target` now unifies
      the **decoded** dtypes and the cast decodes each side, so a dictionary
      column (and a dictionary-encoded set, including one with a different key
      width) compares through its values

**Acceptance:** the oracles are deterministic (120 rows, six seeds) and fail when
the engine regresses — the row-encoded, passes and chain strategies are compared
against one reference order rather than against each other. The dictionary case
is pinned on both surfaces: the expression returns `[true, false, nil]` for a
dictionary column under the default null rule (null propagates), the mask form
agrees row for row, a `Dictionary(Int8)` set against a `Dictionary(Int32)` column
works, and a dictionary of a different value family still raises `DtypeError`.
Suite: 527 examples.

**Notes carried forward:**

- **An oracle run that finds nothing is still worth keeping, but the probe is what
  found the bug.** The four new oracles passed on the first run — the sort engine
  has been exercised hard — while a five-line script across dtypes nobody had
  tried (`is_in` on a dictionary) found the gap. Both belong in this phase: the
  oracle is the standing guard, the probe is the method.
- **Compare through values, like every other keyed verb.** `distinct`,
  `group_by`, joins and `n_unique` all go through `Prism::RowKeys`, which encodes
  a dictionary's values; membership doing something different was the whole bug.
  The rule now lives in one place (`Membership.target`) so a third surface cannot
  invent its own.

### Phase 28 — `concat` says what differs, and tolerates an empty seed (done)

Phase 27's note said the next phase should start by probing what the oracles do
not reach. Probing verbs instead of dtypes found this, in five lines:

```text
concat with empty frame   RAISES Prism::SchemaError: cannot concatenate frame 1:
                          schema differs (["a", "b", "c"] vs ["a", "b", "c"])
```

The message contradicts itself, and it fires for the ordinary "concat results
onto an empty accumulator" pattern: an empty frame built from empty arrays is
non-nullable (nullability is derived from the data), while a frame that holds
nulls is nullable, so the schemas differ on a flag that a zero-row frame cannot
violate.

- [x] `Prism.concat` reports the actual difference — `column score: Float64 vs
      Int64`, `column 1: expected "name", got "label"`, `missing column "score"`,
      `unexpected column "extra"`, `column id: expected nullable, got non-null`
      — instead of printing two column-name lists
- [x] names and dtypes still have to match for every frame, rows or not: an empty
      frame with an `Int32` column against `Int64` is a bug in the caller and
      says so
- [x] nullability is only checked for a frame that carries rows, and zero-row
      frames are skipped when building the batch, so a nullable seed no longer
      fails and no longer sets the output schema
- [x] the reference schema is the first frame **with rows**, so an empty seed
      cannot become the result's schema; an all-empty input keeps the first
      frame's schema and produces a zero-row frame

**Acceptance:** the three cases are pinned in `join_spec.cr` (the file that owns
`Prism.concat`): a nullable frame with a non-nullable seed both ways round, a
zero-row frame with a different dtype still raising, and the three message shapes
(dtype, extra column, missing column). Suite: 530 examples.

**Notes carried forward:**

- **A self-contradictory error is a bug.** `cannot concatenate frame 1: schema
  differs (["a","b","c"] vs ["a","b","c"])` named no difference at all — principle
  6 ("fail with context") was only half met: it said which frame, not what. The
  field-by-field comparison that produces the message is also what makes the
  nullability rule expressible.
- **Nullability is not data.** Arrow derives it from the arrays, so an empty
  frame is non-nullable whether or not its author meant it to be; treating it as
  part of the concat contract made the accumulator pattern depend on an accident.
  Dtypes stay strict because they *are* the data contract.

### Phase 29 — one column, one name (done)

Probing verbs rather than dtypes again, per Phase 27/28's note. Three verbs built
a schema by name and never checked the result:

```text
rename({"b" => "a"})                     -> ["a", "a", "c"]
select("a", "a")                         -> ["a", "a"]
select(col("a"), col("b").alias("a"))    -> ["a", "a"]
group_by("g", "g")                       -> ["g", "g", "s"]
aggregate(g: col("q").sum)               -> ["g", "g"]
```

Every one of those frames looks fine: `to_s` renders, `to_arrow` carries the
duplicate field, a Parquet write succeeds, and `df["a"]` silently returns the
**first** column — the other is unreachable. `hstack`, join suffixing and
`with_row_index` already raised, so the invariant existed; these paths leaked.

- [x] `Prism.ensure_unique_names!(names, context)` — one check, naming the column
      and the verb
- [x] eager `rename` checks the **result** names, so a swap
      (`{"a" => "b", "b" => "a"}`) stays legal and renaming a column to itself is
      a no-op; `select` checks its output names, so a repeated name and a
      colliding alias both fail while two aliases of one column still work
- [x] eager and lazy `group_by` reject the same key twice (at `group_by`) and an
      aggregate named after a key (at `aggregate`), with a message that says which
      rule was broken; `LazyFrame#select` checks the plan's schema contract, which
      also covers `LazyFrame#rename` (it delegates to `select`)
- [x] `GroupBy.key_name` became a class method so the lazy builder uses the same
      naming rule instead of re-deriving it

**Acceptance:** every collision above raises `Prism::DuplicateColumn` naming the
column, eagerly and through the plan, and the legal neighbours are pinned too —
the rename swap, `rename("qty", "qty")`, `select(col("qty").alias("left"),
col("qty").alias("right"))`, distinct aggregate names. Suite: 544 examples.

**Notes carried forward:**

- **The invariant is only worth having if every path enforces it.** `hstack` and
  join suffixing raised from the start; `rename`, `select` and `group_by` did not,
  and the failure mode was the worst kind — a frame that renders, serializes and
  answers lookups with the wrong column. One helper, called from every verb that
  builds a schema by name, is what makes it an invariant rather than a convention.
- **Check the result, not the operation.** Validating `rename` pair by pair would
  reject a legitimate swap; validating the output names accepts the swap and
  rejects two renames onto one name. The same shape applies to `select`.
- **Two of the three were found by listing the constructors of a schema**, not by
  reading the verbs' docs: `Arrow::Schema.new` call sites are the places a
  duplicate can be born.
- **Verified against Polars**: `rename` matches (it raises `DuplicateError` when
  the target is taken), and `select` is stricter than Polars, which tolerates
  duplicate output names and only rejects them on `df.columns = [...]`. Prism
  rejects them because `df[name]` is single-valued — a second column of that name
  would be silently unreachable — and `polars-parity.md` records the difference.

### Phase 30 — `fill_null` fills only what the value fits (done)

Probing `fill_null` across dtypes, the last item on Phase 29's "untried surface"
list:

```text
fill_null(0)    -> i: 0 ✓   f: 0.0 ✓   s: "0" ✗   b: false ✗   l: [0] ✗
fill_null("z")  -> s: "z" ✓                              l: [nil] ✗
fill_null(true) -> b: true ✓  i: 1 ✗  f: 1.0 ✗  s: "true" ✗  l: [1] ✗
```

The verb asked `Arrow.can_cast_types`, which says yes to an `Int64` into `Utf8`
and to a scalar into `List<Int64>`, so a frame-wide fill rewrote columns the value
has nothing to do with — quietly, and with plausible-looking output.

- [x] `Coerce.fillable?` — same family, no narrowing: equal dtypes, null, decimal
      from integer, integer into integer, integer or float into float, and, for
      the non-numeric families, `same_family?` plus a legal cast. A float literal
      never fills an integer column; nothing fills a list, struct or map with a
      scalar
- [x] the frame-wide verb filters with it, so `fill_null(0)` fills integer and
      float columns only; the named form, `Series#fill_null` and
      `Expr#fill_null` (through `FillNull#dtype`) raise `Prism::DtypeError`
      naming the column instead of coercing
- [x] eager `fill_replacements` validates before building batches, because filling
      never changes a dtype and therefore never ran `#dtype` on its own — the
      silent cast lived in `Coerce.cast` at eval time
- [x] lazy mirrors both forms and validates when the plan is built, matching the
      eager verb, rather than failing at `collect`

**Acceptance:** a mixed frame of `Int64`, `Float64`, `Utf8`, `Boolean` and
`List<Int64>` is filled with `0`, `"z"`, `true` and `1.5`, and each time only the
columns the value fits change; a narrow `Int32` column stays `Int32`; named
replacements for a list or a float-into-integer raise; lazy matches eager for both
forms; `Series#fill_null` and `Expr#fill_null` follow the same rule. Suite: 554
examples.

**Verified against upstream (DeepWiki + vendor sources):**

- Polars' *frame-wide* `fill_null(value)` **raises** when a column cannot hold the
  value (`InvalidOperationError`, via `polars-expr/src/dispatch/misc.rs`) rather
  than skipping. Prism skips, which is the wording its own docs have always used
  and the only reading under which the convenience form works on a mixed frame;
  the named form, `Series#fill_null` and `Expr#fill_null` are strict, so the
  divergence is limited and the docs say so (`polars-parity.md`).
- `arrow-rs` `concat_batches` (`arrow-select/src/concat.rs`) **ignores the input
  schemas** and only requires the underlying array types to match — the output
  schema is whatever the caller passes. So Phase 28's strictness is Prism's rule,
  not an Arrow requirement: it exists to avoid publishing a non-null field that
  holds nulls. Widening nullability across frames (a schema union) would also be
  correct and is recorded in §17 rather than done.
- Polars' `is_in` on a categorical compares physical codes but implicitly converts
  a string set into the categorical encoding; two dictionaries can map one code
  to different values, so Prism decodes and compares values. A spec pins the case
  codes would get wrong — `Dictionary(Int32) ["b","a","c"]` against
  `Dictionary(Int8) ["a","b"]` → `[true, true, false]`.

**Notes carried forward:**

- **`can_cast_types` is not "fits".** Arrow's cast table is about representability,
  not intent: `"0"` is a representable cast of `0`, `[0]` of `0`, `false` of `0`.
  A verb that offers to "fill every column that can accept the value" needs the
  narrower question, and Prism already had it for comparisons
  (`literal_cast_safe?`) — the fix was to name it (`Coerce.fillable?`) and use it
  in every fill path.
- **The silent cast was at eval time, not the verb.** `fill_replacements` reuses
  the frame's schema because filling cannot change a dtype, so the new
  `FillNull#dtype` check never ran on that path; the cast happened in
  `Coerce.cast` inside the chunk loop. The named form had to validate up front,
  eagerly and in the plan, which is also where its error belongs.

### Phase 31 — one nullability rule, and casts that never invent nulls (done)

Phase 30's note said to probe what the previous phases had not reached, so this
one probed **schemas** rather than dtypes or verbs: run every verb twice, once
eagerly and once through the plan, and compare the `nullable` flags. Two failures
came out, both from the same missing rule.

```text
df.cast({"nums" => Int64})                    # non-null Utf8 ["1", "abc", "3"]
  -> Arrow::ArrowError: Column 'nums' is declared as non-nullable but contains null values

df.lazy.cast({"v" => Int32}).collect           eager g=Utf8:nn v=Int32:nn
df.cast({"v" => Int32})                        plan  g=Utf8:nn v=Int32:null
Prism.concat([eager, lazy])
  -> Prism::SchemaError: cannot concatenate frame 1: column v: expected non-null, got nullable
```

The first is `RecordBatch.try_new` rejecting the frame Prism handed it: `Arrow.cast`
is a *safe* cast, so `"abc"`, `300` into `Int8` and `NaN` into `Int64` became null,
while `DataFrame#cast` kept the input field's non-null flag. The second is the same
bug one layer up — `cast` and the frame-wide `fill_null` were spelled as a `Select`
of computed expressions, and `Select` declared every computed column nullable while
the eager verbs preserved the input field. `concat` (Phase 28) then refused the
two halves of one pipeline.

- [x] `Expr#nullable?(schema)` — total, like `dtype`, and the only place the
      question is answered: `Col` reports its field, `Lit` is null only for `nil`,
      arithmetic/comparison/`neg`/`not` propagate an operand, `is_null`/
      `is_not_null` are `false`, `cast` keeps its operand, `fill_null` takes the
      replacement, `coalesce` is `false` as soon as one operand is, `if_else`
      follows its branches, `is_in` follows the membership null rule, and
      everything else (aggregations included) stays `true`
- [x] `Prism.output_field(expr, name, schema)` — the one field rule, used by eager
      `select`, `with_column`, `cast` and `fill_null` and by the plan's `Select`
      and `WithColumn`, so a verb and its plan node cannot drift; a bare `Col`
      (and `Alias` of one) still keeps its own field, metadata included
- [x] `Coerce.cast_exact` — every spelling of "cast" (`DataFrame#cast`,
      `Series#cast`, the `Cast` node, and therefore the plan) counts the nulls the
      kernel added and raises `Prism::DtypeError` naming the column and the count
      (`cannot cast column "nums" from Utf8 to Int64: 1 of 3 values do not fit and
      would become null`), instead of nulling data or crashing inside Arrow
- [x] `fill_null` now *drops* the flag on the columns it fills (the nulls are
      gone), eagerly and in the plan; `with_column("copy", col("nn"))` is now
      non-null like `select(col("nn").alias("copy"))` already was
- [x] `col("a").coalesce(col("b"))` compiles: `[self] + others` inferred
      `Array(Col)` and only mixed operands type-checked, found by pinning the
      `coalesce` rule

**Acceptance:** `spec/prism/nullability_spec.cr` pins the rule node by node, the
eager/plan agreement per verb, the invariant that a declared non-null column holds
no nulls, the four ways a lossy cast raises (verb, plan, expression, `Series`, plus
the narrowing case), the legal neighbours (a column that holds nulls casts fine
when every value fits; casting to the same dtype is a no-op), and both `concat`
compositions that used to fail. `property_spec.cr` adds the invariant as an oracle
over six seeds — every pipeline's declared non-null fields are checked against the
values, eagerly and after `collect`, and the two schemas are compared. Suite: 580
examples (586 with the compile and example specs).

**Verified against upstream (DeepWiki + vendor sources):**

- Polars' `cast` is strict by default, and its mechanism is the one used here:
  `cast_chunks` (`crates/polars-core/src/utils/series.rs`) casts each chunk with
  `check_nulls` set for `CastOptions::Strict`, compares the null count before and
  after, and calls `handle_array_casting_failures` when it grew — raising even for
  a column that was already nullable, with a message of the form
  `conversion from Utf8 to Int64 failed for 1 out of 3 values: ["abc"]`. So
  counting added nulls is Polars' rule, not an invention; Prism adds the sample
  values for the same reason. `CastOptions::NonStrict` (`strict=False`) is the
  nulling opt-out and is exposed as `strict: false` (Phase 35);
  `CastOptions::Overflowing` (`wrap_numerical`) wraps numeric overflow instead and
  is exposed as `overflowing: true` (Phase 53).
- Polars does **not** track per-column nullability: `Field` is a name plus a
  `DataType`, and nulls live in the `ChunkedArray` validity bitmap, so
  `fill_null` cannot "drop a flag" there. `Expr#nullable?` is therefore a Prism
  rule, and the closest upstream analogue is
  `predicate_non_null_column_outputs` in
  `crates/polars-plan/src/plans/aexpr/properties/general.rs`, which reasons about
  which operations preserve or materialize nulls. The constraint it serves is
  internal consistency (verb vs plan) plus Arrow's `RecordBatch` check (a non-null
  field must not hold nulls).
- Null propagation matches Polars node for node: arithmetic and comparisons
  propagate an operand's null and add none; `is_null`/`is_not_null` answer every
  row; Kleene `and`/`or` turn `null & false` into `false` and `null | true` into
  `true`; a null `when` condition skips its branch and falls through to
  `otherwise`, which is what `if_else`'s "null takes the else branch" encodes.
  **One divergence found by the check:** Polars' integer `floordiv`/`mod` return
  null on a zero divisor, while `arrow-cr`'s checked kernels raise
  `Arrow::ArrowError: Divide by zero error`. Prism inherits the raise, and
  `Binary#nullable?` is sound only for as long as that is true — recorded in §17
  so a kernel change upstream is a schema change here.

**Notes carried forward:**

- **A schema flag is a claim about data, and `RecordBatch` is the auditor.**
  Nullability was declared in five places (eager `select`, `with_column`, `cast`,
  `fill_replacements` and the two plan nodes) with three different rules, so the
  same pipeline reported different schemas depending on how it ran. The fix is the
  Phase 29 shape — one helper (`Prism.output_field`) plus one predicate
  (`Expr#nullable?`), called from every constructor of a schema — and the
  measurement that found it was comparing the *schemas* of the eager and lazy
  spellings, not their rows. Rows were identical in every failure above.
- **A safe cast is not a cast.** `Arrow.cast` answers "what does this become", and
  its answer for a value that does not fit is `null`; a verb that says "cast this
  column" means "these values, in that dtype". Counting the nulls the kernel added
  is what separates the two, and it is cheap (`null_count` is tracked on the
  array). The same check makes the inferred flag safe, so the guard and the rule
  are one decision, not two.
- **Conservative is not the same as consistent.** `group_by` still reports its key
  and aggregate fields as nullable even when the operand is non-null — a nullable
  field may hold no nulls, so this is safe and it keeps the aggregate layer's one
  schema-construction site (§17). What was *not* safe was two paths answering the
  same question differently.

### Phase 32 — the round-trip oracle, and CSV stops losing values (done)

Phase 31's note said the reader/writer surface had no oracle. This phase wrote one
(`spec/prism/io/roundtrip_spec.cr` over the dtype matrix in
`spec/support/dtypes.cr`: 29 columns, every numeric width, boolean, utf8/large-utf8,
binary, date32/64, time32/64, timestamp with and without a timezone, duration,
interval, decimal, null, dictionary, list, fixed-size list, struct, map — each with
a null in the middle). Parquet and IPC came back exact for every one of them, so
the oracle is a guard rather than a fix. CSV came back exact **only with its own
schema**, and two probes found the places where it silently lost data:

```text
write_csv(binary [0x01, 0x02 0x03])   -> "01", "0203" -> read_csv: Int64 [1, 203]
write_csv(f64 None, then 100 empty)   -> read_csv: Null column, the 101st row's 5 read as null
```

- [x] `write_csv` refuses what has no faithful text form — bytes (hex would read
      back as a different integer) and nested values — with
      `Prism::UnsupportedOperation` naming the column and dtype and pointing at
      Parquet or IPC, *before* the file is opened so a refusal cannot truncate an
      existing one. `arrow-cr` raised `Csv error: Nested type List(Int64) is not
      supported in CSV` (no column) for nested values and silently wrote hex for
      bytes
- [x] CSV inference never returns a `Null` column: a window that holds no value
      for a column falls back to `Utf8`, so a value after the window is read rather
      than dropped, and a header-only file reads as strings instead of `Null`
- [x] the exact schema round-trip is pinned for every dtype the reader can parse
      (numbers, boolean, strings, dates, times, timestamps, decimal, null,
      dictionary), and the documented lossiness of inference is pinned too (a
      dictionary comes back as its values' dtype, a duration as `Utf8`, an `Int32`
      as `Int64`)

**Acceptance:** Parquet and IPC round-trip every dtype exactly, plus a zero-row
frame, a chunked frame, an all-null column, and names that need quoting, are
unicode or empty; CSV round-trips exactly with `schema:` for the dtypes arrow-cr's
parser supports, refuses `binary`/`list`/`fixed_list`/`struct`/`map` by column name,
and reads a header-only or all-empty-window file as strings. Suite: 595 examples
(600 with the compile and example specs).

**Verified against upstream (DeepWiki):**

- Polars infers `String` for a column whose inference window holds only nulls —
  never `NullDataType` — and parses rows outside the window with the inferred
  dtype, raising `ComputeError` if they do not fit. Prism's fallback matches: the
  dtype that cannot lose a value, so the outside-window row is read.
- Polars' CSV serializer (`CsvSerializer`/`serializer_for`,
  `crates/polars-io/src/csv/write/`) rejects nested dtypes outright with
  `ComputeError: datatype {dtype} cannot be written to CSV`, and its catch-all does
  the same for anything else it has no serializer for. Prism refuses the same
  dtypes, and names the offending column, which Polars' message does not.

**Measured, declined: Crystal's stdlib `CSV` as the lexer.** The obvious question
after a CSV phase is whether to stop using `arrow-cr`'s reader. On a 1e6-row ×
4-column (17 MiB) file, best of five, `--release`, machine under load (ratios are
the signal, absolutes are not):

```text
read  all-Utf8 schema (lexer + StringArray builds only)   arrow-cr 913-1048 ms   stdlib 483-615 ms
read  typed frame                                         arrow-cr 823-1383 ms   stdlib 279-577 ms
write                                                     arrow-cr 300-578 ms    stdlib 251-500 ms
```

So stdlib lexes 1.5–2.2x faster and writes no faster. It is declined because after
the lexer the work is arrow-cast's parsers — dates, times, timestamps with units
and timezones, durations, intervals, decimal precision and scale — which are
exactly what makes the `schema:` round-trip exact, and because `CSV.parse`
materialises every cell where `arrow-cr` streams `batch_size` chunks. `batch_size`
was checked first as a cheaper explanation and ruled out (1k/4k/16k/64k/256k all
within noise). The gap is upstream, so it belongs in a report rather than a
second reader inside Prism (§17).

**The report is closed, and the decision still is.** `arrow-cr` `fab3c36` took
the whole ladder the report asked for: rows stay as byte slices, the plain run is
scanned unchecked, the string builders take the slices directly and UTF-8 is
validated without materialising a `String`. Re-measured from Prism on the same
kind of file (`bench/csv_compare.cr`), the reader is now **0.62–0.66x** the
stdlib lexer-plus-builders path it used to lose to, and a typed read is 1.17x the
all-Utf8 one (bar: 2x). See
[`shard_issues/arrow-cr.done.4.md`](../shard_issues/arrow-cr.done.4.md).

**Notes carried forward:**

- **A text format's bug is a lost value, not a raised error.** Both failures here
  produced a frame that rendered, answered lookups and wrote back out: `[1, 203]`
  instead of bytes, and `nil` where the file said `5`. The oracle that catches this
  is a *round-trip*, not a value check — the write then read path is the only place
  where "what the file says" and "what the frame says" can be compared.
- **The refusal belongs before the side effect.** `write_csv(path, frame)` opened
  the file before validating, so a refusal truncated an existing file. Validating
  in both overloads costs one schema walk and makes the error free of consequences.
- **Inference is a guess; it must never be a guess that discards data.** `Null`
  is the only dtype that can represent "I saw nothing" and also the only one that
  silently eats every later value, which is why it is the one inference result
  Prism overrides. Polars reached the same conclusion from the other direction
  (`DataType::String` for an empty window).

### Phase 33 — a CSV schema names columns (done)

Phase 32's note said a text format's bug is a lost value. This one probed the
*options* of the surface it had just covered, and found the same class one level
down: `read_csv(schema:)` handed the schema to a positional parser.

```text
file "a,b\n1,x\n2,y\n", schema {b: Utf8, a: Utf8}
  -> ["b", "a"]  b="1", a="x"       two same-typed columns swapped, silently
file "a,b\n1,x\n",     schema {x: Utf8, y: Utf8}
  -> ["x", "y"]  x="1", y="x"       a frame with names the file never had
schema {a: Utf8, a: Utf8}           -> a frame with two columns called "a"
schema with one column too few      -> Arrow: "incorrect number of fields for line 1, expected 1 got 2"
```

- [x] `Prism.match_csv_schema` — the file's first record, read with the reader's
      own `RecordDecoder` (one bounded decode, 0.8 ms on 17 MiB), is matched to
      the schema **by name**; the schema is reordered to the file's header, which
      is the order the frame keeps. Polars does the same
- [x] a column on one side only raises `Prism::SchemaError` naming it —
      `CSV schema does not match the file: missing column "b"; the schema names
      column "c", which the file does not have (file columns: a, b)` — instead of
      Arrow's count-only message
- [x] two fields of one name raise `Prism::DuplicateColumn`, so an I/O boundary
      enforces the Phase 29 invariant like every other schema Prism builds
- [x] `header: false` keeps positional meaning (there are no names to match) and
      checks the width with a Prism error instead of Arrow's;
      `format.with_header_validation(true)` then asserts that the reader's header
      parse agrees with Prism's

**Acceptance:** `spec/prism/io/csv_spec.cr` pins the reorder (values land under
their own names, file order kept, schema dtypes applied), the two one-sided
mismatches and the both-sided message, the duplicate name, the positional
`header: false` case and its width error. Suite: 604 examples (609 with the
compile and example specs).

**Verified against upstream (DeepWiki + vendor sources):**

- Polars matches a user-supplied `schema` to the CSV header **by name** and keeps
  the file's column order (`infer_schema` in `crates/polars-io/src/csv/read/`),
  raising `SchemaMismatch` when the file has columns the schema does not name or
  the schema names columns the file lacks. Prism's contract is the same, its
  message names the columns rather than only counting them, and the two Polars
  escape hatches (`extra_columns='ignore'`, `missing_columns='insert'`) have no
  Prism spelling yet (§17).

**Notes carried forward:**

- **A schema is a mapping from names, not a list of slots.** Every other API in
  the library treats a schema as `name -> dtype` (`concat`, joins, `cast`), so
  `read_csv(schema:)` was the one place where position decided meaning — and
  where being wrong produced a frame that looked right (two same-typed columns
  exchanged) rather than an error. Matching by name is also what makes the
  Phase 32 round-trip contract hold (`read_csv(io, schema: frame.schema)` cannot
  depend on column order).
- **Validate with the reader's own parser.** The header could have been split on
  the delimiter with a regex, but quotes, escaped quotes, custom delimiters and
  comment lines are the reader's problem already. Reusing its `RecordDecoder`
  bounded to one record costs one buffer copy and no file parse, and then
  `with_header_validation` makes the two parses check each other.
- **The probe was cheap and found real corruption.** Three lines per option —
  schema in order, out of order, foreign names — took minutes and found a silent
  swap; the round-trip oracle from Phase 32 could not see it, because it always
  supplies the schema in the frame's own order.

### Phase 34 — the lazy verbs take every call shape the eager ones do (done)

The smallest item on the Phase 33 "next up" list, and the only one the plan had
already scoped: `df.distinct` and `df.drop_nulls` accept no arguments, but
`df.lazy.distinct` and `df.lazy.drop_nulls` did not compile at all.

```text
df.distinct                    -> every column          df.lazy.distinct      -> compile error
df.drop_nulls                  -> every column          df.lazy.drop_nulls    -> compile error
df.sort_by(keys : Array(SortKey)) -> sorted              df.lazy.sort_by(keys) -> compile error
```

A Crystal typed splat (`*keys : String | Symbol`) requires at least one
argument — it is not the "zero or more" of an untyped splat — so the eager verbs
carry a separate no-argument overload and the lazy ones had never grown one.

- [x] `LazyFrame#distinct` with no arguments plans `Distinct` over every column
      of the input schema, exactly as the eager verb dedupes every column
- [x] `LazyFrame#drop_nulls` with no arguments plans the same all-column
      `is_not_null` conjunction; the named form goes through one private
      `drop_nulls_on` so the two cannot diverge
- [x] `LazyFrame#sort_by(keys : Enumerable(SortKey))`, the key-list form the eager
      verb already had for the planner, so a list built elsewhere needs no splat
- [x] `spec/prism/parity_spec.cr` gains a **call-shape table**: 24 spellings
      (zero-argument forms, splat/list keys, names/exprs `select`, expr/block
      `filter`, both `cast` and both `fill_null` forms, …) each built eagerly and
      lazily and compared by schema and frame, so a verb that gains a shape
      eagerly cannot silently lack it lazily

**Acceptance:** the table compiles (which is the test — the old code could not)
and all 24 shapes produce the same frame through the plan as eagerly. Suite: 605
examples (610 with the compile and example specs).

**Notes carried forward:**

- **A compile error is a passing test's prerequisite.** The red state here is not
  an assertion failure but `wrong number of arguments for
  'Prism::LazyFrame#distinct' (given 0, expected 1+)`; the spec file itself fails
  to build, which is exactly the user's experience. The table is what turns that
  into a permanent guard: one file that calls both surfaces the same way.
- **The asymmetry came from the type system, not from a decision.** `*keys :
  String | Symbol` and `*keys` (untyped) differ: only the untyped splat is
  callable with zero arguments. `DataFrame#distinct` had grown an explicit
  no-argument overload for that reason years of phases ago; the lazy mirror was
  written from the splat form and never noticed. Probing call *shapes* — not
  results — is what surfaces this class, and it belongs in the same file as the
  result comparisons.
- **The key-list overload keeps one meaning for `Enumerable`.** It forwards to the
  same `Plan::Sort`, so `sort_by(keys)` and `sort_by(*keys)` cannot resolve
  directions or null placement differently.

### Phase 35 — `cast(strict: false)`, the nulling opt-out (done)

The queued §17 item, and the one behaviour Phase 31 deliberately left out when it
made casts strict. Red state: the keyword did not exist, so the spec file failed
to build with `no parameter named 'strict'`.

- [x] `strict: false` on all four spellings — `DataFrame#cast` (both forms),
      `LazyFrame#cast` (both forms), `Series#cast` and `Expr#cast` — routes to
      `Coerce.cast` (Arrow's safe cast) instead of `Coerce.cast_exact`, so
      `"abc"` to `Int64` and `300` to `Int8` become null instead of raising.
      Polars' `CastOptions::NonStrict`
- [x] `Cast#nullable?` returns `true` when non-strict whatever the operand is:
      nullability is a claim about what the expression *can* produce, and this is
      the mode that invents nulls. The frame and the plan therefore agree on a
      nullable field even when every value in this chunk happens to fit
- [x] `Cast#key` carries a `,non_strict` suffix, so `Prism::Cse` cannot merge a
      strict and a non-strict cast of the same column (same operand, same target,
      different results)
- [x] the default is unchanged and still strict, so nothing that used to raise
      starts nulling silently; `Series` has no nullability flag, so there the
      nulls simply appear

**Acceptance:** `spec/prism/cast_strict_spec.cr` pins the nulling on the dirty
column, the narrowing case, the nullable field whether or not the chunk contains
a failure, the frame-wide form on a mixed frame, the expression/plan/lazy/`Series`
spellings, the both-modes schema difference, and the CSE identity. Suite: 616
examples (621 with the compile and example specs).

**Verified against upstream (DeepWiki):** Polars' `strict=False` maps to
`CastOptions::NonStrict`, which replaces an unrepresentable value with null;
`CastOptions::Overflowing` (`wrap_numerical`) is the third mode and wraps instead.
All three are exposed now (Phase 35 and Phase 53), with wrapping limited to the
numeric pairs the kernel covers.

**Notes carried forward:**

- **An opt-out has to change the schema, not just the values.** The whole point
  of Phase 31's rule is that a field's flag is a promise; a cast that can invent
  nulls cannot keep a non-null promise, so `nullable?` is true for it and the
  frame, the plan and `concat` all see that. Had it kept the operand's flag, the
  first failed value would have reproduced Phase 31's original crash from the
  other direction.
- **The mode belongs in the key.** Two casts that differ only in strictness are
  different computations; without the suffix, `Cse` would have shared one result
  for both.
- **One keyword, four surfaces, one code path.** Each verb forwards to the same
  `Cast` node or the same two `Coerce` calls, so there is no per-surface
  behaviour to keep aligned — which is also why the red state was a single
  compile error repeated in four files.

### Phase 36 — view, run-end and `Decimal256` columns materialize (done)

The probe this time aimed at the surface the plan named as thinnest: dtypes
`arrow-cr` gained after the value layer was written. Four of them could be built,
filtered, sorted, grouped, written to Parquet/IPC and read back, but **not
printed, rowed or materialized**:

```text
Utf8View, BinaryView, RunEndEncoded, Decimal256(40, 2)
  Values.extract -> Prism::UnsupportedOperation: cannot materialize ...
  therefore df["v"].to_a, df.rows and df.to_s all raised on an otherwise complete frame
```

- [x] `Values.extract` gains `utf8_view` (String), `binary_view` (Bytes),
      `run_end_encoded` (logical values, runs expanded) and `decimal256`
      (BigDecimal at its scale); `extract_at` gains the same four, so a nested
      value inside a struct or list works too
- [x] `Decimal256` decodes through `Arrow.format_decimal_str` on the `I256`'s
      decimal digits rather than `BigDecimal.new(Int128, scale)`, because an `I256`
      does not always fit `Int128`
- [x] run-end arrays dispatch over their three run-end widths (`Int16`/`Int32`/
      `Int64`) and read the logical length from `RunEndBuffer#len`, which is rows
      rather than runs
- [x] the IO matrix gains `utf8_view`, `binary_view` and `decimal256` (all three
      round-trip exactly through Parquet and IPC, and through CSV with a schema);
      run-end is deliberately absent with a comment, because Parquet has no
      run-end encoding and widens the column to its values dtype

**Acceptance:** `spec/prism/values_spec.cr` materializes each of the four both at
the top level and *inside a struct* (which is the `extract_at` path), and
`spec/prism/display_spec.cr` renders a frame holding all four. Suite: 622
examples (627 with the compile and example specs).

**Notes carried forward:**

- **"It works" has an edge set, and the edges are `to_a`, `rows` and `to_s`.** All
  four dtypes passed the operations that look hard (filter, sort, group, join,
  Parquet/IPC round-trip) and failed the one that looks trivial. A dtype is only
  supported when `Prism::Values` knows it, because that is the single dispatch
  point every materializing edge goes through — so the guard belongs there, and
  the oracle belongs in `values_spec.cr`, not in a per-dtype smoke test.
- **`#len` is not always rows.** `RunArray#len` counts *runs*; the logical length
  lives on `RunEndBuffer#len`. A first cut iterated `Array(Value).new(array.len)`
  and produced two rows out of three. Checking the dependency's own vocabulary
  (`logical_len`, `signed_len`) is cheaper than debugging a silent truncation.
- **The probe was three lines per dtype.** Construct one column, then ask for
  `to_a`/`rows`/`to_s`/`distinct`/`sort`/`group_by`. That is twice now (Phase 27
  and here) that a small matrix over *dtypes nobody had exercised* found a real
  gap while the property oracles passed.

### Phase 37 — expressions over the kernels that already exist (done)

A survey of `arrow-cr` `064ece4` against `Expr` found that most of the "missing
Polars surface" was not missing at all: the kernels exist and Prism never wired
them. `Arrow.length`, `contains`/`starts_with`/`ends_with`, `regexp_is_match_scalar`,
`substring`, `date_part` (17 parts), `shift` and `rank` were all reachable, and
none was exposed. Meanwhile the plan's own §6.1 table advertised a string surface
(`str_to_uppercase`, `str_to_lowercase`) and unary math that do not exist in
either library.

```text
col("title").str_contains("open")   -> undefined method 'str_contains' for Prism::Col
col("ts").year                      -> undefined method 'year' for Prism::Col
col("n").shift(1)                   -> undefined method 'shift' for Prism::Col
```

- [x] one new file of nodes (`src/prism/expression/kernel_nodes.cr`) — `StrLength`,
      `StrPredicate` (contains / starts-with / ends-with), `StrSlice`,
      `RegexMatch`, `TemporalPart`, `Shift`, `Rank` — each forwarding one chunk
      to one `Arrow.*` kernel, with `dtype` and `nullable?` so a plan can be typed
      before any data is read. No node loops over rows
- [x] `str_length` reports the kernel's own width (Int32, Int64 for the large
      variants) and counts **bytes**, which is what `str_slice` offsets into;
      `matches` is separate from `str_contains` so the literal one stays literal
- [x] ten `date_part` accessors (`year` … `second`, `weekday` = 1..7 Monday-first,
      `week` ISO) sharing one node
- [x] `shift(n)` (nullable at the boundary, and only when `n != 0`),
      `diff(n) = self - self.shift(n)` composed from existing nodes, and
      `rank(descending:)` (ties share the highest rank, nulls last, never null)
- [x] dictionary columns decode through their values first, the rule `is_in`,
      `RowKeys` and the aggregations already follow, so a dictionary of strings
      answers the same as the strings
- [x] every operand check is a `Prism::DtypeError` naming the column: a non-string
      operand for the string ops, a non-temporal one for `date_part`, and any
      dtype `Arrow.can_rank?` refuses for `rank` — which also **found an upstream
      bug**, filed as `shard_issues/arrow-cr.done.5.md`: `Arrow.can_rank?`
      answered true for decimals while `Arrow.rank` had no branch for
      `Decimal128`/`Decimal256`. The kernel was fixed upstream; the Prism-side
      exclusion it needed is gone (Phase 41)
- [x] the §6.1 table now lists what exists and names what does not, instead of
      promising `str_to_uppercase`/`str_to_lowercase` and six math functions

**Acceptance:** `spec/prism/expr_kernels_spec.cr` pins each kernel's values, null
propagation, dtypes and nullability, the boundary nulls of `shift`, tie handling
in `rank`, the dictionary path, the three error paths, and every expression
through the plan (schema and frame compared with the eager result). Suite: 640
examples (645 with the compile and example specs).

**Notes carried forward:**

- **Check the dependency before writing the wrapper.** The instinct after the
  Polars survey was "wait for arrow-cr to port `arrow-string`/`arrow-arith`"; a
  five-minute inventory showed the string predicates, length, slice, regex,
  date parts, `shift` and `rank` were already there. The genuinely missing list
  is much smaller than the plan's table implied, and it is now written down
  accurately.
- **Compose before you add.** `diff` is `self - shift(n)` on existing nodes, and
  `matches` is `regexp_is_match_scalar`; the only new *kernel* needed here was
  none. Each node that remains is a genuine one-kernel wrapper.
- **A dictionary is a physical encoding, not a dtype.** `Arrow.length(dict)`
  returns a *dictionary* of lengths (`with_values`), which is not what a user
  means by "the length column"; decoding first and declaring the decoded dtype
  keeps the expression surface consistent with `is_in` and the keyed verbs.

### Phase 38 — use the kernels the bump landed (done)

Two things `arrow-cr` `ca106f2` shipped that Prism was still doing itself, plus
two it was missing.

**String case and trim** — red first (`undefined method 'str_to_uppercase' for
Prism::Col`), then one `StrTransform` node over the UTF-8 kernels:
`str_to_uppercase`, `str_to_lowercase`, `str_trim`, `str_trim_start`,
`str_trim_end`. The UTF-8 variants rather than the ASCII ones, because an ASCII
transform silently leaves `"héllo"` unchanged and Polars' default is
Unicode-aware too; the spec pins `"héllo"` → `"HÉLLO"` for exactly that reason.

**`std`/`var` delegation** — the four-pass `sum((x - mean)^2)` (cast, sum,
subtract, multiply, sum, divide, with two full-length temporaries per group)
became `Arrow.variance`/`Arrow.stddev`, a one-pass Welford kernel whose nil rule
(`count <= ddof`) is the one Prism already documented. Measured in one run, best
of five, 1e6 Float64 with 20% nulls:

```text
four-pass std (before)   22.3 ms
Arrow.stddev (after)      6.2 ms    3.6x
```

`mean` deliberately stays Prism's `sum / non-null count`: it measures **2.5 ms**
against `Arrow.mean`'s **5.0 ms**, so the kernel exists, is correct, and is
slower. `Float16` and boolean inputs, which the old code accepted by widening to
Float64, still go through that cast (`stats_array`), so no dtype lost support.

**Acceptance:** `spec/prism/expr_kernels_spec.cr` gains the case/trim values,
null propagation, dtype, the dictionary path and the non-string error;
`spec/prism/aggregates_spec.cr` is new and pins the statistics contract that the
delegation had to preserve — ddof 0 and 1, nulls skipped, nil for too few values,
Int32/Float16/boolean/decimal inputs, a randomized comparison against a two-pass
reference, and the same numbers through `group_by`. Suite: 654 examples (659 with
the compile and example specs).

**Notes carried forward:**

- **Characterization tests are the red state for a refactor.** The new API gave
  a compile error to drive; a performance change cannot, so the statistics contract
  went in *before* the kernel and had to stay green through it. Both are in the
  same commit because the phase is one story — "stop hand-rolling what the
  dependency now ships" — and the measurement is what justifies the change.
- **A kernel that is slower is still worth measuring.** `mean` was on the list of
  things to delegate; the same-run measurement showed the hand-rolled `sum/count`
  is twice as fast, so it stayed. Delegating by name rather than by measurement
  would have made the library slower while looking tidier.
- **Widening stays at the edge.** The kernel dispatches numerics and decimals but
  not `Float16` or boolean, so those are cast first — which is what the old
  implementation did for *every* dtype. The dtype gate lives in one private
  `stats_array` rather than in each caller.

### Phase 39 — `fill_null(strategy:)` carries values (done)

`arrow-cr` `ca106f2` shipped `fill_null_forward`/`fill_null_backward` (C++ chunk
6) and Prism had no way to reach them. The API question was where the keyword
goes, and the answer is a **column verb**, not an expression: the value at row
*n* depends on the nearest valid row of the whole column, so the carry crosses
batch boundaries, while an `Expr` sees one chunk and must stay a value
(principle 5). An expression node would have needed execution state threaded
through `EvalContext` and every verb that builds one.

So the surface is:

- `Prism::FillStrategy` — `Forward`/`Backward`, accepting `:forward`/`:backward`
  through `FillStrategy.from`, which raises `ArgumentError` on anything else;
- `Series#fill_null(strategy:)` — wraps the chunks in an `Arrow::ChunkedArray`,
  calls the kernel, keeps one output chunk per input chunk;
- `DataFrame#fill_null(strategy:)` — per column, reusing the existing arrays for
  columns with no nulls and returning `self` when the frame has none;
- `LazyFrame#fill_null(strategy:)` — resolves the strategy at plan time and adds
  `Plan::FillNull`, whose `execute` delegates to the eager verb (the same
  no-drift rule every other node follows). Unlike `Select`/`WithColumn`, the
  optimizer refuses to push a limit below it: `:backward` reads rows past the
  window.

`Expr#fill_null` kept only the value form at the time, and the reason was in
[docs/polars-parity.md](../docs/polars-parity.md) so a Polars user found it.
Phase 68 added the expression form once the column-level machinery existed: it is
a `StrategyFill` node, consolidated like `shift`/`rank`, so the carry still
crosses chunk boundaries.

**The dtype gate.** The kernel registers numerics, temporals, booleans, the
binary/string families, `Null` and decimals; list, struct, map, union,
run-end-encoded and dictionary inputs raise `Not yet implemented`. Prism wraps
that `Arrow::ArrowError` in a `Prism::DtypeError` that adds the column name and
keeps the kernel's reason, and only for columns that actually hold a null — a
nested column with no holes costs nothing and does not fail. The "has a null"
test is `logical_null_count`, not `null_count`: a dictionary can decode to a null
through a code pointing at a null value, with no null bit in its keys, and
`null_count` reports 0 there. Deliberately *not* a Prism-side capability list: a
widened kernel starts working with no Prism change.

**Nullability is left alone,** unlike the value form. `fill_null(0)` drops the
flag because every null is gone; a strategy keeps a leading (`:forward`) or
trailing (`:backward`) null, and which one survives is data, not schema. Keeping
the input flag is what lets `Plan::FillNull#schema` answer without reading
anything, so lazy and eager report the same schema.

**Measured.** `make bench` now prints three fill rows on a copy of the fixture
with every fifth row nulled (the
[benchmarks page](../docs/benchmarks.md#fill-surface)): ≈248 ms forward and
233 ms backward for 4 columns against 61 ms for the value form, which fills three
of the four — ≈3x per column. The gap is the kernel's per-row
`{source, slot}` mapping plus one `MutableArrayData#try_extend` per slot.
Two restructurings were measured on a single 1e6-row `Int64` column (43 ms, against
8.5 ms for a naive Crystal loop) before deciding not to report it upstream: gather
indices + one `Arrow.take` came out at 54.5 ms, and coalescing contiguous runs
into one `try_extend` per run at 32.7 ms (1.6x). Neither reaches the hand loop —
the generic `MutableArrayData` path dominates — so the numbers are recorded
instead. A naive loop is *not* the alternative: it would materialize per row and
break §14.

**Acceptance:** `spec/prism/fill_strategy_spec.cr` pins both directions on the
edges, the carry across chunk boundaries (including an empty chunk between two
non-null ones), the dtype matrix (numeric, string, boolean, timestamp, decimal),
the `Null` dtype, a nested column with and without nulls, the list and
dictionary column errors, the untouched-frame fast path, unchanged dtypes and
nullability, lazy parity, `explain` showing `FillNull`, the projection that must
reach a Parquet scan through it, and the limit that must stay above a backward
fill. Suite: 679 examples.

**Notes carried forward:**

- **The zero-copy path is the reason this is a node.** A `WithColumn`-per-column
  spelling would have looked like the value form and silently filled per batch,
  resetting the carry at every batch boundary — the bug this phase exists to
  avoid. The chunked carry was probed directly (empty chunk between two filled
  ones) because that is exactly what `filter` produces when a batch empties.
- **Probing the build mode matters.** The first timing showed 668 ms and looked
  catastrophic; it was a debug build. The release number is 43 ms, which is a
  different decision entirely (record, don't file).

### Phase 40 — column-level expressions on a chunked frame (done)

The next item on the plan's own "thinnest oracle" list was the expression layer
under a *chunked* frame: every kernel wrapper had only ever been exercised on a
single batch. One screen of calls found the whole class broken.

**The bug.** `shift`, `diff` and `rank` were evaluated one chunk at a time, so
each batch restarted the window:

```text
                     single batch        two batches (before)
shift(1)   [10,20,30,40]  [nil,10,20,30]   [nil,10,nil,30]
shift(-1)                 [20,30,40,nil]   [20,nil,40,nil]
rank                      [1,2,3,4]        [1,2,1,2]
```

These are column-level: the value at row *n* depends on rows the chunk may not
hold. `Expr#column_level?` now says so — structurally, so a node is column-level
when any child is, which covers `diff` (`self - shift(1)`), `(col * 2).shift(1)`
and an alias without listing parents. `Shift` and `Rank` are the leaves that
return `true`.

The verbs that map over batches consolidate once when an expression is
column-level (`DataFrame#consolidated_for`): `select`, `with_column` and `filter`
(`remove` inherits it). `sort_by` and `group_by` already ran on `to_arrow`, and
`fill_null(strategy:)` is its own node. The output of such a verb is a single
batch — the same trade `sort_by` makes, and the price of a correct answer. Two
specs pin that a row-local expression still keeps its chunking, so this does not
quietly consolidate every pipeline.

**Two optimizer rewrites were also wrong**, and only reachable once
column-level expressions existed:

- **Filter pushdown** moved a filter below a `WithColumn`/`Select` that computes
  a column-level expression, so the computation saw only the surviving rows: a
  shift of a filtered column instead of the filtered shift. Both crossings now
  refuse (`push_down_filter`, `can_push_past_select?`).
- **Limit pushdown** did the same, which changes `rank` (a rank of the first *n*
  rows is not the first *n* rows of a whole-column rank) and a backward `shift`.
  `push_limit_into` now returns `nil` through a column-level `Select`/`WithColumn`.

A column-level conjunct also never becomes a Parquet `RowFilter`, because the
reader runs a predicate one row group at a time; it stays in the `Filter` node
above the scan, which consolidates.

**A third bug fell out of the same walk.** `push_down_filter` decided which
conjuncts were pushed with `pushable.includes?(conjunct)`. `Expr#==` builds a
comparison expression and `Array#includes?` only asks for truthiness — any
non-nil object is truthy — so *every* conjunct counted as pushed and the
un-pushable ones were silently dropped. The original code could not reach the
bug (every conjunct was pushable, so dropping the "rest" was correct), which is
exactly why it survived; `column_level?` made it reachable on day one. `rest` is
computed from canonical `key`s now, and the trap is in
[docs/coding-guidelines.md](../docs/coding-guidelines.md).

**Acceptance:** `spec/prism/column_level_spec.cr` compares each verb against the
single-batch answer (shift in both directions, `diff`, `rank` ascending and with
ties across the boundary, `with_column`, `filter`, `remove`, `sort_by`,
`group_by`), checks the structural rule, checks that a row-local expression still
keeps its chunks, that the lazy plan matches eager, that a shifted predicate
stays out of the Parquet scan while the row-local half is still pushed, that a
filter and a limit are not moved below a column-level node, and that an ordinary
filter still reaches the scan. Suite: 700 examples.

**Notes carried forward:**

- **The probe found what the specs could not.** Every existing shift/rank spec
  used a one-batch frame, so the wrong answer was never observed. The cheap
  invariant — *the same rows in two batches must answer like one batch* — is now
  pinned for this family, and it is the shape to reach for on any future
  row-dependent node.
- **Correctness first, then the optimizer.** The pushdown bugs were invisible
  until the evaluation bug was fixed: with per-chunk semantics the answers agreed
  by accident. When adding a node that reads more than its row, check every
  rewrite that moves work across it — filter, limit, predicate pushdown — not
  just the evaluator.

### Phase 41 — `rank` accepts decimals (done)

The `fab3c36` bump carried `arrow-cr` `c1c5db8`, which ranks the `Int128`/`I256`
storage. `can_rank?` had always claimed decimals while `rank` raised for the two
wide widths, so Phase 37 guarded the expression with `!dtype.decimal?` and filed
the inconsistency as `shard_issues/arrow-cr.done.5.md`. With the kernel fixed,
that guard was the only thing keeping `col("d").rank` from the Polars answer.

Dropping it is right, not just convenient: Polars ranks decimals by logical
value, and a rank orders **one** column, which has one scale — so ordering the
storage integers *is* ordering the values. That is also exactly what upstream
does (its `downcast_primitive_array!` branch is scale-blind by design), so no
Prism-side rescaling is involved.

**Acceptance:** `spec/prism/expr_kernels_spec.cr` ranks a `Decimal128(10, 2)`
column with a null, ascending and descending (nulls last, every row ranked, the
result never nullable), and checks that `Decimal32(9, 2)` and `Decimal256(40, 2)`
produce the same ranks — the three storage widths through the three dispatch
arms that previously disagreed with the guard. The rejection path keeps a dtype
`can_rank?` really does refuse (a null column), so the `DtypeError` stays pinned.
Suite: 702 examples.

**Notes carried forward:**

- **A workaround names its report.** The guard's comment pointed at the report
  (`shard_issues/arrow-cr.5.md` then, `arrow-cr.done.5.md` now), so when the
  upstream fix landed the exclusion was found from the source, not from memory.
  Anything that narrows a kernel's contract should carry the same breadcrumb.
- **A scale-blind order is a column-local property.** Ranking storage integers is
  sound because one column has one dtype; it would not be sound to rank values
  drawn from two decimal scales in one array, which nothing does.

### Phase 42 — `Series` verbs, and the arithmetic dtype table they share (done)

The plan's thinnest oracle was the `Series` surface: every verb had been added
through the frame or the expression, and the column type itself had no
arithmetic and no way to be ordered or windowed. One screen of calls against a
three-chunk series found the gap, and two bugs behind it:

- **`Timestamp - Timestamp` declared a `Timestamp`.** The kernel returns a
  `Duration`, so `df.with_column("elapsed", col("end") - col("start"))` died
  inside `RecordBatch` with `column types must match schema types`. The same
  was true of `Date32 - Date32`/`Date64 - Date64` (a duration), and
  `Timestamp + Duration` was refused by coercion even though the kernel
  implements it. The dtype rule was "unify both sides", which only describes
  operations whose result dtype is an operand's.
- **A millisecond duration materialized 1000x too small.** `date64 - date64` is
  the first column Prism could produce with that dtype, and
  `arrow-cr`'s `as_duration_with_data_type` scales it like microseconds —
  filed as [`shard_issues/arrow-cr.6.md`](../shard_issues/arrow-cr.6.md), with
  the unit scaling moved into `Prism::Values` (no `lib/` patch).

Both are answered by one table. `Prism::Coerce.arithmetic_plan(op, left, right)`
returns what each side must be cast to and what the kernel produces, covering
the numeric widening rule, the decimal Hive rules, and the temporal pairs
Arrow's kernels actually implement (§8.2). `Prism::Binary` declares
`plan.result` and casts each side to its own operand dtype, so the schema and the
array cannot disagree; `Prism::Series` calls the same function, so a column and
the expression over it cannot disagree either. A pair with no arithmetic meaning
is refused before any chunk is read, naming both dtypes — including `Utf8 + Utf8`,
which used to reach the kernel and raise an `Arrow::ArrowError` naming no column.

The verbs themselves: `+`, `-`, `*`, `/`, `%` against another series or a
literal, unary `-`; `sort(order:, nulls:)` through `Prism::SortEngine` (the same
strategy `sort_by` and `group_by` use, so nested and dictionary columns order
identically) collapsing to one chunk; and `slice(offset, length)`, `head(n)` and
`tail(n)` as chunk views. Series whose chunk boundaries differ are consolidated
for the operation rather than compared chunk-by-chunk by count, which also fixed
`Series#==` between two such series. `n_unique` on a series with no chunks
answers 0 instead of raising.

**Acceptance:** `spec/prism/series_verbs_spec.cr` covers arithmetic against a
series and a literal, dtype widening, decimals, chunk-aligned and misaligned
operands, empty series, unary minus on numeric/duration/refused columns, the
`DtypeError` and `ArgumentError` paths, the kernel's own divide-by-zero error,
`sort` in both directions and both null placements (compared against
`DataFrame#sort_by`), `slice`/`head`/`tail` across chunk boundaries and their
empty and out-of-range shapes, plus an oracle that runs seven dtype pairs through
both `Series` arithmetic and the equivalent expression and compares dtype and
values. `spec/prism/temporal_arithmetic_spec.cr` pins every row of the temporal
table and every refusal, and `spec/prism/values_spec.cr` pins the four duration
units materializing the same second.

**Notes carried forward:**

- **A dtype rule that names one target cannot describe arithmetic.** Comparisons
  unify; arithmetic can change the kind. Splitting "what each side becomes" from
  "what comes out" was what made the temporal half expressible, and it let both
  surfaces share the table instead of each growing its own special cases.
- **A new materializable dtype is a new Values case.** The millisecond duration
  had been in `Values` for phases, but nothing reachable produced one, so its
  unit bug never showed. Phase 36 and this phase both found value bugs by adding
  a producer of a dtype the suite could not previously reach.

### Phase 43 — `Series` statistical aggregates (done)

The plan's remaining aggregate gap was a surface one: `Expr` had `std`,
`variance` and `median`, and `Series` had only `sum`/`mean`/`min`/`max`, so a
consumer holding a column had to wrap it in a frame to ask the same questions.
The phase adds the three, and makes the expression path call them, so there is
one implementation instead of two.

- **`variance(ddof = 1)` / `std(ddof = 1)`** are `Arrow.variance`/`Arrow.stddev`
  over a `ChunkedArray` of the column's chunks: the kernel merges the per-chunk
  Welford moments (`Moments::Merge`), so a chunked column is never consolidated
  and a column with no chunks answers `nil` (a spec pins that — the
  `#to_arrow` route would raise for that shape). `ddof` defaults to 1, which is
  Polars' `Series.var`/`std`; the Arrow kernel itself defaults to 0, and
  `Aggregates` keeps its own default of 1 for the expression path.
- **`median`** is `Aggregates.median` — filter nulls, sort, average the middle
  pair — and therefore does consolidate one column, like `Series#unique` and
  `Expr#median`: a median is global and has no per-chunk merge.
- **Boolean and `Float16` columns** are widened to `Float64` per chunk (the same
  rule `Aggregates` already applied to the expression surface), so
  `col("flag").std` behaves as before and `series.std` agrees with it.
- `Agg#eval` now delegates `std`/`variance`/`median` to the `Series` methods
  (as it already did for `sum`/`mean`/`min`/`max`), so the two surfaces cannot
  drift.

**Acceptance:** `spec/prism/series_verbs_spec.cr` pins the sample and population
values with nulls, the `nil` cases (too few values, all-null, no chunks), chunk
merging against the consolidated answer, boolean widening, the median for odd,
even and chunked inputs, a parity oracle comparing each aggregate with the
`group_by` expression over the same rows, and the `DtypeError` naming a
non-numeric column. Suite: 745 examples.

**Notes carried forward:**

- **A surface that only reads a whole column still needs the ChunkedArray
  entry point.** `Arrow.variance` accepted `ChunkedArray` all along; the
  `Series` API was the only thing missing, so the phase cost one overload rather
  than a hand-written moment merge.
- **The `nil`-for-no-chunks case is the consolidation tripwire.** A spec that
  answers on a series with zero chunks cannot be going through `#to_arrow`
  (which raises for that shape), so it pins the zero-copy claim without a
  benchmark.

### Phase 44 — typed frames: the verbs, and the names they cannot have (done)

The plan's last named thin oracle was the typed-frame surface. The probe ran a
fourteen-dtype schema (every integer width, both floats, boolean, string, binary,
timestamp) through `rows`/`row`/`each_row` and compared each nominal row's `to_h`
with `DataFrame#rows`: **the materialization was already exact** for every
declared type, multi-chunk included, and `S::Row.from_hash` round-tripped. The
gaps were in the verb surface and in the macro's parameter list.

**The verbs.** A typed frame exposed `filter`, `select`, `sort_by`, `top_n`,
`head`, `limit`, `slice` and `with_column`, so anything else meant dropping to
`typed.frame`. Phase 44 splits the frame verbs by what they do to the schema:

- **Schema-preserving, stay typed:** `tail`, `remove` (expr, mask, block),
  `distinct` (all columns or a subset), `drop_nulls` (all or a subset), and the
  three `fill_null` shapes (value, per-column hash, `strategy:`). Each builds the
  result from the contained frame and re-wraps it, exactly as `head` did.
- **Schema-changing, return a plain type:** `select` by name, `drop`, `rename`
  (pair and from/to), `cast` (one dtype and the hash form), `with_columns` (named
  and hash), `group_by`, and `join`. The declaration stops describing the columns,
  so claiming otherwise would let a per-field accessor read a column the schema
  no longer promises; `from_dataframe` is the way back in. A second typed frame
  passed to `join` has to be `other.frame`.

**The macro parameter was the third bug class.** `define_schema`'s first
parameter was named `schema`, chosen in Phase 8 to dodge a field named `name`
(C8) — which moved the collision to any field named `schema`:
`Prism.define_schema S, schema: String` was swallowed by the parameter list and
failed with `undefined constant S`, pointing at the call rather than the field.
The parameter is now `__schema`, and the generated frame's **zero-argument**
methods are declared reserved: `frame`, `fields`, `schema`, `row_count`,
`columns`, `rows`, `to_arrow`, `lazy`, `to_s`, `distinct`, `drop_nulls`. A field
using one of those names is a `{% raise %}` naming the field and the list,
instead of Crystal's override error pointing at the macro expansion. Names that
only collide with verbs taking arguments (`head: Int64`, `filter: Bool`) remain
usable, because those are overloads, not overrides.

**Acceptance:** `spec/prism/typed_spec.cr` gains a "verb parity with DataFrame"
block: `tail`, `distinct`, `drop_nulls`, `remove` (block and mask) and the
`fill_null` forms keep the nominal type and equal the frame result; `drop`,
`rename`, `cast`, `with_columns`, `select` by name, `group_by` and `join` return
plain types equal to the frame's answer. The compile-fail block gains a second
spec (under `PRISM_COMPILE_SPECS=1`) asserting that a reserved field name fails
with a message containing `reserved` and the field. Suite: 749 examples
(751 with the compile specs).

**Notes carried forward:**

- **A macro parameter name is part of the public schema.** Renaming `name` to
  `schema` in Phase 8 just moved which column could not be declared. The
  underscore-prefixed parameter and the explicit reserved list remove the whole
  class instead of picking the next least-likely word.
- **Reserve only what overrides.** A field whose accessor has a different arity
  than a verb is an overload and works, so the reserved list is the zero-argument
  methods — not every verb name. Listing `head` or `filter` would have banned
  perfectly usable column names.

### Phase 45 — `group_by` declares the nullability it can prove (done)

The queued §17 item: a grouped frame built every key and aggregate field as
nullable, so a key that cannot be null and a `count` that can never be null both
claimed they could. A nullable field may hold no nulls (safe), but the claim is
observable — a Parquet schema, and `Prism.concat`, which compares the flag and
refused a grouped frame next to a non-null one.

- **The key rule** is the source's: `key.nullable?(source_schema)`, except under
  `null_keys: :drop`, which removes the rows a null key would group, so the key
  is non-null regardless.
- **The aggregate rule** is `Agg#nullable?`: `count`, `count_all` and `n_unique`
  never null; `sum`, `mean`, `min`, `max`, `median`, `first` and `last` follow
  their operand (a group always has at least one row, so a non-null operand has
  a value, a mean and a median); `std`/`variance` stay nullable, because one
  value in a group is not a sample of two.
- `GroupBy#result_schema` takes the source schema and asks both rules. The lazy
  `Plan::GroupBy` builds its schema by running the eager verb on a zero-row
  frame, so the plan inherits the same answer without a second rule — and
  `RecordBatch` remains the auditor: if an aggregate ever produced a null under
  a non-null field, construction would raise.

**The multi-batch probe.** The oracle this phase was meant to start from ran too:
three batches against one, for `distinct` (plain and by key), `drop_nulls`,
`sort_by` (one key, two keys, nulls first), `top_n`, `group_by` (default,
`:drop`, `maintain_order: false`) and `join` (`:inner`, `:semi`, `:anti`, with
nulls). Every row matched; the only difference is chunking, and that is the
contract: the element-wise verbs keep the frame's chunks, the row-reshaping ones
consolidate. `spec/prism/multi_batch_spec.cr` pins both halves, plus the
zero-batch shapes, so a future change to `#to_arrow` or a per-chunk shortcut in
one of those verbs fails a spec instead of a downstream query.

**Acceptance:** `spec/prism/nullability_spec.cr` replaces the "aggregates included"
conservative spec with the per-aggregate table, checks the grouped schema field
by field (and that the lazy `collect` matches it), checks a nullable key with and
without `null_keys: :drop`, and `concat`s the grouped frame with a hand-built
non-null frame of the same schema — the consumer case that motivated the item.
Suite: 754 examples.

**Notes carried forward:**

- **A conservative flag is a promise to downstream code.** "Nullable but holds no
  nulls" is sound for a reader and hostile to a writer: Parquet records it, and
  `concat` enforces it. Prove what the expression rule already proves.
- **A group is never empty.** That one fact is why the value aggregates follow
  their operand instead of defaulting to nullable; the sample statistics are the
  only aggregates whose answer can be missing for a non-null group.

### Phase 46 — the lazy surface finishes its parity, and the scan oracle (done)

The probe for this phase was a **Parquet file with three row groups** — the only
source that really streams — read through the options (`limit`, `offset`,
`predicate`, `columns`) and through lazy pipelines (`head`, `slice`, `filter`,
`sort + head`, `sort + slice`, `group_by + head`, `distinct + head`). Every row
matched the eager answer, and `explain` showed the pushdowns reaching the scan
with the reader applying predicate-then-window across row groups. A clean probe
is still an artifact: `spec/prism/scan_spec.cr` pins the matrix, so a change to
a pushdown or to the reader wiring fails a spec.

The gap the walk did expose was on `LazyFrame`: the eager surface had `top_n` and
`with_row_index` and the lazy one had neither (the Phase 34 parity table never
listed them).

- **`LazyFrame#top_n`** is the lazy spelling of `sort_by(...).head(count)` — no
  new execution path. The optimizer pins the window to the sort, so only the
  prefix that can land in it is ordered, exactly as the eager verb's bounded
  sort does.
- **`LazyFrame#with_row_index`** needed a plan node (`Plan::WithRowIndex`). A row's
  number depends on the rows before it, so no per-batch expression can produce
  it. The node delegates to the eager verb (so chunk numbering is continuous),
  declares the index as `uint32` and non-null, and rejects a duplicate name or a
  negative offset when the plan is built.
- **The optimizer placement contract:** projection pruning passes
  `required - index name` to the input (the index is produced here), and no
  filter or window moves across the node — numbering after a filter renumbers the
  survivors, and a window with an offset would renumber from zero. The other
  passes rebuild it generically.

**A pre-existing bug fell out of the node's own spec.** Projection pruning could
hand a scan an **empty** projection when the only required column was computed
above it: `scan.with_column("x", lit(1)).select("x")` and the new
`scan.with_row_index.select("index")` both died with "select needs at least one
column" from `read_parquet`. An empty projection is not "read nothing" — the scan
still has to carry the row count — so the rule keeps the first column in the read
set, and `read_parquet(columns: [])` now raises a clear `ArgumentError` instead
of the incidental error from the projection code.

**Acceptance:** `spec/prism/row_index_spec.cr` covers continuous numbering across
chunks, offset, the declared schema (first, `uint32`, non-null), duplicate and
negative errors, a filter and a slice that must not cross the node, and a scan
numbered like a frame (with pruning under a filter). The parity table gains four
rows (`top_n` desc/asc/two keys, `with_row_index` default and named/offset);
`spec/prism/lazy_spec.cr` pins the computed-column projection on a scan; and
`spec/prism/io/parquet_spec.cr` pins the empty column list. Suite: 770 examples.

**Notes carried forward:**

- **A positional column is a node, not an expression.** Everything else in the
  expression layer is row-local; a row number is not, and the place to say so is
  the plan.
- **"Read no columns" is not free.** A scan's projection carries two things, the
  columns and the row count, and only the columns can be empty.

### Phase 47 — lazy one-call aggregates, over one shared rule (done)

The plan's next oracle was the `group_by` one-call matrix. The probe ran every
aggregate (`sum`, `mean`, `min`, `max`, `median`, `std`, `var`, `n_unique`,
`count`, and the row `count`) in both the named and the default form, against its
expression spelling, on a three-batch frame with a null in every column. The
eager side matched on schema, dtype, nullability and rows everywhere — Phase 45's
nullability rule included. The gaps were elsewhere:

- **`LazyGroupBy` had no one-call aggregate at all.** `aggregate`/`agg` existed;
  `lf.group_by("k").sum("v")` did not. The red spec failed to compile.
- **The row `count` counted from the key's output name.** With an aliased key —
  `group_by(col("k").alias("key")).count` — the count expression was built from
  `"key"`, which is not a column, so it raised `ColumnNotFound`. A computed key
  needed an alias for a different reason (selection), so only the alias form hit
  it.

**One rule, two surfaces.** `Prism::OneCall` now owns the naming rule (the output
keeps the input column's name), the eligibility rule (numeric for
`sum`/`mean`/`median`/`std`/`var`, numeric/boolean/string for `min`/`max`,
everything for `n_unique`/`count`), the key exclusion and every error
(`ColumnNotFound`, `DuplicateColumn`, `DtypeError` when nothing is eligible).
`GroupBy#one_call` and `LazyGroupBy#one_call` both call it; the row count comes
from `OneCall.row_count`, which counts from the plain column a key reads
(digging through an alias) or the first column — never from an alias name.

**Acceptance:** `spec/prism/group_one_call_spec.cr` compares every aggregate in
both forms with its expression spelling, pins the aliased-key row count
(`[3, 2, 1]` for the three groups of the sample frame), runs the same matrix
lazily against the eager answers, and checks that the lazy surface raises the
same `DuplicateColumn`/`ColumnNotFound`/`DtypeError` before the plan runs. Suite:
774 examples.

**Notes carried forward:**

- **A probe that finds the eager side clean still finds something.** Here it was
  a whole missing surface plus a key-name bug the eager tests could not see,
  because every existing count test used a plain key.
- **A shared rule is also a shared error.** Both surfaces now raise from the same
  function, so a lazy caller gets `ColumnNotFound` at plan time rather than a
  surprise at `collect`.

### Phase 48 — join coalescing names the right key column (done)

The probe was the join option matrix: every `how`, `on` against
`left_on`/`right_on`, one and several keys, a custom `suffix`, `coalesce` both
ways and `nulls_equal`, with nulls on both sides. Everything matched except
**coalescing with differently named keys**:

```text
left.join(right, left_on: "id", right_on: "rid")   # coalesce defaults to true
# before: ["id", "lv", "dup", "rid", "rv"]      <- the right key survived
# after:  ["id", "lv", "dup", "rv"]             <- Polars' one key column
```

The rule was `coalesce && left_keys.includes?(field.name)` — it asked whether
the right column's name was a **left** key name. That is only true when both
sides call the key the same thing, so `left_on`/`right_on` with different names
kept the right key column. Worse, a right **payload** column that shared a name
with a left key was dropped instead of suffixed, losing data (it is not the join
key at all). The rule is now `coalesce && right_keys.includes?(field.name)`:
coalescing drops the right *key*, and a name collision with a left key is a
payload that takes the suffix. `coalesce: false` still keeps both key columns,
and a full join without `coalesce: true` still keeps them apart — and a
right-only key still lands in the left key column under `full, coalesce: true`.

The matrix is pinned as an oracle: `spec/prism/join_spec.cr` now runs eleven
option combinations with both sides chunked and untested alternatives — every
case compares schema and rows against the unchunked join, so a change to the
gather or to `compose` cannot make the answer depend on chunk boundaries.

**Acceptance:** the differently named-key spec now asserts the coalesced schema
(and the `coalesce: false` variant), a full join on differently named keys
coalesces the right-only key into the left column, a right payload sharing a left
key's name keeps its data under `id_right`, a multi-key join drops every right
key, and the lazy plan produces the same schema and rows as the eager join.
Suite: 779 examples.

**Notes carried forward:**

- **A "same name" check is not a "same key" check.** The two keys can be the same
  logical column under different names, which is exactly what `right_on:`
  exists for; every place that maps right columns back to left ones has to use
  the key *pair*, not the name.
- **Coalescing is a schema operation, not a value one.** The right key is
  dropped and its values are only needed to fill the left key on the outer
  side; treating the name as the identity both kept the column and, in the
  payload case, deleted a column that was never a key.

### Phase 49 — the IO option matrix, and three losses it found (done)

The probe walked every option the readers and writers expose: the Parquet
`compression` × level, `row_group_size`, `statistics: false`, the reader's
`batch_size`; the CSV `header`, `delimiter`, `infer_rows` (0, partial, whole),
`batch_size`, quoted newlines, CRLF; and IPC file vs stream. All of it
round-trips. Three things did not:

- **A frame with no batches wrote an empty CSV.** `write_csv` emitted the header
  with its first batch, so a header-only file (`read_csv` of `"a,b
"`), a slice
  past the end or `filter(lit(false))` came back as a zero-column file — the
  header and every column gone. Parquet and IPC kept the schema; CSV now writes
  a zero-row batch to emit the header.
- **A UTF-8 byte-order mark became part of the first column's name.** Arrow's
  decoder keeps it as text, so `"﻿a"` was not reachable as `a`. `read_csv`
  strips a leading BOM before inference and parsing.
- **`batch_size: 0` (or negative) read zero rows silently** on all three readers.
  It is now an `ArgumentError` naming the option, like `infer_rows` already was.

And one ordering bug the matrix's own error test found: **`write_parquet(path,
...)` truncated the file before validating its options**, so an invalid
`compression` left a zero-byte file behind. The options are resolved first now,
which is the rule the CSV writer already followed.

The one CSV loss the matrix confirmed is inherent: an empty cell is null, so a
real empty string does not survive a round trip (Polars draws the same line). It
is pinned in `spec/prism/io/options_spec.cr` and stated in `read_csv`/`write_csv`
and the Polars page instead of being fixed.

**Acceptance:** `spec/prism/io/options_spec.cr` covers the matrix above, the
no-batch header, the BOM, the empty-string rule, the `batch_size` and
compression errors, and a no-batch IPC frame. The round-trip oracle's wording
drops "exactly" for CSV, because the empty-string rule is a documented property
of the format rather than a bug the oracle should claim away. Suite: 795
examples.

**Notes carried forward:**

- **A writer that emits the schema with the first row loses it when there is no
  row.** Any format whose header is written lazily needs the empty case
  exercised; Parquet and IPC were already safe because their writers take the
  schema up front.
- **A probe that starts at the options ends at the errors.** The truncating write
  was found by the test that checked an invalid compression, not by the happy
  path — the options matrix and the error matrix are the same walk.

### Phase 50 — join keys widen losslessly, and the key dtype matrix (done)

The probe joined two frames on each dtype in turn: every integer width, both
floats, boolean, the three string and binary layouts, date/timestamp/duration,
all interval units, all four decimal widths, a dictionary, a list and a
fixed-size list. **Every one of them joined correctly** — `RowKeys` was already
the whole story — so the matrix became an oracle rather than a fix
(`spec/prism/join_spec.cr`, "join key dtypes").

The gap was next to it: **two keys of different dtypes raised**, so
`Int32.join(Int64)` failed where Polars upcasts both to a lossless supertype
(`get_numeric_upcast_supertype_lossless`). The fix matches in a lossless common
dtype:

- integers widen to the wider width (signed with signed, unsigned with unsigned,
  a small unsigned into a signed that holds it); floats widen to the wider float;
- everything else (integer against float, `UInt64` against a signed width, a
  string against a non-string) still raises `Prism::DtypeError` with the advice
  to cast, which is the line Polars draws too;
- the output keeps the **left** key's dtype, as Polars does for non-full joins.
  A *coalesced* `right`/`full` join writes the key into the left column, so it
  requires the right key to fit that dtype and otherwise refuses with a message
  naming both dtypes — Prism will not wrap or null a key to make it fit. With
  `coalesce: false` the two key columns stay separate, so any lossless pair is
  allowed.

**Acceptance:** the dtype matrix (26 keys) compares each join against hand-built
rows and checks a left join's null fill; the widening specs cover both
directions, unsigned and float widths, a left/semi/anti join, the coalesced
`right`/`full` refusal, the `coalesce: false` escape, the lossy and unrelated
refusals, and lazy/eager parity. Suite: 802 examples.

**Notes carried forward:**

- **A key comparison is numeric even when the dtypes are not.** Joining `Int32`
  to `Int64` is the same question arithmetic already answers (`Coerce.unify`);
  refusing it was a leftover from the identical-dtype check, not a decision.
- **An output dtype is a promise about the next operation.** Keeping the left
  key's dtype means a coalesced outer join must prove the right key fits it;
  widening the output instead would silently change the caller's schema.

### Phase 51 — the display matrix, and a cell that could break the grid (done)

The probe rendered frames at every limit: `max_rows` 1/2/3/exact/more,
`max_cols` 1/2/3/4, `max_string` 4/6/30 and exact-length strings, wide and
combining characters, empty and null cells, nested lists/structs, and the
degenerate 0-row and 0-column shapes. Four things did not hold:

- **A cell could break the grid.** A string containing a newline split its row
  across lines (every other column misaligned under the halves), a carriage
  return reset the line, a tab shifted the columns, and an escape sequence
  reached the terminal. Prism's own CSV reader produces such values from quoted
  fields, so this was reachable from a normal pipeline. Cells (and column
  names) now escape control characters (`\n`, `\t`, `\r`, `\u{1b}`), and the
  widths are computed on the escaped text.
- **A frame with no columns printed two blank lines** under the shape. It now
  renders as the shape alone.
- **Nested containers ignored `max_string`.** A twelve-element list rendered in
  full, so the "30 characters per cell" promise only covered strings. A
  container is truncated like a string now, empty and null cells unaffected.
- **An odd limit gave its extra slot to the tail**, so `max_rows: 1` showed the
  *last* row and nothing from the head. The extra slot goes to the head; even
  limits are unchanged.

The module doc also claimed `ljust` "measures bytes" — it pads by characters,
which is why wide (CJK) characters drift by terminal column. The docs now say
so, and that the ASCII layout is a deliberate limit rather than a bug.

**Acceptance:** `spec/prism/display_spec.cr` gains a display matrix: escaped
newline/tab/CR/escape cells with a constant `|` position across rows, an escaped
column name, the 0-column shape-only render, a truncated container (with `[]`
and `null` untouched), the head-biased odd limit for rows and columns, and the
even split it must preserve. Suite: 808 examples.

**Notes carried forward:**

- **A text table's content is untrusted input.** The escaping belongs where the
  cell text is produced, not in a later pass, because the width calculation has
  to see the same string the terminal will.
- **A cell limit is a width promise for every cell kind.** Documenting
  `max_string` as "per string cell" was true and still wrong: a container cell
  could be arbitrarily wide. The limit now applies to whatever the cell
  materializes to.

### Phase 52 — an interactive table from `bubbles` (done)

The owner pointed at `dsisnero/bubbles`, which ships a table widget; it was
already a development dependency for `examples/viewer.cr`, which built the model
by hand. The probe rendered the widget directly and found two things that made an
adapter worthwhile:

- **A zero viewport width renders the header and nothing else.** The example
  never set a width, so the "interactive viewer" showed column titles and no
  rows. The adapter sizes the viewport from the cells.
- **The widget pads and truncates by terminal display width** (`lipgloss`/
  `Ansi`), where the text renderers count characters. A wide cell therefore lines
  up in the widget, but only if the column width is measured the same way.

`require "prism/bubbles"` now adds `Prism::BubblesTable.build(frame, ...)` and
`DataFrame#to_bubbles_table`, opt-in exactly like `prism/lipgloss` (nothing in
`require "prism"` or `to_s` touches the dependency). It builds the model from
`Display.grid`, so the widget shows what `to_s` shows — escaped control
characters, `null`, `max_string` truncation, the `max_cols` window with its
ellipsis column — while keeping **every** row (the viewport scrolls, so a
head/tail window would hide reachable data). Column widths use
`Ansi.string_width`, the viewport width defaults to the cells plus the widget's
cell padding, and `height:`, `width:`, `dtypes:` and `focus:` pass through.
`examples/viewer.cr` is now a three-line use of it instead of hand-rolled rows,
columns and a `cell` formatter.

**Acceptance:** `spec/prism/bubbles_table_spec.cr` pins the column titles and
display widths (a six-column-wide `日本語` cell), the viewport size (so rows
render at all), every row present for a 30-row frame, the cell formatting and
escaping shared with `to_s`, `max_string`, `dtypes: true`, the `max_cols`
window, `focus: false`, an empty frame, and the `DataFrame` method. Suite: 819
examples.

**Notes carried forward:**

- **A widget is a consumer of the grid, not a second renderer.** Everything that
  decides what a cell says stays in `Display`; the adapter only measures and
  lays out, which is why the escaping and truncation fixes apply to it for free.
- **Width has two meanings.** Character count is what a text table can do;
  terminal columns are what a styled widget must do. Both measure, neither
  converts, and the docs say which is which.

### Phase 53 — `cast(overflowing: true)` (done)

The last queued cast mode, unblocked by `arrow-cr` `4cea6a1`'s
`Arrow.cast_overflowing`. Polars' `CastOptions::Overflowing` (`wrap_numerical`)
is not "the opposite of strict" — it is a second, independent flag: numeric
overflow **wraps** (integers, two's complement) or truncates and saturates
(floats) instead of failing, while every non-numeric conversion still follows
`strict`. The phase keeps that split:

- `overflowable?(from, to)` is true for the pairs the kernel covers — primitive
  numeric widths, differing dtypes. Decimals are excluded (the kernel refuses
  them, and `arrow-cr` records decimal-to-integer wrapping as a follow-up), so a
  decimal pair follows `strict`.
- All four surfaces take `overflowing:`: `Expr#cast`, `Series#cast`,
  `DataFrame#cast` (both forms) and `LazyFrame#cast` (both forms), plus the typed
  frame pass-through. A numeric pair goes to `Arrow.cast_overflowing`; anything
  else goes to the existing strict/non-strict path.
- **Nullability tightens for a wrapping pair.** A wrap has no failure mode, so it
  invents no nulls: `Cast#nullable?` reports the operand's flag for an
  overflowable pair even under `strict: false` (where the nulling mode would
  otherwise widen the field), and a non-overflowable pair keeps the old rule.
- The node identity carries the flag (`cast(...,overflowing)`), so CSE cannot
  merge a wrapping cast with a strict or a nulling one.

**Acceptance:** `spec/prism/cast_strict_spec.cr` gains the overflow matrix —
`Int64 300 -> Int8 44`, `-1 -> UInt64::MAX`, `Float64 -> Float32` (rounding),
`Float64 -> UInt8` (truncation, saturation, NaN -> 0), the null/flag cases, a
string pair still raising under strict and nulling under `strict: false`, the
expression and the plan agreeing with the eager verb, `Series`, both lazy forms,
the three-way CSE identity, and the `strict: false` + numeric nullability
tightening. The typed-frame view passes both modes through. Suite: 830 examples.

**Notes carried forward:**

- **`overflowing` is not a third strictness.** Modeling it as one of three modes
  would have lost the combination Polars allows (`strict: false` +
  `wrap_numerical`), where numbers wrap and parse failures null. The flags stay
  independent; only the nullability rule reads both.
- **A kernel's scope is a fallback policy.** Given a numeric-only kernel, the
  right answer for the other pairs is not an error but the existing rule, which
  is why `overflowable?` exists rather than a rescue around the call.

### Phase 54 — the styled renderer under the matrix (done)

The last display surface without a matrix. The probe rendered `to_styled` under
every border (`normal`, `rounded`, `thick`, `double`, `hidden`, `block`), a wide
(CJK) cell, an escaped control-character cell, `max_string`, `max_rows` at an odd
limit, `max_cols`, a header-only frame, a no-column frame, and the >16-column
path. Everything held — the box aligns by terminal width (lipgloss measures
display width, so the `日本語` cell and its padding agree), the control character
arrives escaped from the shared grid, the odd window gives its extra row to the
head, and seventeen headers fall back to a labelled first data row — except one
inconsistency: **a frame with no columns drew a 2×2 empty box** under the shape
line, where the plain renderer (since Phase 51) prints the shape alone.

`Styled.render` now returns the shape line early when the grid has no headers,
and the matrix is pinned as specs: one display width per box line for each
border, the CJK alignment, the escaped cell, the shared window/truncation, the
16-vs-17 header fallback (a real header row carries the separator, the labelled
one does not), the header-only frame and the no-column shape.

**Acceptance:** `spec/prism/styled_spec.cr` grows a display matrix with those
seven cases; the suite is 837 examples.

**Notes carried forward:**

- **The second renderer inherits the first one's fixes only where they share the
  grid.** Escaping, truncation and the window split came for free; the *count of
  lines* did not, because the box and the shape line are drawn separately. A
  matrix per renderer is the cost of having two.
- **An empty table is not an empty frame.** A header-only frame is a box with two
  rows, which is right; a no-column frame has nothing to draw, which is a
  different question and now gets a different answer.

### Phase 55 — the error-context matrix (done)

Principle 6 ("fail with context") was prose. The probe called every public
failure path and read the message: missing columns across the eager and lazy
verbs, duplicate names, dtype mismatches, schema mismatches, invalid
aggregations, missing aliases, unsupported writes, masks with the wrong length
and typed-frame mismatches. Most were already good (a `ColumnNotFound` lists the
available columns; a lossy cast names the column, the count and a sample). Seven
were not:

- **`filter(expr)` with a non-boolean predicate** reported
  `expected a boolean expression, got Int64` — no column, on both the eager verb
  and (at `collect`) the lazy one. Both now validate the predicate when they see
  it, naming it: `filter expects a boolean predicate; column "v" is Int64`.
- **`if_else`'s condition** said only `got Int64`; it names the condition now.
- **Lazy `select` and `group_by(...).aggregate`** deferred a missing column to
  `collect`. Both infer their output fields at plan time now, which matches the
  plan-time checks `drop`/`rename`/`cast`/`fill_null` already had.
- **`Series#is_in` with a set that does not unify** reported both dtypes but not
  the series; the membership error is now prefixed with the series name.
- **`remove(mask)` with the wrong length** named the internal `mask_removed`
  copy; it names the caller's mask.
- **A grouped aggregate on the wrong dtype** said `"aggregate" is Utf8`: the
  internal `Series` was literally named "aggregate". It is named after the
  operand now, so `sum requires a numeric column; "s" is Utf8`.

Two helpers keep the two message shapes consistent: `Expr#error_subject`
(`column "v"`, or the canonical key for a computed expression) and
`Expr#error_name` (the bare name, for a message that already says "column"). The
cast and kernel nodes that had private copies use them too.

**Acceptance:** `spec/prism/error_context_spec.cr` is the matrix — sixteen
missing-column actions, four duplicate/reserved-name cases, the dtype cases
above plus the series ones, both mask lengths, the aggregation, schema and
writer errors, and a typed-field mismatch — each asserting the offending name is
in the message. Suite: 844 examples.

**Notes carried forward:**

- **A per-batch helper cannot name the expression.** `Datums.boolean_array` sees
  a dtype; the verb that took the expression is the only place that can say
  "column v". The fix belongs at the entry point, and the helper stays a
  backstop.
- **An internal wrapper inherits nothing.** Two of the seven came from a copy
  being given a synthetic name (`aggregate`, `mask_removed`); when a verb wraps
  a value it must carry the original's name into the error.

### Phase 56 — the `concat`/`hstack` matrix (done)

The probe stacked frames every way the two verbs allow: chunked and whole,
zero-row seeds of the other nullability, all-empty lists, column-less frames,
reordered and extra columns, dtype mismatches, mismatched row counts and
duplicate names, plus `hstack` with two zero-row sides and a nullable right side.
Everything held — a zero-row seed borrows the schema of the frame with rows, a
row-carrying frame must match the nullability it joins (naming the column and the
difference), chunked inputs collapse to one batch, and every diagnostic names the
column and the offending frame — except one crash:

```text
hstack(column_less, column_less)
# before: Arrow::ArrowError: must either specify a row count or at least one column
# after:  the empty frame (no columns, no rows)
```

`hstack` built `Arrow::RecordBatch.try_new` with an empty schema, which Arrow
cannot express: a batch needs a column or an explicit row count, and a frame has
neither. It now returns the empty frame for that shape, like `concat` already
did.

**Acceptance:** `spec/prism/combine_spec.cr` is the matrix — the collapse to one
batch, both zero-row-seed directions, the all-empty schema rule, the nullability
mismatch in both directions, the reordered/extra/dtype diagnostics, the
column-less pair, the empty-list error, and for `hstack`: per-side nullability,
chunk collapse, the column-less pair and a column-less-plus-zero-row pair,
zero-row frames, and the row-count/duplicate errors. Suite: 856 examples.

**Notes carried forward:**

- **A shape Arrow cannot express is a Prism shape.** A frame may have no columns
  and a batch may not; the boundary has to translate, not forward. `concat`,
  `to_arrow` and `write_*` already did; `hstack` was the one place that forgot.
- **The seed rule is about information, not emptiness.** A zero-row frame carries
  no values, so its nullability cannot break the column it joins; a one-row frame
  can, which is why the check moves with the row count rather than the schema.

### Phase 57 — the `fill_null` matrix (done)

The probe asked all three forms the same questions: the value form across
integer, float, string, boolean, decimal and dictionary columns; the per-column
hash form with a fitting and an unfitting value; and `strategy:` forward and
backward across a chunk boundary, plus the dtypes the kernel refuses. The forms
agreed with their documented rules — a value fills only the columns whose family
it fits and leaves the others' data and flags alone, a decimal takes an integer
replacement, the hash form is strict and names the column, the strategy carries
across chunks and keeps every flag because the column's edges survive — except
one:

```text
df.fill_null(nil)   # a no-op that changed no value...
# before: every column became nullable
# after:  every column keeps its flag
```

`FillNull#nullable?` asked whether the *replacement* could be null, so filling
with `nil` widened a solid column while changing nothing. The rule is now
two-sided: a non-null operand never reads the replacement, so the result is
non-null; a nullable operand takes the replacement's flag. That also tightens
the ordinary case where a non-null column is filled from a nullable expression.

**Acceptance:** `spec/prism/fill_null_spec.cr` is the matrix — the value form's
per-column flags and values, the float form, the hash form and its two errors,
the strategy's cross-chunk carry and unchanged flags, chunked-vs-whole equality,
the strategy refusal for a dictionary column, the no-op null fill on solid and
holey operands (frame and expression), zero-row and zero-batch frames, and the
`Series` forms. Suite: 865 examples.

**Notes carried forward:**

- **"Nullable in" does not mean "nullable out".** The old rule was a good
  approximation and wrong in both directions: it widened a no-op, and it missed
  that a solid operand never consults its replacement. Nullability follows the
  data flow, per operand.
- **A no-op verb must be a no-op in the schema too.** Filling nulls with null
  reads as a harmless call; widening the schema turns it into a `concat` failure
  three steps later.

### Phase 58 — the CSV inference matrix (done)

The inference rules are `arrow-cr`'s (arrow-rs' regex classifier), so the probe
walked the shapes a reader meets and recorded what each becomes: leading zeros
and `-0` as integers, an `Int64` overflow as text (not an approximate float),
`1e5`/`.5`/`NaN`/`inf` as floats, case-insensitive booleans, integers widening to
float in a mixed column, anything with text staying text, whitespace and
underscores significant, all-empty windows as text, and dates/timestamps
inferred. Two differences from Polars' parse-based classifier came out, and one
was a read failure:

- **`+2` is text.** arrow-rs' integer pattern is `^-?(\d+)$`, so a leading plus
  keeps the whole column as strings even though the parser would accept it.
  Polars parses and would call it an integer. Faithful to the dependency, so it
  is documented rather than worked around.
- **A date-shaped value that cannot parse failed the read.** `2024-13-45` matches
  the date *shape*, so the window inferred `Date32` and the reader then rejected
  the value — a file Polars would read as text. Inference now validates the
  window for a temporal dtype and falls back to `Utf8` when any value in it fails
  to parse, which is Polars' rule and the same value-preserving fallback the
  `Null` case already follows. An explicit `schema:` still raises, because there
  the dtype is the caller's contract.

**Acceptance:** `spec/prism/io/csv_inference_spec.cr` pins every shape above,
the mixed-column rules, the date and timestamp promotion (including a date and
timestamp in one column), the two fallbacks, the all-empty window, and the
supplied-schema path that still raises. Suite: 871 examples.

**Notes carried forward:**

- **Shape classification needs a parse check to be safe.** A regex can identify
  the *form* of a value; only parsing tells you it is a value. The inference
  layer now does both for the one family it shape-classifies.
- **Matching the dependency is not the same as matching Polars.** `+2` is
  arrow-rs' answer and Polars' opposite; the plan records it so the next reader
  does not mistake it for a port bug.

### Phase 59 — the `Series` comparison matrix (done)

The probe compared series pairs across dtypes (numeric widths, floats, the string
layouts, decimals at different scales, dictionaries, nested values), literals on
both sides of the operand's range, nulls, NaN and signed zero, chunk
misalignment and length mismatches. Three real gaps came out, all of them places
where the `Series` surface did not do what the expression surface does:

- **A pair of different dtypes raised.** `df["i32"] == df["i64"]` said "cannot
  compare dtype Int32 with Int64" while `col("i32") == col("i64")` compared in
  `Int64`. `Series#compare` now unifies through `Coerce.combine_dtype`, the same
  function `Binary#dtype` uses, so `Int32`/`Int64`, `Int64`/`Float64`,
  `Utf8`/`LargeUtf8` and decimals at different scales all compare; a pair with no
  lossless common dtype still raises, named after the series.
- **An out-of-range integer literal nulled every row.** `int32_series > 9e9`
  adopted `Int32` from the column and let the cast null the literal, answering
  `[nil, nil]`; the expression path folds the same comparison to a constant
  (`[false, false]`). The series now folds too, with the same table
  (`Coerce.integer_range` is shared) and nulls preserved where the operand has
  holes.
- **A nested comparison surfaced an Arrow error.** `list_series == list_series`
  raised `Nested comparison: List(Int64) == List(Int64)` from inside the kernel.
  Both surfaces now refuse it at dtype time with `Prism::DtypeError` naming the
  column, because arrow-cr has no nested comparison kernel.

The matrix also confirmed two things that are contracts rather than bugs and are
now documented: floats compare by Arrow's **total order** (`NaN == NaN` true,
`-0.0 == 0.0` false — arrow-rs' semantics, the opposite of Polars), and keyed
operations canonicalize both, so `is_in` and `==` can disagree about signed zero.

**Acceptance:** `spec/prism/series_compare_spec.cr` covers the dtype-unification
pairs (checked against the expression's answer), nulls, the total-order float
cases, the literal fold on both sides of the range and its null handling, the
nested refusal on both surfaces, chunk misalignment and the length error; the two
existing specs that pinned "different dtype rejects" now pin the unified answer.
Suite: 879 examples.

**Notes carried forward:**

- **A second surface that only partly mirrors the first is a bug factory.** Three
  of the phase's findings were "the expression does this, the series does that".
  The fix is to call the expression's own helpers (`Coerce.combine_dtype`,
  `Coerce.integer_range`) rather than to reimplement the rule.
- **Total order is a kernel contract, not IEEE.** `NaN == NaN` surprises anyone
  who expects `==`; the docs say which operations use the kernel and which
  canonicalize, so the disagreement is a stated rule instead of a discovery.

### Phase 60 — the `group_by` key matrix (done)

The probe grouped one key dtype at a time — numeric widths signed and unsigned,
boolean, the string layouts (`Utf8`, `LargeUtf8`, `Utf8View`), the binary layouts
(`Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary`), `Date32`, `Time32`/
`Time64`, `Timestamp` with and without a zone, `Duration`, `Decimal128`,
year-month interval, dictionary (string and numeric, logical order disagreeing
with the codes), `List`, `LargeList`, `FixedSizeList`, `Struct`, `Map`, and the
null type — then the shapes that take other paths: chunked keys, chunked
dictionaries that disagree on their values, multi-key frames mixing scalar and
variable-length keys, all three `null_keys` policies, sliced keys, extreme values
(`UInt64` above `Int64::MAX`, `Int64` extremes, negative decimals/timestamps/
durations, empty string vs null) and a 5 000-row discovery-order check.

The grouping itself held everywhere, including the places it should: dictionary
keys sort by value (like `sort_by`, not by physical code), `-0.0`/`0.0` and every
NaN share a group, a null key is one group, and chunk boundaries never reach the
result. Two things did not:

- **`LargeList` columns could not be read at all.** `Prism::Values.extract`
  switched on `list?` *and* `large_list?` into one branch that cast to
  `Arrow::ListArray` (the `GenericListArray(Int32)` alias), so a
  `GenericListArray(Int64)` raised `TypeCastError` — from `Series#to_a`,
  `DataFrame#rows`, `#row`, `#each_row`, and therefore from `group_by` on a
  large-list key. `list_view`/`large_list_view` had the same latent split. Each
  offset width now has its own branch; the crash was at the materialization
  edge, not in `RowKeys`, which is why `distinct`, `join` and `sort_by` on the
  same column already worked.
- **`group_by` named the pruned frame's columns in `ColumnNotFound`.** Pruning
  (`required_columns`) runs before the key is evaluated and keeps only names the
  frame has, so `group_by("nope").aggregate(n: col("v").count)` reported
  `available: v` while the frame also had `k`; a missing aggregate operand
  reported `available: k` in a three-column frame. `prune_columns` now checks the
  names keys and aggregates read against the full frame first, so the message
  matches `select`/`filter`'s.

**Acceptance:** `spec/prism/group_by_keys_spec.cr` is the matrix above, and
`spec/prism/nested_spec.cr` pins large-list extraction through
`Values.extract`/`extract_at`/`Series#to_a`. Suite: 900 examples.

**Notes carried forward:**

- **A `when` branch that covers two kinds can hide a width.** `list?` and
  `large_list?` differ only in offset width, which is exactly what a single `as`
  to the `Int32` alias erases; the crash was invisible to type checking (the
  branch is dynamically typed at the cast) and only the non-default kind exposed
  it. Keep one branch per concrete array class.
- **Pruning changes what an error can see.** Any pass that narrows a frame before
  evaluation must validate the full schema first, or the "available:" list
  describes the working set instead of the frame. Phase 55's error-context matrix
  covers the message shape; this phase closed the one path that changed the list.

### Phase 61 — the `Values` materialization matrix (done)

`Prism::Values` is the one switch every read edge goes through (`Series#to_a`,
`#each`, `#[]`, `DataFrame#rows`/`#row`/`#each_row`, display, writers), and the
`LargeList` crash in Phase 60 was one branch of it. The probe took one array per
dtype — every numeric width, boolean, the three string layouts, the four binary
layouts, `Float16`, all four decimals, `Date32`/`Date64`, `Time32`/`Time64` in
their units, `Timestamp` naive and zoned, `Duration` in all four units, the three
intervals, `List`/`LargeList`/`FixedSizeList` and both list views, `Struct`,
`Map`, dictionary (of a scalar and of a nested value), run-end encoded, and the
null type — then read each one whole, one index at a time, and through a
`slice(1, 2)`, which is the view every `head`/`filter` path hands over.

The switch held: every branch materialized, slices and single indexes agreed with
the whole-column answer (an offset bug would have shown up here), chunked
dictionaries with **different dictionaries per chunk** decoded by value rather
than by code, and a chunked run-end column expanded per chunk. Two value shapes
are contracts rather than accidents and are now documented and pinned:

- **`Float16` materializes as `Arrow::Float16`, not a widened float.** It is in
  the `Value` alias, `sizeof` 2, and its bits are preserved (`Values` keeps a NaN
  payload instead of rounding it through `Float32`).
- **A zoned timestamp materializes as its UTC instant.** `Value` has no
  zone-carrying time; the zone stays in the `Arrow::DataType`, so
  `Timestamp(ms, "America/New_York")` and `Timestamp(ms, "UTC")` holding the same
  instant produce the same `Time`.

One real gap came out, the same shape as Phase 60's: **a temporal dtype whose unit
Arrow does not define answered null for every non-null cell.** Arrow defines
`Time32` as second/millisecond and `Time64` as microsecond/nanosecond, but
`arrow-cr` will build the malformed dtypes, and `value_as_time` answers `nil` for
them — so `Time64(ms)` materialized as `[nil]`, a plausible-looking wrong answer
from a non-null value. `collect_temporal` (shared by the `extract` and
`extract_at` paths) now raises `Prism::UnsupportedOperation` naming the dtype for
a non-null cell and still answers `null` for a null one, matching the module's
stated rule.

**Acceptance:** `spec/prism/values_matrix_spec.cr` is the matrix: one 34-case
table read whole, indexed and sliced; exact values per dtype family; the two
contracts above; chunked dictionary/list/run-end columns; the malformed
`Time64(ms)` refusal (with nulls still null); and the bounds rule (`-1`, past the
end and null all answer `nil`). Suite: 911 examples.

**Notes carried forward:**

- **A nil from a conversion is a decision, not a value.** `value_as_datetime`,
  `value_as_date` and `value_as_time` answer `nil` both for "no unit" and for
  "unit does not apply"; downstream, a null cell and a failed conversion looked
  identical. Every caller should ask which one it has — here by checking the null
  bitmap first and refusing the rest.
- **The matrix reads through a slice on purpose.** Offset handling is invisible
  in a freshly built array and wrong offsets are silent, so the slice check is
  the cheap property test that covers every branch without spelling every value.

### Phase 62 — the Arrow round-trip matrix (done)

Materialization was pinned in Phase 61; the path beneath it was not. The probe
took the same 35-case dtype table through `Prism.from_arrow` and
`DataFrame#to_arrow` twice — once as one batch, once split into two and rebuilt
with `Prism.from_batches` — and checked the schema (dtype and nullability), the
row count, the values, and that a one-batch frame answers the **same** array it
was handed.

The round trip held everywhere: `to_arrow` on a single batch is the batch itself
(no copy), every dtype survives concatenation with its dtype and nullability,
chunked dictionaries that disagree on their dictionaries are unified by value,
a run-end column stays run-end encoded through `to_arrow`, a zero-row batch and
a schema-only frame (`from_batches([] of RecordBatch, schema: …)`) both keep
their schema, and a series round trip keeps dictionary/run-end encoding too.

One gap came out, and it was in the error rather than the data:

- **A schema mismatch named the columns twice and the difference never.** Both
  `DataFrame.new` and `from_batches` answer with `Prism::SchemaError`, and the
  message listed the field *names* of each side. For a dtype or nullability
  mismatch — the only ways two batches disagree once the names agree — it read
  `(batch: ["v"], frame: ["v"])`: two identical lists, describing a real
  difference. `concat` had already fixed exactly this in Phase 28 with its own
  diff helpers; `Prism::SchemaDiff` now holds that logic, `DataFrame.new` and
  `concat` both call it, and the messages name the first difference:
  `column v: Int64 vs Utf8`, `column v: expected non-null, got nullable`,
  `column 0: expected "v", got "w"`, `missing column "b"`, `unexpected column "b"`.
  `concat`'s wording is unchanged, so its specs did not move.

**Acceptance:** `spec/prism/roundtrip_spec.cr` covers the 35-case table through
both paths, the zero-copy view, chunked dictionaries and run-end encoding, the
empty and schema-only frames, and the five schema-difference messages. Suite: 918
examples.

**Notes carried forward:**

- **Two surfaces that answer the same question drift.** `concat`'s message was
  good and the frame constructor's was not, because each wrote its own
  comparison. Sharing the helper is what keeps them the same; the next schema
  check should call `SchemaDiff` rather than grow a third.
- **NaN makes `==` the wrong assertion for a materialization spec.** A
  `Float16` NaN does not equal itself (same as `Float64`), so the round-trip
  values are compared through `inspect`; the bits are pinned separately in the
  `Values` matrix.

### Phase 63 — the lazy plan matrix (done)

Execution is now pinned on both ends (values, Arrow round trip); this phase pinned
the plan between them. Two screens of calls: one compared **every verb's lazy
spelling with its eager one** — schema (names, dtypes, nullability), rows, and the
plan schema against the collected schema — for `select` (names and expressions),
`filter`, `remove`, `with_column`/`with_columns`, three `sort_by` shapes,
`head`/`tail`/`slice`/`limit`, both `distinct` shapes, `drop`, `rename`, `cast`,
three `fill_null` shapes, `drop_nulls`, `with_row_index`, `top_n`, four `group_by`
aggregations, `join`, and two chained queries. All of it agreed.

The other read the plans: projection pruning into a Parquet scan (and the
predicate's columns surviving it), a column-level conjunct left above the reader,
predicates crossing `Select` but not a computed projection or a `WithColumn` they
read, dead `WithColumn` elimination, `filter(lit(false))` folding to `Empty`, a
limit crossing `Select`/`WithColumn` but not a backward fill, and the optimized
versus unoptimized shapes.

One real bug came out: **a second limit replaced the scan's window instead of
composing with it.**

```text
Prism.scan_parquet(p).slice(2, 4).head(3).collect   # rows 0-2, not 2-4
Prism.scan_parquet(p).slice(2, 4).head(10).collect  # all rows, not rows 2-4
```

`push_limits` composes windows on `Sort`/`GroupBy`/`Distinct` (`compose_slice`:
offsets add, counts clamp), but `ScanParquet#with_limit` overwrote `@limit` and
`@offset`, so the outer `head(3)` discarded the inner `slice(2, 4)`. In-memory
frames were unaffected, because their limits stay `Limit` nodes — only a file scan
was wrong, and it was wrong silently. `Plan::Slice` now owns that composition
(`Slice#then`), `compose_slice` delegates to it, and `ScanParquet#with_limit`
composes with the window it already carries. The docs' "nested limits compose"
claim now covers the scan, which is where it was not true.

**Acceptance:** `spec/prism/plan_matrix_spec.cr` is the matrix above: a 32-row
lazy/eager parity table, the plan-schema check, the pushdown and folding shapes,
the optimized/unoptimized pair, the scan-window composition, and ten pairs of
windows (`slice`/`head`/`tail`/`with_row_index`/`sort`/`group_by`/`distinct`/
`filter` chains) checked against the eager answer. Suite: 925 examples.

**Notes carried forward:**

- **A pushdown that composes in one place must compose everywhere it lands.**
  The slice arithmetic existed and was correct for three node kinds; the scan
  grew a fourth landing spot without it. The fix moves the rule onto
  `Plan::Slice` so a new node gets it by construction.
- **In-memory scans hid the bug.** `ScanBatches` has no pushdown slots, so only
  a Parquet-backed plan exercises this path; the matrix writes a real file for
  that reason rather than testing the optimizer against an in-memory frame.

### Phase 64 — the expression dtype matrix (done)

`dtype` is what the planner trusts: a projection is typed before a byte is read,
so a node that declares one dtype and evaluates to another builds a schema its
own data cannot fill. The earlier expression specs spot-checked that agreement;
this phase made it a property over the whole surface.

The matrix (`spec/prism/dtype_matrix_spec.cr`) asks every node the same question
over every operand family in `SpecDtypes.expression_columns` — the IO fixture
plus the layouts no writer round-trips (both extra decimals, `LargeBinary`,
`FixedSizeBinary`, `LargeList`, the two interval units). Three rows per column,
null in the middle, so the validity bitmap is exercised too. The contract is
mechanical: a declaration that evaluation contradicts fails, and a refusal that
does not name the operand fails.

The families: passthrough (`col`, `alias`, `shift`, `fill_null(nil)`), `neg`,
`not`, the null predicates, `rank`, every string node (`str_length`, the three
predicates, the five transforms, `matches`, three slice shapes), every calendar
part, all twelve aggregates, comparisons and arithmetic (same dtype, the numeric
cross-product, the string layouts, the temporal families), the literal paths,
`is_in`, `if_else`/`coalesce`, and every cast target.

What it found:

- **`Agg#dtype` promised the operand's dtype for functions the operand could not
  feed** — `col("s").sum` on `Utf8`, `col("d").mean` on a decimal, `min`/`max` on
  a binary column. `eval` is a `Series` call, so it raised; the declaration had
  already let the plan be typed. `dtype` now mirrors `Series`' own support sets
  (the integer/float widths for `sum`/`mean`, plus booleans and strings for
  `min`/`max`, every numeric width and booleans for the statistics, numeric for
  `median`) and raises a `DtypeError` naming the column.
- **`Cast#dtype` declared the target for every pair.** `Arrow.can_cast_types` is
  the wrong gate: it refuses `Utf8` → `Date32`, which works, and allows
  `Interval` → `Int64`, which raises. The declaration now asks the kernel the
  pair question with a zero-row array and refuses an unsupported pair with the
  column named. A value the target cannot represent is still a cast-time failure,
  which is why the matrix casts non-strict.
- **`StrSlice#dtype` repeated a `FixedSizeBinary` operand's width.** The kernel
  narrows the value to the window it returns, so `FixedSizeBinary(2)` sliced to
  one byte is a `FixedSizeBinary(1)`; the declaration now follows the offsets. A
  negative length, which every layout's kernel raises a bare `ArgumentError` for,
  is refused with the column named.
- **`fill_null(0)` on a string column declared a refusal and evaluated anyway**,
  because `eval` used a safe cast and turned `0` into `"0"`. `eval` now asks
  `dtype` for the target, the same way `coalesce` and `if_else` already did, so
  a fill that is not fillable refuses before any value is coerced.
- Smaller ones the matrix pinned: a `Null` operand now propagates through `not`,
  a boolean conjunct, a comparison of two `Null` columns and an `if_else`
  condition (an all-null boolean column) instead of raising from the helper; a
  strict cast of an all-null column no longer counts the `Null` layout's
  uncounted slots as invented nulls; `coalesce` casts every operand to the dtype
  it declares (mismatched operands used to leave the first operand's dtype);
  `neg` refuses the unsigned widths the kernel cannot negate; and the string,
  temporal-part and rank nodes name the operand instead of forwarding a kernel
  error.

**Acceptance:** `spec/prism/dtype_matrix_spec.cr` — the mechanical contract over
~3,300 cases, plus the fixed-width slice width and the negative-length refusal.
Two deliberate narrowings are recorded by name (each refuses a dtype whose kernel
works): `neg` of an interval, which has no meaning in Prism's surface yet, and
`str_length` of a list/map, which is documented as a *string* operation (the
bytes of a value) and must not become an element count. Suite: 931 examples.

**Notes carried forward:**

- **A declaration is a promise the plan acts on.** The aggregate and cast gaps
  were invisible to value tests because `eval` raised; only comparing the
  declaration against the production catches them. New nodes should get a row in
  this matrix, not a spot-check.
- **Eval must not be more permissive than `dtype`.** The `fill_null` divergence
  was a safe cast quietly inventing a value the declaration had already refused;
  nodes that coerce should take their target from `dtype`, as `coalesce` and
  `if_else` do.
- **A kernel probe is cheaper than a capability table.** `Arrow.can_cast_types`
  and the kernels disagree in both directions, so the cast pair rule asks the
  kernel on a zero-row array rather than duplicating its table.

### Phase 65 — the chunk boundary matrix and the nullability union (done)

A frame is a list of Arrow batches, and the oracles so far mostly built one
batch. `multi_batch_spec` pinned three verbs; the rest of the surface was only
assumed to agree across a chunk boundary. This phase made it a property and then
fixed what the assumption was hiding.

The matrix (`spec/prism/chunk_matrix_spec.cr`) asks three chunkings of one table
— one six-row batch, three two-row batches, six one-row batches — the same
questions: rows and row access, the windows (`head`/`tail`/`slice`/ranges,
including past the end and `0...0`), every ordering verb (`sort_by` in three
shapes, `distinct` twice, `drop_nulls` twice, `top_n`), filtering, `group_by`
count and five aggregates, `with_row_index`, `with_column`, `select` with
expressions, `hstack`, `join`, `concat`, the three `fill_null` shapes, `cast`,
`to_arrow` values and the display. The same for every column as a `Series`
(twenty-one answers each, including the refusals, which must be identical too),
and for two columns whose chunk boundaries differ, where arithmetic and
comparison have to consolidate. A separate frame interleaves zero-row batches at
the start, middle and end. Everything agreed, which is the useful result: the
element-wise verbs stay chunk-shaped and the global ones collapse, as §14 says.

What did not agree was construction. `Arrow::RecordBatch.from_columns` infers a
field's nullability from the data, so a chunk with no nulls declares a non-null
field — and `from_batches`, `concat` and `DataFrame.new` refused the moment a
nullable chunk met a non-null one, in either order. Splitting a nullable column
across batches therefore had to be done by hand, with an explicit nullable
schema, which no reader-facing path does. The old rule (deferred in §17 as
"when a caller hits it") treated nullability as part of a column's identity.

It is a bound instead: **a nullable field accepts any data; a non-null field
accepts only data without nulls; and the frame's flag is the union of what its
inputs declare.** So:

- `SchemaDiff.union(a, b)` answers the schema that satisfies both — names,
  dtypes and metadata from `a`, and a nullable field wherever either side is —
  or `nil` when the pair differs in something a union cannot invent (a name, a
  dtype, field metadata, dictionary state).
- `DataFrame.new` accepts a batch that is *stricter* than the frame's schema
  (non-null where the frame is nullable) and restamps it to the frame schema, so
  every batch in a frame carries the frame's schema. The opposite direction is
  still refused with `column v: expected non-null, got nullable`, because a
  nullable batch may carry the nulls the field promises it cannot.
- `Prism.from_batches` without an explicit schema folds the union over its
  batches; with one, that schema is the contract (stricter batches are accepted,
  looser ones refused).
- `Prism.concat` unions the flags of the frames that carry rows and keeps the
  zero-row exemption, which also means an empty seed never widens a column.

Three smaller fixes came out of the same probe:

- `Series#to_arrow` answers an empty array of its dtype for a series with no
  chunks — every column of a schema-only frame — instead of raising. The old
  refusal made `Prism::Values.extract(df["a"].to_arrow)` impossible for a
  zero-row frame whose `to_arrow` works.
- A strict `Series#cast` on a chunked column reported the failing count and the
  sample of the chunk it happened to fail in (`2 of 2`) for a six-row column. It
  now re-asks the question for the whole column on the error path, so the message
  describes the series.
- The matrix's `Series#cast` case was the only cross-chunk disagreement, which is
  how that was found.

**Acceptance:** `spec/prism/chunk_matrix_spec.cr` — twelve examples over the
three chunkings, the gapped frame, the per-column answers, cross-chunk
arithmetic, the union/refusal pairs, the restamp and the zero-chunk column. The
three specs that pinned the old rule were rewritten (`combine_spec`'s
nullability refusal, `roundtrip_spec`'s nullability message, `series_spec`'s
`to_arrow` refusal). Suite: 945 examples.

**Notes carried forward:**

- **A schema flag inferred from data is a lower bound.** Anything that combines
  batches has to union it, never compare it; the zero-row exemption was the
  first half of this rule and chunk nullability is the second.
- **Restamping is free.** `RecordBatch.try_new` reuses the arrays, so declaring
  a stricter batch under a looser schema copies nothing; there is no reason to
  make callers build a nullable array to say "this column may have nulls".
- **A per-chunk error is a wrong error.** Any message that counts values has to
  count the column, not the slice the kernel happened to see; check kernel-shaped
  output in the chunk matrix, not just values.

### Phase 66 — the dependency recipes, ported (done)

The README described what Prism does, but a reader coming from `arrow-cr` or
`parquet-cr` lands on those READMEs first, where every example is array- or
file-level. This phase ported each recipe that has a Prism-level answer and named
the ones that deliberately stay with the dependency, so nobody has to guess
which layer owns what.

- **New page** [`docs/arrow-interop.md`](../docs/arrow-interop.md): building
  columns (`from_values`/`from_nullable`/`new`/`Arrow.array`/builders), what a
  `Series` answers (`size` vs `count`, `null_count`, `to_a`, `to_arrow`, `[]`/
  `[]?`), the typed-array cast Arrow's collection methods need, projection and
  the two different null rules for `take` and `filter`, membership and
  uniqueness (Arrow's `is_in` is non-null and matches null by default; Prism
  propagates nulls unless `nulls_equal: true`), CSV inference and an explicit
  schema, IPC file vs stream and the zero-copy mmap path that stays upstream,
  Parquet writer/reader options and the lazy plan, `with_row_index` in place of
  a reader's `row_number` virtual column, display, and field metadata.
- **A table of what stays in the dependency**: typed column readers, page
  indexes/bloom/encryption, async object-store reads, explicit row-group
  fetching, tensors and buffer-level APIs, and the rewrite/CSV-import CLIs —
  each linked to the pinned source, with the reason it is not Prism's surface.
- **[`examples/interop.cr`](../examples/interop.cr)** is the runnable form of
  every snippet: it builds a frame from Arrow arrays, splits a nullable column
  into chunks (the Phase 65 union), round-trips CSV/IPC/Parquet, shows
  projection/predicate/limit pushdown and the lazy plan, and prints the markers
  `spec/examples_spec.cr` asserts. `make examples` and the README examples list
  include it.
- **README**: a new *Interoperability and IO* section with the short version of
  the recipes, a docs-table row for the new page, the example in the list, and
  the stale "554 specs" line replaced with the suite's real count.

**Acceptance:** `PRISM_EXAMPLE_SPECS=1 crystal spec spec/examples_spec.cr` — 5
specs, 0 failures; with `PRISM_COMPILE_SPECS=1` as well the suite is **952
examples** at the time (977 after Phases 67–68). Every snippet in the new
page is either in the example or marked as staying upstream.

**Notes carried forward:**

- **Doc snippets are code.** A vendor recipe that cannot be expressed at the
  Prism level is linked with the reason, never copied and left to rot; one that
  can is added to `examples/interop.cr` so `PRISM_EXAMPLE_SPECS=1` runs it.
- **Dependency links go to GitHub.** `lib/` is gitignored, so a relative link
  into a checkout breaks for every consumer; the new page links the pinned
  repositories instead.

### Phase 67 — Parquet schema metadata round trip (done)

The storage probe found the asymmetry: a Prism write embeds the frame's whole
schema (root metadata included) in the footer's `ARROW:schema`, and `parquet-cr`
restores it on `ArrowReaderMetadata`, but `Prism.read_parquet` built the frame
from `ParquetRecordBatchReader#schema`, which upstream arrow-rs documents as
metadata-stripped ("see `ParquetRecordBatchReaderBuilder::schema` if the metadata
is desired"). So the read half silently dropped every schema-level key while
field-level metadata and `PARQUET:field_id` survived.

**What the other readers do** (verified against their repositories):

| Reader | Footer `ARROW:schema` | Schema-level metadata | Cross-check |
| --- | --- | --- | --- |
| Arrow C++ / PyArrow | restores types field-by-field (`ApplyOriginalMetadata`); a different top-level field count discards the hint | embedded schema's metadata when present, else the footer key/value map | best-effort by design (ARROW-16184); strict only for a caller-supplied schema |
| Polars | prefers the decoded `ARROW:schema`; the physical schema is the fallback when the key is absent | kept on the decoded schema | none in `infer_schema`; decode/IPC failures are errors |
| DataFusion | uses `parquet_to_arrow_schema` (arrow-rs), so the hint participates | preserved for one file; multi-file inference clears non-extension metadata unless `skip_metadata(false)` | invalid advisory hints are rejected; supplied schemas are validated (`Incompatible supplied Arrow schema`) |
| DuckDB | ignored for typing | exposed raw via `parquet_key_value_metadata` | none; `read_parquet(schema=…)` coerces against the supplied types |
| Spark | ignored; Spark reads its own `org.apache.spark.sql.parquet.row.metadata` key, falling back to the physical schema | its own key only | `mergeSchema`/field IDs operate on Spark schema vs `MessageType` |

#### Decisions

- **Carry the builder's schema, not the reader's.** After the projection, the
  frame schema is `reader.schema.with_metadata(builder.schema.metadata)`; the
  writer already embeds `frame.schema`, so a write/read round trip is lossless
  for root and field metadata. This matches Arrow C++/Polars/DataFusion, and it
  adds no new upstream request: `parquet-cr` already restores the metadata.
- **No new validation.** The embedded schema is a hint, not a contract: every
  Arrow-native reader reconciles best-effort, and several writers emit stale or
  lossy hints. `parquet-cr` already implements the arrow-rs reconciliation, so
  Prism consumes its result; strict checks stay on the supplied-schema path.
  Footer key/value pairs are surfaced as schema metadata, `ARROW:schema` itself
  is consumed rather than exposed.
- **Projection and identity-preserving verbs keep the metadata.** `select`
  (eager and `Plan::Select`), `with_column`, `drop`, `rename`, `cast`,
  `fill_null`, `with_row_index`, and the CSV `schema:` reordering all carry the
  input schema's root metadata, mirroring `Arrow::Schema#project` and
  `Table::AddColumn`/`RemoveColumn`. Merges (`concat`, `hstack`, `join`,
  `group_by`) do not invent metadata: they build a new table whose metadata is
  the reference input's, per `SchemaDiff.union`, which is also where a conflict
  would have to be resolved explicitly.
- **The lazy plan agrees with the eager verbs.** `ScanParquet#schema` projects
  with `Arrow::Schema#project` (metadata kept), and `LazyFrame#schema` matches
  the collected frame for the verbs above, so the Phase 63 parity matrix still
  holds.

**Acceptance:** `make lint` (53 files, 0 failures) and `make test` (953
examples, 0 failures). `spec/prism/schema_metadata_spec.cr` pins the round trip,
the projection and predicate-drop reads, the lazy plan schema, footer key/value
passthrough (with `ARROW:schema` consumed), the identity-preserving verb matrix,
the IPC file/stream, `to_arrow`/`from_arrow` and explicit-schema CSV surfaces,
and eager/lazy agreement.

**Cross-implementation check** (one-off, no fixture committed: `pyarrow` 26.0.1,
`pandas` 3.1.2, `polars` 2.2.0, `duckdb` 2.0.1, all via `uv` in `temp/`):

- **Prism → pyarrow.** `pq.read_table` reports the root metadata
  (`owner`/`version`) and the field's `unit` metadata; values and dtypes match.
- **PyArrow → Prism.** A table with a UTC timestamp, a dictionary column and
  schema/field metadata reads back with `Timestamp(µs, "UTC")`,
  `Dictionary(Int8, Utf8)`, and both metadata maps intact.
- **Polars → Prism.** A `Categorical` + UTC `Datetime` frame reads back as
  `Dictionary(UInt32, LargeUtf8)` carrying Polars' `_PL_CATEGORICAL2` ordering
  key, and the timestamp keeps its zone; Polars reads Prism's file back with the
  same values and dtypes.
- **Pandas → Prism → pandas.** Reading a pandas-written file surfaces its
  `pandas` footer key as schema metadata, and writing it back through Prism
  keeps the key inside `ARROW:schema`; `pd.read_parquet` still restores the
  original index, so no separate footer entries are needed on the write side.
- **DuckDB → Prism.** A `COPY ... (KV_METADATA {...})` file (no `ARROW:schema`
  at all) surfaces its footer pairs as schema metadata, and DuckDB reads
  Prism's file back.

**Notes carried forward:**

- **Metadata is data, not decoration.** A reader that strips it makes a write/
  read round trip lossy even when every value and dtype matches; the fix is to
  ask the dependency for the schema it already restored, not to parse the footer
  in Prism.
- **`ARROW:schema` is advisory.** The precedent for validation is the supplied
  schema, not the embedded one; tightening it would reject files the rest of the
  ecosystem accepts.
- **`pandas` metadata is surfaced, not interpreted.** Prism has no index, so it
  carries the key as schema metadata and lets the pandas/pyarrow writer decide;
  restoring the index is `use_pandas_metadata`'s job on the reader that owns the
  index concept.

### Phase 68 — reconciliation with the pre-rewrite `main` (done)

The remote `main` this checkout was pushed to had stopped at Phase 49 while the
local line had gone to Phase 67, both descending from the same Phase 38 commit.
The two had implemented Phases 39–49 independently: same features, different
commits and file layout. Neither side could be fast-forwarded without losing
work, so this phase merged `origin/main` into a `reconcile/main` branch, kept the
newer local implementation where the two disagreed, and ported what the remote
line had and this one did not.

#### What came over, and what did not

- **Kept from the remote line:** the six Polars-user-guide examples
  (`examples/expressions.cr`, `missing_data.cr`, `aggregation.cr`, `joins.cr`,
  `time_series.cr`, `lazy.cr`) and their marker table in
  `spec/examples_spec.cr`; the `make docs-lint` gate (`rumdl check .`,
  `.rumdl.toml` exemptions for fenced output and `shard_issues/`) and its
  mentions in `CLAUDE.md`/`AGENTS.md`; the remote `Makefile`'s examples loop.
- **Merged into existing oracles rather than kept as duplicate files:** the
  remote `window_chunks_spec.cr`'s unique cases — nested windows, predicates
  over a strategy fill, and the seeded row-at-a-time shift/rank references —
  moved into `spec/prism/column_level_spec.cr`; the literal-versus-column
  error-context case moved into `series_compare_spec.cr`.
- **Local kept:** the code for every Phase 39–67 feature (the local line is the
  newer, larger implementation: 964 examples against the remote's 778), the
  plans, docs and changelog, and the Parquet schema-metadata work from Phase 67.
- **Dropped:** the remote `fill_null_strategy_spec.cr`, `series_ops_spec.cr`
  and `window_chunks_spec.cr` as files; each duplicated a local oracle under a
  different name, and the unique cases were ported (above).

**One feature was reconciled rather than dropped.** The remote line had
`Expr#fill_null(strategy:)`; this line had kept the keyword on `Series`,
`DataFrame` and `LazyFrame` only, because at the time an expression saw one
chunk. Phase 40's column-level machinery (`Expr#column_level?`, the same one
`shift`/`diff`/`rank` use) removed that obstacle, and Polars exposes the
expression form. So `Expr#fill_null(strategy:)` is now a `StrategyFill` node:
column-level, consolidated by the verbs, carry across batch boundaries, same
kernel and the same "no capability list" rule as the frame verb. The remote
spec's one expectation that had to change is the capability error: it fires when
the expression runs, not when it is typed, because the kernel owns the answer.

**A real bug the merge surfaced.** The remote `series_ops_spec.cr` expected
`series > 1_i64` on a string column to name the column; `Series#compare` wrapped
the pair path in the column name but not the literal path, so the error was a
bare `cannot combine Utf8 and Int64`. The literal path now names the column too
(`series_compare_spec.cr` pins it) — the remote spec was doing its job.

**Verification.** The six ported examples run against this API unchanged (they
use the frame verbs). The merged tree passes the gates below, and the
Phase 67 cross-implementation check (pyarrow, Polars, DuckDB) was re-run on it:
Prism → pyarrow keeps root/field metadata, pyarrow → Prism restores timezone,
dictionary and metadata, Polars' categorical ordering survives, DuckDB
`KV_METADATA` pairs surface, and each vendor reads Prism's file back.

**Acceptance:** `make format-check`; `make lint` (59 files, 0 failures);
`make docs-lint` (12 files, 0 issues); `make test` (964 examples, 0 failures);
`PRISM_EXAMPLE_SPECS=1` runs the nine examples (11 spec examples, 27 min cold);
`make examples` runs every non-viewer file. The merge commit `4cd4c70` has both
`5bb58cb` and `ea44877` as ancestors and was pushed as a fast-forward
(`ea44877..4cd4c70`).

**Notes carried forward:**

- **A rewritten history is not an orphan.** Both lines implemented the same
  phases; the merge is only tractable because each side kept an oracle for its
  surface. Compare feature tables and spec names, not commit subjects.
- **Duplicate specs are a cost, not a trophy.** Three remote spec files were
  folded into one existing oracle each; keeping both copies would have doubled
  the maintenance for the same assertions.
- **`Expr#fill_null(strategy:)` is column-level.** Any new window node belongs
  in `column_level_spec.cr`, and the optimizer must keep refusing to push a
  limit below it (`:backward` reads past the window).

## 13. Testing strategy

- Spec layout mirrors `src/prism/`. See
  [docs/testing.md](../docs/testing.md) for the full policy.
- **Compile cost matters:** requiring `arrow-cr` + `parquet-cr` costs ~20 s per
  build. Prefer one spec run over many; use `crystal spec spec/prism/x_spec.cr`
  while iterating.
- No fixture blobs in git: generate Parquet/CSV/IPC data in `temp/` at spec time
  via writers, then read it back.
- Property-style checks where cheap: `dtype` vs `eval` agreement, `sort_by`
  stability, and the verb oracles in `spec/prism/property_spec.cr` (see
  [docs/testing.md](../docs/testing.md#property-checks)). They are seeded, so a
  failure reproduces exactly, and they were mutation-checked: disabling
  `RowKeys.canonical` fails only the float-key checks.
- Optimization specs assert plan shape via `explain`, not just results, so a
  silently disabled pass fails CI.

## 14. Zero-copy policy and performance

The rule: **data stays in Arrow buffers until an edge forces materialization.**
Kernels are Arrow's; this library's contribution is not adding copies.

### The edges

These are the only places allowed to allocate or materialize:

| Edge | Why it allocates |
| --- | --- |
| `Series#to_a`, `Series#each`, `Series#[]` | Crystal values are not Arrow buffers |
| `DataFrame#rows`, `#row`, `#each_row` | one hash (or `S::Row`) per row |
| `Series#to_arrow`, `DataFrame#to_arrow` | one contiguous array; concat when chunked |
| `DataFrame#to_s`, display | formatting needs per-value strings |
| Parquet/CSV/IPC writers | encoding walks values |
| `filter`, `sort_by`, `group_by`, `join` | the output is a different row set (Arrow semantics) |
| `shift`/`diff`/`rank` on a chunked frame | column-level, so one `concat_batches` folds the batches first (Phase 40) |

### What never allocates

- `DataFrame#[]` — a series is a list of references to the batch columns.
- `DataFrame#slice`, `#head`, `#tail` — `RecordBatch#slice` is a view (offset and
  length only). `head(n)`/`tail(n)` return `self` when `n` covers the frame.
- `select` / projection — `RecordBatch#project` reuses the arrays.
- `Series#size`, `#count`, `#null_count` — summed across chunk headers.
- `Series#sum`, `#mean`, `#min`, `#max` — per-chunk kernel, then fold scalars.
- `Series#each_chunk`, `DataFrame#each_batch` — streaming access to what exists.

### What the references confirmed

- **arrow-rs** has no `ChunkedArray`; `Vec<ArrayRef>` is the sanctioned model
  (C12).
- **Polars** keeps `Vec<ArrayRef>` in `ChunkedArray` and rechunks only for
  random access or SIMD work; aggregations run per chunk.
- **Arquero** goes furthest on the read side: `filter` returns a `BitSet` view
  and columns are only copied when a table is reified.
- **Kotlin DataFrame** is column-based and reuses storage across its immutable
  transforms.
- **Polars casts the literal, not the column**, in column-vs-literal binary
  operations (`modify_supertype`), which is what §8.2 specifies.
- **Polars refuses string/numeric comparison at planning time** rather than
  casting implicitly; `same_family?` reproduces that.
- **Polars' logical AND/OR are Kleene**, so `and`/`or` use Arrow's Kleene
  kernels rather than the plain ones.

### Expression execution

Polars converts an `Expr` into an arena IR, optimizes it, and compiles a physical
expression that is **reused for every chunk**. Prism keeps the AST but reproduces
the effect with two per-execution caches:

| Mechanism | Polars equivalent | Prism |
| --- | --- | --- |
| Resolve dtypes/coercion once | compiled `PhysicalExpr` | `Prism::TypeCache`, built once per verb call and shared by every chunk's `EvalContext` |
| Evaluate a repeated subtree once | CSEE (counts occurrences, substitutes temp columns) | `Prism::Cse` counts canonical keys, `EvalContext#evaluate` memoizes only those keys, per chunk |

Both are observable in specs: `spec/prism/expression_plan_spec.cr` uses counting
test nodes to assert a repeated subexpression evaluates once per chunk and that
dtype resolution does not grow with chunk count.

### Filter fast paths

Polars' `filter_with_bitmap` has three cases; `DataFrame#filter` now matches
them:

| Mask | Polars | Prism |
| --- | --- | --- |
| all true | return the array as-is | return the batch untouched (no copy) |
| all false | empty array | `batch.slice(0, 0)` (a view; kernel skipped) |
| all null | values AND validity | falls out of Arrow: `true_count` is `(values & validity).count_set_bits`, so null rows never count as matches |

Boolean identities are applied before evaluation: `x & false` and `x | true`
return a constant **bitmap** (n/8 bytes, not n) without evaluating `x`; `x & true`
and `x | false` return `x` untouched. This is Polars' boolean-simplification
rule, applied at eval time because Prism has no plan pass yet.

### How Arrow represents nulls (and what we get for free)

- Nulls are a validity bitmap: `NullBuffer` wrapping a `BooleanBuffer`, where a
  set bit means valid. `null_count` is cached on the buffer.
- `BooleanArray#true_count` is `(nulls.inner & values).count_set_bits` — a bitmap
  AND plus popcount, so the filter fast-path check is cheap.
- `Arrow.filter` already treats a null mask bit as false (it ANDs validity into
  the mask), which is the all-null case above.
- Constant boolean columns cost n/8 bytes, so the fast paths allocate almost
  nothing.

Verified in `lib/arrow-cr/src/arrow/{null_buffer,boolean_buffer,boolean_array}.cr`;
no bitmap-level work is needed in Prism beyond what these fast paths use.

### Where we deliberately differ from Polars

Polars' eager API internally builds a `LazyFrame`, optimizes, and collects. Prism
keeps eager verbs as direct kernel calls for now: a one-verb call has nothing to
optimize, and the shared pieces (TypeCache, CSE, the expression AST) are the same
ones the Phase 7 executor will use. Revisit when `LazyFrame` exists — routing
eager verbs through it would give uniform predicate pushdown.

### Native row encoding for keys

Implemented in Phase 9d. `Prism::RowKeys` is the only place Prism touches
`Arrow::RowConverter`, and it closes the divergences this section used to list:

| Divergence | Before | Now |
| --- | --- | --- |
| Join keys | one `Array(Value)` per row, boxed | one canonical row view per row, hashed as bytes |
| `distinct` / `unique` | O(n log n) sort + partition | O(n) seen-set |
| `n_unique` | O(n log n) | O(n) |
| NaN / signed-zero keys | Crystal `==`, so NaN never matched NaN | canonicalized floats: every NaN is one key, `-0.0` joins `0.0` (Polars `canonical_f64`) |

Why this shape:

- **Encoding, not hashing.** The Arrow specification covers memory layout and
  IPC, not hashing, so no Arrow implementation ships a hash function. What
  `arrow-row` provides is a canonical byte encoding built for `memcmp`; hashing
  those bytes is then Crystal's job, and `Bytes`/`Row` hash by content.
- **Floats are canonicalized, not hashed as bits.** `arrow-row` stores IEEE
  `totalOrder`, which is right for sorting and wrong for keys: it would make
  `-0.0` a different key from `0.0` and NaNs differ by payload. This is a real
  split between the two row formats — **Polars' own `polars-row` bakes
  canonicalization into the encoding** (`-inf < neg < -0.0 = 0.0 < pos < inf <
  nan`, all NaNs equal), while `arrow-row` cannot, because its bytes also have to
  express a sort order. So Prism canonicalizes the key columns first
  (`RowKeys.canonical`: `x + 0.0`, then one quiet NaN, per `canonical_f16/f32/f64`)
  and gets `polars-row` *key* equality out of `arrow-row`. Verified against
  upstream: Polars hashes `v.to_total_ord()`, and `TotalHash for f64` hashes
  `canonical_f64(x).to_bits()`, so `group_by`, join and
  `unique`/`n_unique` all agree on `-0.0`/`0.0` and NaN payloads.
  `spec/prism/{join,distinct,group_by}_spec.cr` pin it.
- **Dictionary keys are canonicalized through their values** (Phase 14).
  `arrow-row` encodes a dictionary column through its value array, so
  canonicalizing the *values* is what makes a dictionary-encoded float key agree
  with a plain float column. The rebuild keeps the keys, key type and
  `ordered?`, because `Series#unique` gathers rows from the canonical array and
  must keep the dictionary dtype. Floats nested inside a list/struct/map key are
  the remaining gap: reaching a float child means rebuilding the parent layout.
- **Nulls are a value in the encoding.** `distinct` wants exactly that (one null
  key), and so does `n_unique`: Polars counts null as a distinct value, so
  `n_unique == unique.size` (Phase 4 note, aligned in 9d). A join that must not
  match nulls (`nulls_equal: false`) checks the key columns' null bitmaps before
  indexing or probing, which costs nothing when the keys have no nulls.
- **Grouping stays sort-based on purpose, and the benchmark closed the
  question twice.** `group_by` yields contiguous `[start, len]` ranges as
  `RecordBatch#slice` views and a deterministic output order; a hash table would
  give both up. The first measurement (Phase 12 follow-up) found the key's
  `lexsort_to_indices` to be **35 ms of a 1005 ms** group-by, while ~95% of the
  time was per group (a `Series`, an `EvalContext`, a length-1 array and one
  `Arrow.concat` piece each), so hashing would have bought ~4%. That named the
  real lever: vectorize the per-group work. **Phase 15 did that**, and the answer
  strengthened rather than weakened: with one pass across all groups, `count`,
  `first`, `last` and the numeric folds are nearly free, so the sort plus the
  full-width row gather *is* the remaining cost — and the contiguous ranges are
  what make the single pass possible. A hash table would now trade one sort
  for a
  gather per group, which is precisely the cost vectorization removed (§14
  *Vectorized grouped aggregation*).

The decision trail is kept because it explains why this waited for a dependency:

**A. Prism-local key encoding (~150–250 lines).** Encode each key value to
canonical bytes — sign-flipped big-endian integers, `totalOrder` bits for floats,
length-prefixed strings, a null sentinel — concatenate per row, and use
`Hash(Bytes, …)`. Fully inside `Prism`, no dependency change, but a second
encoding to keep faithful.

**B. Port `arrow-row` into `arrow-cr` (~4.1k lines of code plus tests).** The
upstream-faithful option: `arrow-rs` has the crate, `arrow-cr`'s charter is a
behaviour-faithful port, and the encoding then matches upstream byte for byte
including the block format for variable-length data. Landed 2026-11-01
(`fixed`, `variable`, `list`, `struct`, `run`, `union` codecs plus the
`RowConverter`/`Rows`/`Row`/`RowParser`/`SortField` core).

**C. Re-open `module Arrow` from `Prism`.** Rejected: exactly what §4 forbids,
and the code would live in neither shard's ownership.

**Decision: prefer B, and B landed.** The earlier choice to defer was right at
the time — there were no benchmarks to justify a ~4k-line dependency port — and
the Phase 9d numbers (see §14 *Benchmarks*) are what turned it into an
implementation request rather than a guess.

### A multi-key sort is stable passes, not a comparator chain (Phase 21)

The two-key sort cost 900 ms on 1e6 rows while each key alone cost 100–200 ms and
the gather only 35 ms. The cost was `lexsort_to_indices`' chain: one proc call per
key per comparison, ~37 ns across ~20M comparisons. (Upstream narrows that: it
specializes 2–5 columns into `sort_fixed_column::<N>` so the comparators are
destructured, where the port keeps one generic loop. The measurement is the
port's, and so is every number in this section.)

`sort_indices` now composes stable single-key sorts for the unbounded multi-key
case — least significant key first, then refine, gathering each key through the
current order with `Arrow.take`. `Arrow.sort_to_indices` breaks ties by index, so
each pass is stable and the composition equals one lexicographic comparison
(asserted against explicit expected orders, ties and nulls included).

| scenario | before | after | speedup |
| --- | ---: | ---: | ---: |
| two keys, full sort | 900.4 ms | 360.0 ms | 2.5× |
| three keys, full sort | 964.2 ms | 482.4 ms | 2.0× |
| `top_n(10, region, price)` | 84.1 ms | 87.0 ms | unchanged |
| one key | 201.1 ms | 203.3 ms | unchanged |

Two deliberate limits:

- **Bounded windows keep the chain.** The pass sequence must order every row to
  build its least-significant ordering, which costs a full pass (~110 ms) against
  ~80 ms for the whole bounded lexsort.
- **Dtypes the per-key sort cannot express keep the chain.** `make_comparator`
  supports more dtypes than `sort_to_indices` (struct, map), so a key's dtype is
  checked with `Arrow.can_sort_to_indices?` before a pass path is chosen — as of
  Phase 23 that predicate is the dependency's, not a mirror. A struct key sorted
  next to a scalar key regressed to `Sort not supported` during this phase —
  caught by a spec written for exactly that — and now falls back.

Phase 22 kept both limits and added a third (all-fixed-width keys), after
measuring that the passes only win where a comparison itself is expensive.

### Two variable-length keys encode rows instead of gathering (Phase 24)

The Phase 21/22 pass path re-sorts by each key and gathers that key through the
current order (`Arrow.take`), and a gather of a string column copies the strings.
With two variable-length keys that means paying twice for the copy the output
already pays once — the aggregate table in §14 shows it as 293–367 ms where one
key alone is ~110 ms.

`SortEngine` now encodes the keys into `arrow-row` bytes once and sorts those
(`row_encoded_indices`), which is exactly what Polars does by default
(`arg_sort_multiple` → `_get_rows_encoded` → `argsort_multiple_row_fmt`), so the
decision has an upstream precedent rather than an invention behind it. The format
is not new to Prism either: `Arrow::RowConverter` already backs `Prism::RowKeys`
for joins, `distinct` and `group_by` keys. Per-key direction and null placement
are encoded into the bytes by `Arrow::SortField` options, so `memcmp` order is the
requested order; equal bytes mean equal keys and the index breaks the tie, which
keeps Prism's "ties keep input order" contract.

`strategy` is the decision table and is public so the spec can pin it — `:single`,
`:bounded`, `:row_encoded`, `:passes`, `:chain` — because each branch is a
measurement rather than a preference. The rule is two or more variable-length keys,
and both sides of it are in the paired table (two prebuilt binaries interleaved
over three rounds, best of five, 1e6 rows):

| scenario | Phase 22 paths | row encoded | speedup |
| --- | ---: | ---: | ---: |
| `sort_by(Utf8, Utf8)` | 519.4 ms | 377.9 ms | 1.37× |
| `group_by(Utf8, Utf8)` | 615.7 ms | 485.1 ms | 1.26× |
| `sort_by(Utf8, Int64)` (one variable key) | 451.4 ms | 441.0 ms | unchanged |
| `sort_by(Int64, Int64)` (fixed width) | 416.8 ms | 419.8 ms | unchanged |
| `top_n(10, Utf8, Utf8)` (bounded) | 154.3 ms | 154.4 ms | unchanged |

One measurement trap worth recording: a first pass at this comparison ran the two
builds once each, in sequence, and showed row encoding *losing* by 20% on scenarios
its code path never touches. Two prebuilt binaries interleaved over rounds is the
only shape that survives machine drift here.

### A single nested key sorts; the dependency owns that path (Phase 23)

`group_by(col("s"))` on a struct column raised `Sort not supported for data type
Struct(...)`. The gap was the sort, not the key: `distinct` and `n_unique`
already key structs through the `arrow-row` encoding, and a *multi-key*
`group_by` with a struct key worked, because `lexsort_to_indices` builds a
`make_comparator` chain for two or more columns. One column is different: the port
forwarded it to `sort_to_indices` unconditionally, and that dispatch has no
struct, map, decimal, interval or union arm.

That guard is a port bug, not an Arrow rule. Upstream `arrow-ord` 60.0.0 gates
the fast path — `if columns.len() == 1 && can_sort_to_indices(dtype)` — and
otherwise falls through to its `LexicographicalComparator`, so one struct key
sorts there. Filed as [`shard_issues/arrow-cr.done.2.md`](../shard_issues/arrow-cr.done.2.md)
with the reproducer and the wider dispatch gap (upstream's `can_sort_to_indices`
also admits decimal and interval primitives, which the old arms did not).

Two steps, in this order:

1. **Prism worked around it** (`2125335`) with `SortEngine.comparator_sort`, which
   sorted the index array itself and tie-broke by position. Nothing under `lib/`
   changed.
2. **`arrow-cr` `3023eac` fixed it** — `can_sort_to_indices?` ported,
   `lexsort_to_indices` gated on it, decimal and interval primitives added to the
   dispatch — so the workaround and `per_key_sortable?` are both deleted and
   `SortEngine` now asks `Arrow.can_sort_to_indices?` when choosing the multi-key
   shape. There is no parallel dtype dialect left in Prism, which is the point:
   `arrow-cr` owns Arrow semantics (§1).

Deleting the workaround also improved the bounded path, because the dependency
bounds where the workaround did not: one struct key over 1e6 rows costs 405.1 ms
for the full order and 18.5 ms for `limit: 10`, so `top_n(10)` on such a key now
selects instead of sorting everything. `Arrow.partition` already falls back to the
same comparator for struct keys (as upstream `find_boundaries` does), so
`group_by` works end to end; the emitted keys are the original values, and
grouping still canonicalizes float key columns first (Phase 17).

The specs written against the workaround stay, now pinning the dependency's path
from outside: `SortEngine` for a single unsortable key with and without a bound,
`DataFrame#sort_by`/`top_n` on a single struct key in both directions,
`group_by` on a single struct key where the group count must equal what `distinct`
reports, and a decimal pair (`SortEngine` under both null placements, `group_by`
on the key) for the second dtype family.

### The sort strategy is chosen by dtype, and `group_by` shares it (Phase 22)

Phase 21 sent every unbounded multi-key sort down the pass path, which was right
for the frame it was measured on (`Utf8` + `Float64`) and wrong for others. The
chain's cost is per comparison, so it wins whenever a single comparison settles
the order — the usual case for fixed-width keys. The passes' cost is one full
sort per key, which only pays when a comparison has to walk bytes. Measured per
dtype (best of five, 1e6 rows):

| keys | chain (ms) | passes (ms) |
| --- | ---: | ---: |
| `Utf8` (4 values) + `Int64` | 877 | 293 |
| `Utf8` (1e3 values) + `Utf8` | 1146 | 367 |
| `Utf8` (4 values) + `Float64` | 911 | 329 |
| `Int64` (1e5 values) + `Float64` | 224 | 301 |
| `Int64` (1e3 values) + `Int64` | 277 | 248 |
| `Float64` (4 values) + `Float64` | 325 | 257 |

Fixed-width keys land within ~15% either way, so they keep the chain;
`expensive_to_compare?` selects the pass path for `Utf8`/`LargeUtf8`/`Utf8View`,
`Binary`/`LargeBinary`/`BinaryView` and list types — but not `FixedSizeBinary`,
which compares fixed bytes.

The dispatch moved out of `DataFrame#sort_indices` into `Prism::SortEngine`, which
turns a list of `Arrow::SortColumn`s into indices, so `GroupBy`'s key sort is now
the same sort rather than a parallel one. That mattered: `GroupBy` called
`Arrow.lexsort_to_indices` directly, so a two-key group-by paid the chain for its
entire key sort. Paired before/after, same 1e6-row frame, minutes apart:

| scenario | before (ms) | after (ms) | speedup |
| --- | ---: | ---: | ---: |
| `group_by(region, user_id)` | 1178.8 | 528.7 | 2.2× |
| `group_by(region, qty, user_id)` | 1493.3 | 843.8 | 1.8× |
| `group_by(user_id, price)` (fixed width) | 520.4 | 514.6 | unchanged |
| `group_by(user_id)` (one key) | 179.2 | 182.1 | unchanged |

Groups and group order are unchanged by construction: the passes return the
identical indices, and those indices are what `Arrow.partition` turns into the
contiguous ranges the vectorized aggregates reduce. `spec/prism/sort_engine_spec.cr`
pins each strategy to `Arrow.lexsort_to_indices` on the same input — per dtype
family, ties, nulls, a bounded window and the struct fallback — so a later
strategy change cannot quietly split a group.

### The eager API gets the bounded sort as a verb (Phase 20)

`sort_by(...).head(n)` is two eager verbs, and the first cannot see the second:
it sorts every row and gathers all of them, so `head` trims a frame that was
already copied in full. The plan path had this solved since 9d, but only because
`Plan::Sort` + `Slice` reach `DataFrame#sort_by_slice` together.

Deferring the sort to first access would fix the cost and turn the eager surface
into a lazy one, which §14 closes: eager verbs execute when called. So the fix is
an explicit verb — `DataFrame#top_n(count, *keys, order: :desc, nulls: :last)` —
that resolves keys through the same `resolve_sort_keys` as `sort_by` and lands in
`sort_by_slice(keys, 0, count)`.

`order: :desc` is the default because the name means "largest", matching Polars'
`top_k` and dplyr's `top_n`; `sort_by` keeps its ascending default, and the two
verbs differ only in where they start. Specs pin `top_n` to
`sort_by(...).head(count)` across null placement, direction, several keys and
`SortKey`s, clamping, zero rows and the typed-frame round trip, so the fast path
cannot drift from the obvious one.

Measured (`bench/main.cr`, 1e6 rows, best of 5): `top_n(10)` 7.7 ms against
193.7 ms for `sort_by + head(10)`, which is what the lazy spelling already cost
(7.6 ms).

### A pinned window bounds the sort, not just the gather (Phase 18)

`DataFrame#sort_by_slice` already gathered only the window, but it called
`Arrow.lexsort_to_indices` with no `limit`, so the sort still ordered every row:
`arrow-cr` accepted a `limit` and only truncated the result *after* a full sort.
That half is fixed upstream (`arrow-cr` `5b4b958`: a bounded `limit` selects with
`partial_sort`, with the full sort as the fallback for a limit that covers most
of the input), and Prism now passes it.

`sort_by_keys` computes the window first and hands the sort `offset + count`:

- the bound is capped at the row count (`count` is clamped to the rows left
  after `offset`), so the output is unchanged — the bounded prefix *is* the
  prefix a full sort produces, tie-break included — and a window past the frame
  stays an empty result instead of overflowing the `Int32` cast the sort takes
  (`sort_by_slice` now carries the window in `Int64` for that reason);
- the sort still runs for an empty window, because resolving the keys is what
  rejects a bad column; returning early would swallow `ColumnNotFound`.

Paired before/after on the same 1e6-row frame (§14 numbers, `docs/benchmarks.md`):

| scenario | before | after | speedup |
| --- | ---: | ---: | ---: |
| `sort_by(qty)` → `head(10)` | 81.9 ms | 10.1 ms | 8.1× |
| `sort_by(qty desc, price)` → `head(10)` | 80.4 ms | 3.1 ms | 26× |
| `sort_by(qty)` → `slice(500_000, 10)` | 80.0 ms | 49.7 ms | 1.6× |

A mid-frame window is the case the bound cannot help: `offset + count` is half
the frame, so most of the selection is still paid. Windows near either end are
where it pays.

### Nested keys canonicalize their float children (Phase 17)

`RowKeys.canonical` reached floats only at the top level and inside dictionary
values; a struct, list, fixed-size list or map key kept `totalOrder` bits, so
`{NaN}` never matched `{NaN}` and `{0.0}` never matched `{-0.0}`.

The containers are now rebuilt around a canonicalized child, keeping offsets,
nulls and dtype: a struct from its columns, a list from `(field, offsets, values,
nulls)`, a map from its entries. A child that needs no change comes back as the
same object, so a key with no float children still copies nothing — the identity
case is asserted in the specs.

Two implementation notes that cost real debugging time:

- **Bind the child once.** `#values`/`#columns` are not guaranteed to hand back
  the same object on a second call, so comparing a canonical child against a
  fresh call reports "changed" for an untouched child.
- **Write the guard as an `if` block.** Inside the `forall O` helper,
  `return array unless values.same?(original)` returned even after the condition
  had evaluated false; the explicit `if` form behaves.

List views (`list_view`, `large_list_view`) go through the same path: their
construction does preserve offsets, sizes and dtype, so they are rebuilt around
a canonicalized child rather than left on `totalOrder` floats. The one remaining
top-k gap is upstream and written up as
[`shard_issues/arrow-cr.done.1.md`](../shard_issues/arrow-cr.done.1.md).

### Eager grouping prunes what it does not read (Phase 16)

A group-by emits keys plus aggregates, so every other column in the frame is dead
weight. `GroupBy.execute` now computes the pruning set first —
`GroupBy.required_columns(keys, aggregates, columns)`, the union of the keys'
columns and the aggregates' operands, in frame order — and projects the frame
down to it before `to_arrow`, the key sort and the row gather. The degenerate
case (a key-only aggregation such as `count_all` over the key) prunes to the key
columns; an empty set keeps the frame, because `select` needs at least one.

Measured on a 52-column, 200k-row frame with 1e5 groups and two aggregates:
**252.6 ms → 20.2 ms** best of five, and 256.4 → 20.9 median. The remaining cost
is the sort plus gathering the three columns the aggregation reads. Frames no
wider than their aggregation are unaffected, because there is nothing to prune.

### Vectorized grouped aggregation (Phase 15)

`Prism::GroupedAgg` replaced the per-group loop. Before, an aggregate was evaluated
per group: a batch slice, an `EvalContext`, a `Series`, a length-1 array and one
`Arrow.concat` piece, ~2–4 µs per group. Now the operand expression is evaluated
**once** over the whole sorted batch — shared between aggregates that name the
same operand — and one walk over it fills one result array:

| Aggregate | Kernel |
| --- | --- |
| `count` | popcount of the group's sliced validity buffer |
| `count_all` | the range length |
| `first`, `last` | one `Arrow.take` of the group-start / group-end rows |
| `sum`, `mean` | one fold per group (wrapping integers, IEEE floats) |
| `min`, `max` | one fold per group (IEEE total order for floats, `bool_and`/`bool_or` for booleans, byte order for strings) |
| `n_unique`, `std`, `variance`, `median` | the per-group Arrow kernel, from the already-evaluated operand, into one result array |

This is Polars' split, taken from the same place Polars takes it. In its
`GroupsType::Slice` path (`polars-core/frame/group_by/aggregations`),
`agg_first`/`agg_last` collect the group boundary indices and do a **single**
`take`, `agg_valid_count` counts set bits in the group's validity `BitMask`, and
the numeric aggregates either use a rolling kernel or fall back to a per-group
`_agg_helper_slice` that **preallocates** the output — which is exactly the shape
of the `n_unique`/`median`/`std`/`var` tier here. Polars' per-group fallback is
fast in a way Crystal cannot be (a Rust `par_iter` over slices, no per-group
allocations), which is why the fold-per-group kernels are one Crystal loop rather
than a call per group.

Reduction semantics stay Arrow's, so a grouped result equals the kernel
applied to
the same rows: nulls are skipped and an all-null group is null, integer sums wrap
(`&+`), and float extremes compare in IEEE total order — `-0.0` below `0.0`,
every NaN above `+inf` — matching `Arrow.min`/`max`'s `total_cmp`. Two shapes keep
the old per-group expression evaluation on purpose: an operand that contains an
aggregation (`col("a").sum.mean`, which has no defined cross-group meaning), and
a dtype `Series#min` itself rejects, so the error message a user sees is still the
one `Series` raises.

Measured with the same harness, best of five, on `group_by("user_id")` over the
1e6-row frame (1e5 groups):

| step | before (ms) | after (ms) |
| --- | ---: | ---: |
| `lexsort_to_indices` on the key alone | 118 | 151 |
| `group_by` + `count` | 419 | 235 |
| `group_by` + one `sum` | 326 | 235 |
| `group_by` + three aggregates | 544 | 237 |
| `group_by` + `n_unique` | 469 | 329 |
| `distinct` on the same keys (one hash pass) | 61 | 58 |

One aggregate and three now cost the same, which is the point: the aggregate
layer stopped being where a group-by spends its time. The floor is the sort plus
the `take_record_batch` that gathers every column, so **column pruning in eager
`group_by`** is the next item rather than another aggregate optimisation.
`n_unique` remains the one visibly-above-floor aggregate, because distinctness
per group is a hash pass per group rather than a fold.

### Where we deliberately differ from Arquero

Arquero's deferred `BitSet` mask makes eager `filter` free, but every subsequent
operation — and every edge — must honor the mask. That is a lazy engine wearing
eager clothes. Our split is explicit: eager verbs materialize (Arrow's
`filter_record_batch` semantics, documented), and `LazyFrame` is where work is
deferred and pushed into the Parquet reader. The benchmarks settled the question
they were meant to settle: a half-frame `filter` over 1e6 rows is 53 ms and a
projection is zero-copy, so filter-dominated workloads are not the bottleneck
(see [`docs/benchmarks.md`](../docs/benchmarks.md)).

### Benchmarks (Phase 9d)

`make bench` runs [`bench/main.cr`](../bench/main.cr) over one 1e6-row frame;
scenarios, numbers and the reading of them live in
[`docs/benchmarks.md`](../docs/benchmarks.md). Headlines, from the latest run
(Apple M4, Crystal 1.22.2, best of five; the machine was loaded, so every
absolute is ~1.3–1.5x an idle run and only the within-run comparisons matter):

| Path | Time |
| --- | ---: |
| `filter` on half the rows | 50 ms |
| `select` / `to_arrow` (one chunk) | 0 ms (same buffers) |
| `sort_by` one key / two keys | 212 ms / 1134 ms |
| `sort_by` + `limit 10`, eager / window gathered | 318 ms / 153 ms |
| `group_by` 4 keys / 1e5 keys | 263 ms / 293 ms |
| `distinct` / `n_unique` on 1e5 keys, before / after row keys | 163 / 144 ms → 80 / 69 ms |
| join 1e6 → 1e5 | 309 ms (219 ms in the idle run; row keys bought 284 → 219) |
| Parquet read all / 2 of 4 columns / `limit 100` | 139 ms / 83 ms / 4 ms |
| Parquet predicate, unclustered / clustered | 176 ms / 224 ms (285 ms unfiltered) |
| Lazy scan+filter+select vs eager | 159 ms vs 187 ms |

What they decide:

- **A pinned slice gathers only its window** (`DataFrame#sort_by_slice`, wired
  into `Plan::Sort#execute`): `sort + head(10)` costs 153 ms through the plan
  against 318 ms for eager sort-then-trim, and the gap is the 1e6-row copy the
  eager path still makes. The sort itself is still `O(n log n)` — a bounded-heap
  top-k is an `arrow-cr` kernel this port does not have, not a Prism change.
- **`group_by` is no longer dominated by its aggregates** (Phase 15): 4 keys and
  1e5 keys now cost about the same as the sort that precedes them, because one
  pass reduces every group. See *Vectorized grouped aggregation* above for the
  before/after decomposition.
- **`arrow-row` was worth it, and mostly for `distinct`/`n_unique`.** Those were
  sort-bound at 163/144 ms and are now 3.0x faster (54/48 ms); the join improves
  1.3x, because a 1e6-row encode, probe and gather is not dominated by key
  hashing. The "before" numbers also showed it was not the pipeline's
  bottleneck, which is why it waited for the `arrow-cr` port rather than being
  hand-rolled locally.
- **Predicate pushdown depends on the data, not the optimizer.** On unclustered
  columns the row filter costs more than it saves (155 ms vs 117 ms) because no
  row group can be skipped; on a clustered column it saves 30–45%. Worth
  documenting for users rather than optimizing here.
- The copy-count check stays a spec ("a projected `select` is the same
  buffers"), not a counter: Crystal has no per-operation allocation hook, and
  `GC.stats` deltas are too coarse to attribute.

**Follow-up probe (post-Phase 12), deciding the hash-grouping question.** A
separate probe decomposed one 1e5-key group-by on the same frame, best of five
(that run was under load, so compare ratios rather than absolutes):

| Step | Time |
| --- | ---: |
| `lexsort_to_indices` on the key alone | 35 ms |
| `sort_by(key)` (lexsort + take of 4 columns) | 183 ms |
| `group_by` + `count` only | 403 ms |
| `group_by` + one `sum` | 508 ms |
| `group_by` + three aggregates | 1005 ms |
| `distinct` on the same keys (row-keyed) | 91 ms |

The sort a hash table would remove was under 4% of that total, so hash-based
grouping was declined at the time: it would have given up contiguous group views
and deterministic ordering for ~4%. What the probe *did* show was where the time
went — ~4 µs per group for `count`, ~2.5 µs per additional aggregate, against
`distinct`'s single hash pass over the identical keys — and that is what Phase 15
removed. The same probe re-run after it (see *Vectorized grouped aggregation*)
puts one aggregate and three at the same 235 ms, so the aggregates are no longer
the cost, and hashing would now trade the sort for a per-group gather: the exact
work vectorization deleted. Declined a second time, with a sharper reason.

## 15. Risks and open questions

| Risk | Mitigation |
| --- | --- |
| `Expr#==` returning `Expr` silently breaks `should eq` | Documented; specs use `same_as?`; a spec asserts every `Expr` comparison helper |
| `&` precedence mis-parses user expressions | `.and`/`.or` provided; docs lead with the parenthesised form |
| `arrow-cr`/`parquet-cr` are young; a kernel may be missing or wrong | Never patch `lib/`; reproduce, file upstream, document the workaround in this plan |
| Multi-chunk frames complicate every verb | Element-wise verbs are chunk-agnostic by construction; ordering verbs materialize |
| Group-by via sort is O(n log n) | Measured twice: the sort was 35 ms of a 1005 ms 1e5-key group-by before vectorization, and after it the sort plus the row gather *is* the floor while the aggregates are nearly free (§14). The `O(n log n)` sort is the price of the contiguous ranges that make the single pass possible, and a hash path was measured and declined twice |
| Typed-schema macro complexity | Isolated in Phase 8 with its own spec file; API is additive |
| Users expect Kotlin-style typing through every verb | §4.1 states the boundary limit up front; `S.from_dataframe` documented as the re-entry point |
| Out-of-range literal vs a narrow column raises instead of folding | Polars rewrites such comparisons to a constant. Constant folding is Phase 7 work; documented in §8.2 |
| NaN join keys never match | **Fixed** by the `arrow-row` encoding (§14): NaNs encode canonically and match. Pinned by a join spec |
| Floats keyed by `totalOrder` bits would split `-0.0`/`0.0` and NaN payloads | `RowKeys.canonical` normalizes float key columns before encoding (Polars `canonical_f64`); `join`, `distinct` and `group_by` specs pin that they agree |
| Proving joins/distinct need hashing | Settled: Phase 9 benchmarks showed `distinct`/`n_unique` were sort-bound, and `arrow-row` (option B) landed in `arrow-cr`; §14 records the measurements |
| Compile times grow with `require` graph | Entry point requires everything; measure and split with `require`-level shards if it regresses |

**Open questions** (decide in-phase, record here):

- ~~Should `DataFrame#[]` accept a `Range`/`Slice` for row slicing, or keep rows
  out of `[]` entirely?~~ Decided in Phase 12: `df[range]` slices rows and
  `df[[names]]` projects columns, so `[]` is "pick part of the frame" while
  `df["name"]` stays a `Series`. Bounds clamp rather than returning `nil`,
  because a frame is always a frame (C22 records the dispatch trap).
- Null-key policy default for `group_by` on `Utf8` vs numeric columns: one
  policy or per-dtype defaults? (Phase 4)
- ~~`n_unique` on floats: use Arrow total order (NaN payloads distinct) or
  IEEE-equality grouping?~~ Decided in 9d: float keys are canonicalized like
  Polars' `canonical_f64`, so every NaN is one key and `-0.0`/`0.0` are one key.
- Join suffix scheme: `_right` vs `_y` vs error. (Phase 5)

## 16. Definition of done

A feature is done only when all of the following hold, committed as **one**
atomic commit:

1. Public API implemented, documented in code comments and, if user-facing,
   in `README.md` / `docs/architecture.md`.
2. Specs cover the happy path, null handling, dtype behaviour, and error paths;
   a misspelt-column spec raises `Prism::ColumnNotFound`.
3. `make lint` and `make test` pass.
4. This plan's phase checklist and **Where we are** block are updated.
5. Any intentional divergence from the Arrow/Parquet semantics is recorded in
   §7 or §8 (or in `docs/architecture.md`).
6. No changes inside `lib/`.

### Commit message

```text
feat: <phase area> <what now works>

- bullet: what changed and which files
- bullet: semantics decisions or divergences
- gates: make lint + make test green
```

Use `feat:` / `fix:` / `docs:` / `chore:` / `perf:` / `test:`. Name the phase
in the body (e.g. `Phase 3`). Keep it resumable from the log alone.

---

## 17. Deferred work

Every gap noticed during a phase, with the phase that closes it. Nothing here is
forgotten; if an item becomes urgent, it moves up rather than disappearing.

| Item | Deferred because | lands in |
| --- | --- | --- |
| Projection pruning through joins | needs output-name → side mapping for suffixed columns | 9d (done) |
| Slice pinned to `Sort`/`GroupBy`/`Distinct` | scan pushdown covered the common case first | 9d (done) |
| Physical top-k for a pinned slice | gather half in 9d; sort half needed an `arrow-cr` fix (`5b4b958`, filed as `shard_issues/arrow-cr.done.1.md`), now wired up | done (Phase 18) |
| `arrow-row` key encoding for joins/distinct | blocked on the `arrow-cr` port | 9d (landed; see §14) |
| Decimal arithmetic | kernels grow precision, so a per-op result dtype is needed | post-v0.1 (done) |
| Out-of-range literal folding | raising is safe, folding is Polars parity | 9c (done) |
| Nested list/struct/map in `Values` | needed a recursive `Value` alias — legal through `Array`/`Hash`, corrected the earlier assumption | post-v0.1 (done) |
| `LazyFrame` missing verbs | Phase 7 covered the planner's needs | 9b (done) |
| `Series#is_null`/`fill_null`/`cast`/`==` | verbs cover the same ground today | 9b (done) |
| Plan-level CSE | per-chunk memoization already removes the recompute | 9b (only if measured) |
| Display layer | not needed to validate semantics | 9a (done) |
| Repository folder + GitHub rename | owner-gated | 10 |
| `group_by(k).sum/mean/count/min/max/median/std/var/n_unique(*cols)` (RedAmber-derived one-call aggregates) | `aggregate(name: expr)` already covers the semantics; this is ergonomics, and it needs a naming rule (input name, Polars-style) | 12 (done) |
| `sort_by("-col")` descending shorthand (RedAmber) | `order: :desc` covers it; the `-` prefix is Ruby sugar and makes a leading-dash column name unreachable in shorthand | 12 (done) |
| `slice(1..3)`, `df[1..3]` rows, `df[["a","b"]]` columns (RedAmber indexing) | `slice(offset, count)` / `select(...)` cover it; accepting `Range`/arrays closes the §15 question below | 12 (done) |
| `remove(expr)`, the inverse of `filter` (RedAmber) | needs its own null rule — keep rows where the predicate is false **or** null, which is not `filter(pred.not)` | 12 (done) |
| Boolean-mask filtering: `df.filter(series > 10)` (RedAmber) | needs elementwise `>`/`<`/`>=`/`<=` on `Series` first; only `==` existed | 12 (done) |
| Hash-based grouping | the stated gate was "only if a benchmark shows grouping dominating"; a probe put the key sort at 35 ms of a 1005 ms 1e5-key group-by, so hashing would buy ~4% for the group views and deterministic order | 12 follow-up (measured, declined) |
| Vectorized per-group aggregation | the real cost is per group (~4 µs for `count`, ~2.5 µs per extra aggregate at 1e5 groups); it needs one kernel across all groups instead of one slice per group, which is a redesign of the aggregate layer | 15 (done) |
| Column pruning inside eager `group_by` | after Phase 15 the aggregates are nearly free, so the key sort and the full-width `take_record_batch` are the floor; the planner prunes for lazy pipelines but the eager verb still gathers every column | 16 (done) |
| Typed row structs: `define_schema` generating `S::Row` so rows are nominal | only meaningful for a declared schema, and nested fields would still be containers (§10 "Why `Values` returns containers") | 13 (done) |
| Interval materialization: `Value` had no month/day/nano member, so interval columns could not reach `to_a`/`rows`/display | it needed a value shape for all three Arrow units; `Arrow::IntervalValue` is that shape, so no new type was introduced | 14 (done) |
| Dictionary-encoded float keys were compared by value but not canonicalized | the values are what gets encoded, so canonicalizing them in place keeps the dictionary dtype and makes keying agree with plain float columns | 14 (done) |
| `concat` nullability union | closed in Phase 65: `SchemaDiff.union` widens the flags and `DataFrame.new` restamps a stricter batch, so a nullable chunk no longer has to be built by hand | 65 (done) |
| Floats nested inside list/struct/map key columns are still `totalOrder` | reaching a float child means rebuilding the parent layout; nested key columns are rare and the limit is documented in `Prism::RowKeys` | 17 (done) |
| Crystal's stdlib `CSV` as the lexer for `read_csv` | measured (Phase 32): stdlib lex + builders was 1.4–2.2x faster than `arrow-cr`'s reader on 1e6×4, and writes no faster, but the typed half is arrow-cast's parsers (dates, times, timestamps, durations, intervals, decimals) and `CSV.parse` materialises every cell where `arrow-cr` streams batches. `batch_size` was ruled out as the cause. Filed as `shard_issues/arrow-cr.done.4.md` and fixed upstream in `fab3c36`; the reader is now 0.62–0.66x of the stdlib path, so a second reader inside Prism stays declined | closed |
| Polars' `extra_columns='ignore'` / `missing_columns='insert'` for `read_csv(schema:)` | both silently accept a schema that does not match the file (ignore a column, or invent one full of nulls). Prism raises instead; a caller who wants either behaviour has not appeared | when a caller hits it |
| `fill_null` a dictionary column with a value | `Coerce.fillable?` keeps a value from crossing families, and the fill kernel needs equal dtypes, so a dictionary column is skipped (frame-wide) or refused (named) rather than decoded, filled and re-encoded; cast the column to its value type, fill, and cast back | when a caller needs it, or when the kernel grows a dictionary arm |
| `fill_null(strategy:)` on a dictionary, list, struct or map | the forward/backward kernels cover the primitive, string and binary layouts only; Prism raises a `DtypeError` naming the column rather than leaving holes silently | when the kernel gains the container arms |
| `overflowing: true` on a decimal-to-integer pair | the kernel covers the primitive numeric widths; `arrow-cr` records `DecimalToIntegerMixin::ToInteger` wrapping as a follow-up, so a decimal pair follows `strict` | when the kernel gains the decimal arm |
| Integer division by zero raises instead of yielding null | Polars' `floordiv`/`mod` return null; `arrow-cr`'s checked kernels raise `Arrow::ArrowError: Divide by zero error`, and `Binary#nullable?` relies on that to claim a non-null operand pair gives a non-null result. Aligning would mean an upstream kernel change (or a Prism-level null-on-zero), not a local patch | if a caller wants Polars' null, or if `arrow-cr` changes it |
| A millisecond duration materializes 1000x too small | `arrow-cr`'s `as_duration_with_data_type` scales `.millisecond?` like `.microsecond?` (`shard_issues/arrow-cr.6.md`). Prism scales the value itself in `Values.duration_value` rather than patching `lib/`; the four units are pinned by `spec/prism/values_spec.cr` | when `arrow-cr` fixes it (delegate back to `value_as_duration`) |
| `group_by` key and aggregate fields stay nullable even when the operand cannot be null | closed in Phase 45: `Agg#nullable?` and `GroupBy#result_schema` use the same expression rule, and `null_keys: :drop` makes a key non-null | 45 (done) |
| Polars' `limit:` on forward/backward fill (`forward_fill(limit=n)`) | the `arrow-cr` kernels have no limit parameter — neither do the pinned C++ `FillNullForward`/`Backward` — so a bounded fill would be a Prism-side pass over the filled column, i.e. a second copy to save nothing on the whole-column case | when a caller wants a bounded fill |

RedAmber's headline ergonomic is **bare column names inside blocks**
(`slice { carat > 1 }`), which works because Ruby `instance_eval`s the block
against the frame. Crystal dispatches statically, so an untyped frame cannot
resolve `carat`; `with obj yield` would need the columns as methods on a known
type, which is exactly what the typed frames give (`typed.filter(&.active)`).
Recorded here so nobody plans around copying it.

Deliberately **not** planned: Arquero-style deferred `BitSet` filters (§14),
hash-based grouping (§12 C5, measured and declined — §14), and a `vstack` alias
for `concat` (§12 Phase 5).

## Appendix A — the original proposal

Retained verbatim so future sessions can see which parts of the sketch were
adopted, which were reshaped, and why. The mapping to the worked design is in
[§7](#7-deviations-from-the-proposed-sample-api).

```crystal
require "arrow"

df = Arrow::DataFrame.from_arrow(record_batch)
df = Arrow::DataFrame.read_parquet("data/sales.parquet")

adults = df.filter { col("age") >= 21 }

sales_summary = df
  .filter { (col("status") == "completed") & (col("price") > 10.0) }
  .select("order_id", "region", "price", "quantity")
  .with_column("total_amount") { col("price") * col("quantity") }

regional_stats = df
  .group_by("region", "category")
  .aggregate(
    total_revenue: col("total_amount").sum,
    avg_price:     col("price").mean,
    order_count:   col("order_id").count
  )
  .sort_by("total_revenue", order: :desc)

optimized_result = df.lazy
  .filter(col("created_at") >= Time.utc(2026, 1, 1))
  .select("user_id", "department", "salary")
  .group_by("department")
  .aggregate(mean_salary: col("salary").mean)
  .collect

Arrow.define_schema UserSchema,
  id: Int64,
  name: String,
  active: Bool,
  salary: Float64

typed_df = UserSchema.from_arrow(record_batch)
active_salaries = typed_df.filter { col(&.active) }.select(&.salary)
```

Proposed layering, all retained: expressions → verbs → lazy plan → optional
compile-time schemas. Two claims from the sketch are corrected in §7 and
`docs/architecture.md`: `filter`/`select` are not both zero-copy, and the
C-ABI/CFFI handoff is `arrow-cr`'s concern, not this library's.
