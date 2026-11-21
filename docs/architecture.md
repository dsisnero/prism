# Architecture

`Prism` is a thin, opinionated layer over `arrow-cr` and `parquet-cr`. It adds
three things those shards do not have: a multi-chunk table type, an inspectable
expression language, and a query plan that can push work into Parquet readers.
Everything else — types, kernels, encodings, file formats — belongs to the
dependencies.

## Layering

```text
  user code            df.filter { (col("a") > 1) & (col("b") == "x") }
                              |
  verbs                DataFrame#filter, #select, #group_by, #join, ...
                              |
  expressions          Expr AST -> dtype(schema) / eval(batch)
                              |
  kernels              Arrow.filter_record_batch, take_record_batch,
                       lexsort_to_indices, partition, cast, add/mul, aggregates
                              |
  storage              Array(Arrow::RecordBatch) + Arrow::Schema
                              |
  IO                   parquet-cr: ArrowWriter, ParquetRecordBatchReaderBuilder
```

Each layer only knows about the one below it. Verbs never touch Parquet; the
lazy optimizer never touches buffers.

## Type map

| Prism | Representation | Notes |
| --- | --- | --- |
| `DataFrame` | `Array(Arrow::RecordBatch)` + `Arrow::Schema` | Arrow has no table type |
| `Series` | `Array(Arrow::ArrayBase)` + name + `Arrow::DataType` | 1-D column, one chunk per batch |
| `Expr` | immutable AST (abstract struct) | typeable without data |
| `GroupBy` | `DataFrame` + key names + options | executes on `aggregate` |
| `LazyFrame` | plan node tree | nothing read until `collect` |
| `Schema` (typed) | macro-generated struct | `define_schema` |
| `RowHash` | `Hash(String, Value)` | one materialized row, column order kept |
| `S::Row` (typed) | macro-generated struct | nominal row for a declared schema |
| `Value` | recursive alias: scalars (including `Time`, `Time::Span`, `BigDecimal`, `Arrow::IntervalValue`) and `Array(Value)` / `Hash` containers | nested and interval columns materialize at the row edge |

There is no `Prism::DataType`. Data types are `Arrow::DataType` values, schemas
are `Arrow::Schema` values, and columns are `Arrow::ArrayBase` values. This is
deliberate: any conversion layer would be a second dialect to keep in sync, and
it would tax every interop path.

## Chunking

A `DataFrame` holds one or more batches that all share a schema. Chunking is
preserved or destroyed on purpose:

| Operation class | Chunking | Cost |
| --- | --- | --- |
| `select`, `filter`, `with_column`, `cast`, `drop`, `rename` | preserved (map per batch) | no concatenation; untouched buffers shared |
| `sort_by`, `group_by`, `distinct`, `join`, `concat` | collapsed to one batch | `Arrow.concat_batches` |
| `head`, `tail`, `slice` | trims leading/trailing chunks | `RecordBatch#slice` is a view |
| `to_arrow` | collapses | one allocation |

`#each_batch` exposes the chunks for streaming and `#to_arrow` collapses; users
choose. Zero-column and empty frames are legal; `Arrow.concat_batches` handles
both (it sums `num_rows` for an empty field list and returns
`RecordBatch.new_empty(schema)` for an empty chunk list).

## What stays in Arrow, and where it stops

The rule: **data stays in Arrow buffers until an edge forces materialization.**
Kernels belong to Arrow; this library's job is to not add copies.

### Edges (allowed to allocate)

| Edge | Why |
| --- | --- |
| `Series#to_a`, `Series#each`, `Series#[]` | Crystal values are not Arrow buffers |
| `DataFrame#rows`, `#row`, `#each_row` | one hash per row; one chunk of values at a time |
| `S::Frame#rows`, `#row`, `#each_row` | same, into the declared row struct |
| `Series#to_arrow`, `DataFrame#to_arrow` | one contiguous array; concat when chunked |
| `DataFrame#to_s` | formatting needs per-value strings |
| file writers | encoding walks values |
| `filter`, `sort_by`, `group_by`, `join` | the output is a different row set |

### Never allocates

- `DataFrame#[]` — a series is a list of references to batch columns.
- `DataFrame#slice` / `#head` / `#tail` — `RecordBatch#slice` adjusts offset and
  length only; `head(n)` and `tail(n)` return `self` when `n` covers the frame.
- `select` / projection — `RecordBatch#project` reuses the columns.
- `Series#size`, `#count`, `#null_count` — summed from chunk headers.
- `Series#sum`, `#mean`, `#min`, `#max` — per-chunk kernel, folded scalars. The
  sum fold uses Crystal's wrapping `&+` for integers, because `Arrow.sum` wraps:
  a checked `+` made a two-chunk `Int16` column raise `OverflowError` where the
  same column in one chunk returned the wrapped total.
- `Series#each_chunk`, `DataFrame#each_batch` — streaming access to what exists.

`Series` holds `Array(Arrow::ArrayBase)` rather than a chunked-array type because
`arrow-rs` deliberately has none and recommends exactly this representation.

A `Series` verb that produces a column rather than a scalar — arithmetic, a
comparison, a negation — is the expression with a different entry point: it builds
one `Binary`/`Neg` node over a temporary frame holding the series (and the other
series, under a fixed `__series_left`/`__series_right` name so a column named like
the pair cannot collide), evaluates it through `DataFrame#with_column`, and takes
the column back. That is what keeps `df["a"] / df["b"]` and `col("a") / col("b")`
from disagreeing about dtype unification, null propagation, integer division by
zero, or the `DtypeError` a string operand raises; the coercion rule lives in one
place, not two. Two series with different chunking are consolidated first, because
equal chunk *counts* do not mean equal boundaries. `sort` returns one chunk (the
row order changed), while `head`/`tail` are views into the existing chunks.

### Rows: two boundaries, one shape

Columns are the primary representation; rows are a convenience at the edge, and
there are exactly two row shapes:

| Boundary | Shape | Why |
| --- | --- | --- |
| Dynamic (`DataFrame#rows`, `#row`, `#each_row`) | `Prism::RowHash` = `Hash(String, Value)` | the schema is runtime data, so the row type cannot be nominal |
| Declared (`define_schema`) | `S::Row`, fields typed `T?` | here the schema *is* compile-time data, so the row can have real accessors |

A generated `S::Row` is possible only because the field list is known at compile
time; `Values.extract` sees an `Arrow::DataType` at run time and must return one
closed type for every frame (that is what keeps `Value` a single alias rather
than an open union of user structs). Fields are nullable because
`define_schema` declares every Arrow field nullable, so a null row value has
somewhere to go. `S::Row.from_hash` re-enters the typed row from the dynamic
one, and `S::Frame#rows` streams chunk by chunk — a column is materialized once
per batch, never the whole frame.

### Memory: what `#to_arrow` costs

`#to_arrow` is the one place a chunked frame becomes one contiguous batch, and it
is where an unwary pipeline pays:

- **One chunk: free.** `Arrow.concat_batches` returns a batch over the existing
  arrays, so the columns are the *same* objects (pinned by a spec). A `Series`
  over one chunk returns that chunk outright.
- **Many chunks: one full copy.** Values and validity buffers for every column
  are concatenated into fresh allocations. A 1e6-row frame of four columns that
  arrived as 1k-row batches allocates a second copy of the whole table (for the
  bench frame, ~24 MB: 8 MB `Int64` + 8 MB `Float64` + offsets/payloads for two
  string columns), and both copies are live until the frame is dropped.
- **Zero rows: an empty batch,** no allocation.

Row-reordering verbs (`sort_by`, `group_by`, `distinct`, `join`, `concat`) call
it, because the output is a different row set anyway. Element-wise verbs never
do. So the way to stay inside one chunk is to read with a large `batch_size`,
and the way to avoid the copy is to consume `#each_batch` in a loop instead of
building a `DataFrame` over many chunks.

### What is actually zero-copy (Arrow's rules, not ours)

- `RecordBatch#slice` and `#project` are **views** — no buffer copy.
- `Arrow.filter` and `Arrow.take` **allocate** new value buffers; they must,
  because the output is a different row set. Untouched columns are not copied,
  which is what `filter_record_batch` exploits.
- `Arrow.concat_batches` allocates.

So `select` on a filter result copies only the selected arrays, and `select`
alone copies nothing. This library adds no copies of its own beyond the edges.

### Why not Arquero-style deferred filtering

Arquero's `filter` returns a `BitSet` mask over shared columns, so it is
effectively lazy without saying so. Every later operation then has to honor the
mask. We keep the boundary explicit instead: eager verbs materialize (Arrow's
semantics), and `LazyFrame` is where deferral and Parquet pushdown live. Revisit
if benchmarks show filter-dominated workloads.

## Expressions

```crystal
abstract struct Expr
  abstract def key : String                                 # canonical form
  abstract def columns : Array(String)                       # referenced names
  abstract def dtype(schema : Arrow::Schema) : Arrow::DataType
  abstract def nullable?(schema : Arrow::Schema) : Bool      # can a value be null?
  abstract def eval(ctx : EvalContext) : Arrow::ArrayBase
end
```

Nodes: `Col`, `Lit`, `Binary`, `Neg`, `Not`, `IsNull`, `IsNotNull`, `Cast`,
`Alias`, `FillNull`, `Coalesce`, `IsIn`, `Agg` and `IfElse`.

- `dtype(schema)` is total and cheap. It is what makes coercion, typed schemas,
  and plan-time schema propagation possible without reading any data.
- `eval` returns a `Datum` (array or length-1 scalar) for a single
  `RecordBatch` (plus optional group ranges), never a whole table. Aggregates
  return length-1 arrays that the group executor broadcasts.
- Expressions have no side effects, so the optimizer may reorder, duplicate, or
  drop them freely.

Numeric coercion lives in `expression/coerce.cr` and is applied before kernels
are called, because Arrow's kernels require matching dtypes. When one side is a
literal, the literal is cast to the column's dtype (matching Polars) instead of
widening the column, so a narrow column is never copied into a wider buffer.

Set membership is one node, `IsIn`, holding a **constant** set encoded once at
construction (`Arrow.array(values)`), so a 12k-element list is one array in the
expression rather than a 12k-term `|` chain. `key` carries the set's length and
a hash of its values instead of the values themselves, which keeps plans,
`explain` and CSE keys short while still distinguishing two sets of the same
size. The node reads only its operand's columns, so predicate pushdown projects
them and nothing else; a null cell yields null unless `nulls_equal: true`,
matching Polars.

`Series#is_in` is the mask form of the same operation and shares
`Prism::Membership` with the node, so coercion, the null rule and the kernel
(`ArrayBase#is_in`, a hash probe since `arrow-cr` `78b0cd4`) cannot drift between
`df.filter(col("x").is_in(set))` and `df.filter(df["x"].is_in(set))`. One kernel
for one operation is the point: Prism has no membership loop of its own.

A dictionary column compares through its **values**: `Membership.target` unifies
the decoded dtypes and the cast decodes each side, which is the same rule the
keyed verbs follow (`Prism::RowKeys` encodes a dictionary's values). Without it,
`col("cat").is_in(["a"])` would report `Dictionary(Int32, Utf8)` vs `Utf8` and
tell the caller to cast one side — advice a set literal cannot take.

Conditionals are one node, `IfElse`, and a chain of them: `Prism.if_else` maps
straight onto `Arrow.zip`, and `Prism.case_when` folds its branches into nested
`if_else` calls with the `otherwise` value at the bottom. A null condition
selects the else branch — `zip` reads a null mask as false, and Polars'
`when/then/otherwise` agrees — so nesting means "first branch that matches" rather
than propagating nulls. Branch dtypes unify through `Prism::Coerce`, which is the
same rule arithmetic uses, and a non-boolean condition is rejected by
`dtype(schema)` before any data is read.

`fill_null` follows the same family rule as literal coercion, through
`Coerce.fillable?`: a replacement fills a column only when the two are in one
family and the value does not narrow (`fill_null(0)` fills integer and float
columns and leaves strings, booleans and lists alone; `fill_null(1.5)` leaves an
integer column alone). `Arrow.can_cast_types` is *not* that rule — it says yes to
an `Int64` into `Utf8` and to a scalar into `List<Int64>`, which is how a
frame-wide fill once turned a null string into `"0"` and a null list into `[0]`.
A named replacement that cannot fill its column raises `Prism::DtypeError`
instead of being coerced. Polars raises for the frame-wide form too; Prism keeps
the documented "every column that can accept the value" and skips the rest, which
is the only way the convenience form works on a mixed frame — the strict path is
the per-column one, and it is strict everywhere (`Series`, `Expr`, named hash).

Boolean `and`/`or` use Arrow's Kleene kernels: a known `false` wins over null in
AND, matching SQL and Polars. Negation is `.not` — Crystal's `!` is a
pseudo-method and cannot be overloaded. `&`/`|` are available but bind tighter
than comparison operators, so operands must be parenthesised.

Comparisons against a literal that cannot fit the column's dtype fold to a
constant: `is_null ? null : constant`. Without that fold the safe cast turns the
overflowing literal into null and every row compares as null. Arithmetic with
such a literal raises instead of nulling rows.

Decimals compare at a common scale and materialize as `BigDecimal`, preserving
scale; decimal arithmetic follows Arrow's Hive rules, with each kernel's result
precision and scale declared in `Prism::Coerce` so the planned and produced
dtypes agree.

Intervals materialize as `Arrow::IntervalValue` (`months`, `days`, `nanos`) for
all three Arrow units: year-month keeps its months, day-time converts its
milliseconds to nanoseconds, and month-day-nano is already that shape. The unit
is not part of the value, so a year-month interval renders as months (`14 mons`)
rather than Arrow's `1 years 2 mons`; cast the column to `Utf8` when the
unit-specific Arrow text is needed. Rows and display therefore stay one closed
type for every frame (§10 of the plan).

The same rule holds for the dtypes `arrow-cr` gained later: a `Utf8View` cell is
a `String`, a `BinaryView` cell is `Bytes`, a run-end encoded column materializes
as its **logical** values (runs expanded, one per row), and `Decimal256` is a
`BigDecimal` at its scale — decoded through Arrow's decimal formatter because an
`I256` does not always fit `Int128`. `Prism::Values` is the one dispatch point for
`to_a`, `rows` and `to_s`, so a dtype it does not know is the only reason a frame
cannot be printed or rowed; the four cases above are the last ones that were
missing. A run-end column is the one dtype that cannot round-trip *exactly*
through Parquet — Parquet has no run-end encoding, so a write widens it to its
values dtype — while IPC carries it.

Literals evaluate to a length-1 `Arrow::Scalar` rather than a broadcast array, so
`col("price") * 2` does not build an n-element array of 2s. Arrow's kernels
reject a union of array and scalar, so `Prism::Kernels` narrows the union and
calls a generic `apply` instantiated per operand pair.

The kernels live in `arrow-cr`; `src/prism/expression/kernel_nodes.cr` holds the
thin nodes over them (`str_length`, the three substring predicates, `str_slice`,
`matches`, `date_part`, `shift`, `rank`). A node adds exactly what the expression
layer needs — a `key`, a `dtype` computed before any data is read, and
`nullable?` — and its `eval` forwards one chunk to one kernel, so there is no
per-row Crystal loop to get wrong. A dictionary operand is decoded to its values
first, because the kernels' `with_values` form (a dictionary *of* lengths, for
instance) is a physical encoding rather than the column a caller means.

Schema-dependent work happens **once per execution**, not once per chunk.
`Prism::TypeCache` resolves output dtypes and coercion targets keyed by
`Expr#key`; verbs build one and share it across every chunk's `EvalContext`.
Polars achieves the same by compiling a physical expression once. The same rule
covers a node that needs to *know* a dtype to decide something: the
out-of-range literal fold reads `operand.dtype(schema)`, never the operand's
array. Probing by evaluating looks harmless for a column reference and is not:
it costs a second evaluation of a computed operand per chunk, and for a node with
per-execution state (`shift`, a strategy fill) it advances that state twice, so
the comparison answers for the wrong rows.

Repeated subexpressions are computed once per chunk. `Prism::Cse` counts canonical
keys across a verb's expressions, and `EvalContext#evaluate` memoizes only the
keys that occur more than once — the same saving as Polars' CSEE without
rewriting the plan.

Almost every expression is element-wise, and its `eval` sees one chunk. Two kinds
of node cannot be. A strategy fill borrows the neighbouring *value*:
`fill_null(strategy: :forward)` takes the last valid one, which may live in an
earlier chunk, and `:backward` may borrow from a later one. A window borrows a
neighbouring *row*: `col("x").shift(1)` reads the row before the chunk's first
one, and `diff` is a shift. A rank borrows *every* row: a value's position depends
on all the others. So a verb also builds one `Prism::EvalState` per call — beside
`TypeCache` and the CSE key set — which the context carries along with the
chunk's position in the frame.

Each node then picks the cheapest shape its neighbour allows:

- **streaming**, when the neighbour is behind: a forward fill's carry is the
  previous chunk's *output*, handed to `Arrow.fill_null_forward` with the current
  chunk; a positive shift's carry is the last `offset` rows, handed to
  `Arrow.shift` as `history + chunk`. One chunk of memory, one kernel call per
  chunk.
- **whole-column**, when it is ahead or everywhere: a backward fill and a negative
  shift cannot know what the next chunk holds, and a rank needs all of them, so
  the operand is evaluated once for the frame, the kernel runs once over the whole
  column, and the per-chunk slices are cached.

A derived batch (a group slice, a sorted batch) has no position, so it is filled
or shifted within itself — two groups are not one column.

`Expr#element_wise?` is the total predicate that says which nodes those are: it
is true for a leaf, and otherwise the conjunction over `children`, so a comparison
against a shift is not element-wise without restating the rule. Pushdown and the
Parquet reader follow it (see the pass list above).

### Nullability is a property of the expression

`Expr#nullable?(schema)` is total, like `dtype`: it answers "can a value this
expression produces be null?" without reading data. It is the **only** rule that
decides a column's `nullable` flag, and `Prism.output_field(expr, name, schema)`
is the only place a field is built from it. Every verb that turns expressions
into columns calls that helper — eager `select`, `with_column`, `cast`,
`fill_null`, and the plan's `Select` and `WithColumn` nodes — so an eager
pipeline and the lazy one that mirrors it cannot report two schemas.

```text
Col                     -> the input field's flag
Lit                     -> nil only
arith / compare / neg   -> null where an operand is null, never of its own
is_null / is_not_null   -> false (a predicate answers every row)
cast                    -> the operand's flag (see below)
cast(strict: false)     -> true: this is the mode that invents nulls
fill_null               -> the replacement's flag
fill_null(strategy:)    -> the operand's flag: a null run at the far end survives
group_by key            -> the key expression's flag (`false` under null_keys: :drop)
group_by aggregate      -> the operand's flag; `false` for count-like, `true` for std/var
coalesce                -> false as soon as one operand cannot be null
if_else                 -> nullable if either branch is
is_in                   -> the operand's flag, unless nulls_equal: true
everything else         -> true (conservative; aggregations live here)
```

A group is never empty, which is one fact the expression layer cannot know:
`Agg#nullable?` stays conservative because the same node also answers for a
whole-column aggregate over a zero-row frame, and that one *is* null. So
`GroupBy#result_schema` applies the group-specific rule on top — an aggregate
inherits its operand's flag, a count-like aggregate is never null, and `std`/`var`
stay nullable because a group with `count <= ddof` values has no deviation. Polars
gets the same effect by cloning the operand's `Field` and changing only its dtype
(its `AggExpr::field`), which is why the flags agree for `sum`/`min`/`max`/`mean`/
`first`/`last`/`median`; the count and moment cases are Prism being precise where
the clone would be conservative.

The default is deliberate: an unknown node claims nullable, and a nullable field
may hold no nulls, so the worst case is a schema that is looser than the data. The
opposite mistake is fatal — a field declared non-null that holds a null makes
`Arrow::RecordBatch.try_new` raise from inside Arrow, naming no verb.

That is why **a cast never invents nulls** unless asked. `Arrow.cast` is a safe
cast: `"abc"` to `Int64`, `300` to `Int8` and `NaN` to `Int64` all become null.
`Prism::Coerce.cast_exact` counts the nulls the kernel added and raises
`Prism::DtypeError` naming the column, the count and a sample value instead, on
every surface that spells "cast" (`DataFrame#cast`, `Series#cast`, the `cast`
expression, and therefore the plan). Because the values that fit keep their
null-ness exactly, `cast` can honestly claim its operand's flag, and a lossy cast
fails loudly instead of publishing a lie. This is Polars' rule too: its
`cast_chunks` compares the null count before and after under
`CastOptions::Strict`.

`strict: false` is the one spelling of "cast" that is allowed to invent nulls
(Polars' `CastOptions::NonStrict`), for cleaning a dirty column. It is opt-in on
all four surfaces (`DataFrame#cast`, `LazyFrame#cast`, `Series#cast` and the
`cast` expression), its output field is declared nullable **even when every value
in the chunk happens to fit** — nullability describes what the expression can
produce — and its `key` carries a `,non_strict` suffix so CSE cannot merge it with
a strict cast of the same column.

The arithmetic half of the table leans on the kernel: `arrow-cr`'s integer
division and remainder **raise** on a zero divisor, so a non-null operand pair
cannot produce a null. Polars returns null there instead, which is recorded as a
divergence in [polars-parity](polars-parity.md); if `arrow-cr` ever follows, this
table has to learn about `Div` and `Rem`.

Coercion inside a comparison or arithmetic is the exception: `Coerce.cast` stays
permissive because it casts a literal or a widening column that the caller did
not ask to cast.

## Filtering

`DataFrame#filter` mirrors the three cases in Polars' `filter_with_bitmap`:

- all rows match → the batch is returned untouched;
- no rows match → an empty view, kernel skipped;
- otherwise → `Arrow.filter_record_batch`.

Boolean identities short-circuit before evaluation: `x & false` and `x | true`
produce a constant bitmap (n/8 bytes) without evaluating `x`.

Nulls are Arrow validity bitmaps (`NullBuffer` over `BooleanBuffer`), and
`BooleanArray#true_count` is a bitmap AND plus popcount, so deciding which case
applies is cheap. Arrow's filter already treats a null mask bit as false, which
is why an all-null predicate drops every row without special handling.

### Mask filtering, and `remove`

`filter` also takes a `Prism::Series` of booleans, which is what the `Series`
comparison operators build (`df.filter(df["price"] > 10)`). The same three fast
paths apply: when the mask's chunks line up with the frame's — which they do for
a mask derived from the frame's own columns — each chunk is filtered in place
and the chunk count survives; otherwise the frame is consolidated once so the
mask aligns. A mask is validated for dtype and length up front, so a wrong mask
fails with a `Prism::DtypeError` naming the column or an `ArgumentError` naming
both lengths.

`remove` is the inverse of `filter`, and it needs its own null rule: a row is
kept when the predicate is false **or null**. `filter(expr.not)` is not
equivalent, because `not(null)` is null and a null predicate drops its row, so
rows the predicate cannot judge would disappear. `remove` therefore evaluates
`expr.not.or(expr.is_null)`; the two references to `expr` share a canonical key,
so per-chunk memoization evaluates it once. The mask form inverts the mask and
turns its null bits into `true`, for the same reason.

## Verbs

Eager verbs split into two groups by cost:

| Group | Verbs | Effect |
| --- | --- | --- |
| Element-wise | `select`, `filter`, `with_column(s)`, `drop`, `rename`, `cast`, `fill_null`, `drop_nulls`, `with_row_index` | map over chunks, preserve chunking, reuse untouched arrays |
| Row-reordering | `sort_by`, `sort_by_slice`, `distinct` | collapse to one batch, since the output row set differs |

A frame's column names are unique, and every verb that builds a schema by name
enforces it: `select` (a repeated name or a colliding alias), `rename` (on the
result, so a swap stays legal), `group_by` (the same key twice, or an aggregate
named after a key), `hstack` and join suffixing. Each raises
`Prism::DuplicateColumn` naming the column, because a frame with two columns of
one name loses one of them to `df[name]` while `to_s`, `to_arrow` and a Parquet
write all succeed.

`select` projects a bare column without copying it; only computed expressions
produce new arrays. `rename` changes only the schema and re-wraps the same
arrays — Arrow's `RecordBatch#with_schema` cannot express a rename (it demands a
superset), so the batch is rebuilt around the existing columns. `sort_by_slice`
is the windowed form used by a pinned slice: it sorts, then gathers only the
requested range of the sort indices.

Named-argument verbs (`with_columns`) use Crystal's `**named` parameter, not a
macro: a macro expands at the call site without the receiver. `select` is a
Crystal keyword, so internal calls spell `self.select`.

### Ergonomics borrowed from RedAmber

Four spellings from RedAmber's surface exist without breaking the expression API:

| Spelling | Equivalent | Note |
| --- | --- | --- |
| `df[1..3]`, `df[..1]`, `df[-2..]` | `df.slice(...)` | Ruby `Array#[]` index rules: negative endpoints count from the end and `...` excludes its end. Bounds clamp instead of returning `nil` — a frame is always a frame. |
| `df[["a", "b"]]` | `df.select("a", "b")` | A `Range` is `Enumerable`, so the row overload has to declare its type parameters (`Range(B, E) forall B, E`) to outrank the column-list one in dispatch. |
| `df.sort_by("-price")` | `df.sort_by("price", order: :desc)` | The prefix is read in `Prism.sort_key`, so eager and lazy verbs resolve it identically. A column whose name really starts with `-` is reachable only as an expression, the documented cost of the sugar. |
| `df.remove(pred)` | `df.filter(pred.not.or(pred.is_null))` | Not `filter(pred.not)`; see the null rule above. |

`group_by` also gained the one-call aggregates (`sum`, `mean`, `min`, `max`,
`count`, `n_unique`, `median`, `std`, `var`). Output columns keep their **input**
names, which is Polars' rule, so no aliasing is needed; with no column names the
aggregate covers every eligible column and never a grouping key. `count` with no
columns is Polars' `count`: one `count` column holding row counts per group.

Bare column names inside blocks — RedAmber's biggest ergonomic win — cannot be
copied: it relies on Ruby's `instance_eval`, and Crystal dispatches statically.
The typed frames (`typed.filter(&.active)`) are this library's answer, because
there the schema is known at compile time.

## Execution

Eager verbs execute immediately against the chunks. `DataFrame#lazy` and
`Prism.scan_parquet` build a `Prism::Plan` instead, and `#collect` optimizes then
executes it.

Plan nodes (`ScanBatches`, `ScanParquet`, `Filter`, `Select`, `WithColumn`,
`GroupBy`, `Sort`, `Distinct`, `Join`, `Limit`, `Empty`) each know their output
schema, which is what makes pruning possible before any data is read. Execution
**delegates to the eager verbs**, so lazy and eager results cannot drift, and
`GroupBy`/`Join` derive their schema by running the eager verb against zero-row
frames — one implementation of the layout rules.

The lazy verbs take **the same call shapes as the eager ones**, including the
ones with no arguments: `distinct` and `drop_nulls` default to every column, and
`sort_by` accepts a key list as well as a splat. That is not free — a Crystal
typed splat cannot be empty, so a zero-argument form needs its own overload —
and it is pinned by a table in `spec/prism/parity_spec.cr` that calls every
shared verb both ways and compares the frames, so a verb that gains a shape
eagerly cannot silently lack it lazily.

Pass order, mirroring Polars:

1. **Constant folding** — `filter(lit(true))` disappears, `filter(lit(false))`
   becomes an `Empty` source.
2. **Predicate pushdown** — `&`-conjuncts are split, each is pushed as far as it
   can go, and scan-compatible ones become `RowFilter` predicates. A projection
   is crossed only when every referenced column passes through as a bare `Col`;
   a `WithColumn` blocks a predicate that reads the column it computes. A
   predicate that is not **element-wise** — one holding `shift`/`diff`, a
   `fill_null(strategy:)` or a `rank`, which answer for a row using another row
   (`Expr#element_wise?`) — pushes nothing at all, not even its row-local
   conjuncts: the reader applies a predicate to the rows it chose to decode, so
   pushing part of it would change the neighbours the rest sees. `read_parquet`'s
   own `predicate:` refuses such an expression with
   `Prism::UnsupportedOperation`, naming the node.
3. **Projection pruning** — required columns flow down from the root; the scan
   keeps only those plus the columns its pushed predicates need. Unused
   `WithColumn` nodes disappear entirely, and unused aggregations are dropped.
   Joins map each output name back to the side that produced it, so both inputs
   prune too: keys are always kept, a suffix is honoured (`price_right` pins the
   right `price`), and the left column that *forces* a suffix is retained so the
   right name does not silently change. Semi/anti joins read only keys from the
   right side. A name that cannot be attributed leaves both inputs untouched.
4. **Limit pushdown** — a limit reaches the scan through `Select`/`WithColumn`
   only. A limit that meets `Sort`/`GroupBy`/`Distinct` is not pushed below it,
   but it does not stay a separate node either: the window is pinned to that
   node (`Plan::Slice`), Polars' "limit 10 after the sort". Nested limits
   compose there (offsets add, counts clamp). Anything else that reorders or
   changes the row count (`Join`, a leftover `Filter`) leaves the `Limit` where
   it is.

Plan-level CSE is deferred, because repeated subexpressions are already memoized
per chunk during evaluation. A pinned slice on `Sort` gathers only its window
(`DataFrame#sort_by_slice`), so `sort + head(10)` copies 10 rows instead of every
row; the sort itself stays `O(n log n)`, because a bounded-heap top-k is an
`arrow-cr` kernel that this port does not model. `GroupBy` and `Distinct` apply
the window to their own output.

`explain` renders the plan and lists the pushdowns that reached each scan
(`projection:`, `predicate:`, `limit:`), so a silently disabled pass fails a
spec rather than degrading quietly.

## Grouping

Arrow provides sort and partition, not group-by:

```text
lexsort_to_indices(keys) -> take_record_batch -> partition(keys) -> ranges
  -> one vectorized pass per aggregate over the ranges
```

This is Polars' sort-based path (`GroupsType::Slice`, contiguous `[start, len]`
ranges). Polars hashes by default and sorts only when keys are already sorted; we
always sort, which buys:

- **View-based groups.** Each group is `RecordBatch#slice(begin, size)` — offset
  and length only. No index list, no subarray copy.
- **One sort per `aggregate` call.** Every aggregation walks the same ranges.
- **Deterministic order.** `maintain_order: true` (default) restores discovery
  order by tracking each group's smallest original row index; `false` leaves the
  sorted order.
- **Vectorized aggregation.** Contiguous ranges are what let one pass reduce
  every group (below). A hash representation (`GroupsType::Idx`) would need a
  gather per group, so the sort now pays for itself rather than merely ordering
  the output.

Cost is O(n log n) per grouping rather than O(n), which the benchmarks keep in
perspective: at 1e5 keys the aggregates are ~free and the sort plus the row
gather dominate.

### Vectorized aggregation

`Prism::GroupedAgg` reduces the operand **once** for all groups instead of once
per group, which is what made a 1e5-key `group_by` slow: per group it cost a
batch slice, an `EvalContext`, a `Series`, a length-1 array and one
`Arrow.concat` piece (~4 µs each). The operand expression is now evaluated once
over the whole sorted batch — shared between aggregates that name the same
operand — and the result is one array:

| Aggregate | How |
| --- | --- |
| `count` | popcount of the group's validity bits, like Polars' `agg_valid_count` |
| `count_all` | the range length |
| `first`, `last` | one `Arrow.take` of the group-start/group-end rows |
| `sum`, `mean` | one fold per group (wrapping integers, IEEE floats) |
| `min`, `max` | one fold per group (IEEE total order for floats, `bool_and`/`bool_or` for booleans) |
| `n_unique`, `std`, `variance`, `median` | per-group Arrow kernel, but the operand is already evaluated and the result is built once |

That split matches Polars: it takes group boundary indices for `agg_first`/
`agg_last`, counts validity bits for `agg_valid_count`, and falls back to a
per-group kernel (`_agg_helper_slice`) for the rest — while preallocating the
output buffer, which is why its fallback is fast. Reductions keep Arrow's
semantics, so a grouped result equals the kernel applied to the same rows:
nulls are skipped and an all-null group is null, integer sums wrap, and float
extremes use total order (`-0.0` below `0.0`, every NaN above `+inf`). A nested
aggregation (`col("a").sum.mean`) has no defined cross-group meaning, so it keeps
the per-group evaluation rather than acquiring one silently. So does an operand
that reads neighbouring rows — `col("v").shift(1).sum`, a strategy fill, a rank
(`Expr#element_wise?`): the vectorized tier evaluates the operand once over the
whole *sorted frame*, so a window there would borrow the previous group's last
row. "Shift inside each group, then sum" means the group's rows, so those take
the per-group path (each group's slice is evaluated on its own, with no state to
carry across boundaries) and pay its ~4 µs a group.

`variance`/`std` are `Arrow.variance`/`Arrow.stddev`, a one-pass Welford kernel
(`VarianceOptions(ddof:)`) that applies Prism's rule — nil when `count <= ddof`
— so there are no full-length temporaries per group (3.6x faster than the
four-pass `sum((x - mean)^2)` it replaced). `mean` stays `sum / non-null count`,
which measures *faster* than `Arrow.mean` (2.5 ms against 5.0 ms on 1e6 rows),
and `median` is still `sort` plus the middle row because there is no quantile
kernel.

Null keys form one group. `null_keys: :first | :last` controls placement
(:first matches Arrow's `ASC NULLS FIRST` default); `:drop` filters null-key rows
before grouping.

One-call aggregates (`group_by(k).sum`, `.mean`, `.count`, …) are thin sugar over
`#aggregate`: each name becomes `col(name).<agg>` and the output keeps the input
name. The no-argument form picks columns by dtype — integers and floats for
`sum`/`mean`/`median`/`std`/`var`, plus booleans and strings for `min`/`max`, and
everything for `count`/`n_unique` — and skips grouping keys, which are already in
the output. Asking for a key column explicitly raises `Prism::DuplicateColumn`
rather than emitting two columns with one name.

## IO

| Format | Read | Write |
| --- | --- | --- |
| Parquet | `Prism.read_parquet(path_or_io, columns:, batch_size:, predicate:)` | `write_parquet(..., compression:, row_group_size:, statistics:)` |
| CSV | `Prism.read_csv(path_or_io, schema:, header:, delimiter:, infer_rows:, batch_size:)` | `write_csv(..., header:)` |
| Arrow IPC | `Prism.read_ipc(path_or_io, stream:)` | `write_ipc(..., stream:)` |

Parquet reads push both halves down:

- **Projection.** `ProjectionMask.columns` means unrequested columns are never
  decoded. Predicate columns are added to the read set and dropped from the
  result afterwards, matching Polars.
- **Predicate.** `with_row_filter` evaluates the expression per row group over
  only the columns it references, so non-matching rows are never materialized.

The reader's batches become the frame's chunks, so `batch_size` controls chunking
instead of forcing one large batch.

Row-group pruning was disabled for a while: `parquet-cr` used to shift
null-bearing columns by one row per null when a filter was combined with a
projection (`shard_issues/parquet-cr.done.2.md`). Fixed upstream in `5883ff1`,
and the reproduction is kept as a spec guard.

Writing defaults follow Polars rather than the Parquet crate: zstd level 3 with
page statistics. The footer is written by `ArrowWriter#close` on the success
path only; a failed write leaves a file without a footer rather than a
misleading valid one. IPC writers use `ScopedWriter#open`, which finishes on
normal block completion.

CSV inference mirrors Polars' `infer_schema_length` (`infer_rows`). `0` types
every column as string, and Prism builds that schema itself from the header:
`arrow-cr`'s `infer_schema(bytes, 0)` is upstream-faithful and infers *no* types,
so it returns every field as `Null`, and passing that through read the right
number of rows with every value null (reported downstream as
`shard_issues/prism.2.md`, fixed in Phase 26). A `Null` inference is never kept
either, whatever the window: a column whose first `infer_rows` records were empty
falls back to `Utf8`, because a `Null` column reads every *later* value as null
— row 101's `5` would vanish — and Polars infers `String` there for the same
reason. A header-only file lands on the same path.

A supplied `schema:` is matched **by name**, not by position. `arrow-cr`'s reader
parses positionally, so a schema in another order used to swap two same-typed
columns silently, and one whose names the file did not have silently relabelled
the columns (`x` holding `a`'s data). `Prism.match_csv_schema` reads the file's
first record with the same `RecordDecoder` the reader uses, reorders the schema
to the file's header, and raises `Prism::SchemaError` naming the missing and
unexpected columns when the sets differ; two fields of one name raise
`Prism::DuplicateColumn`. The file's column order is what the frame keeps, which
is Polars' rule too. With `header: false` there are no names, so a schema is
positional and only its width is checked. Reading the header costs one bounded
decode — 0.8 ms on a 17 MiB file — and the reader is then told to validate the
header it parses, so the two cannot disagree.

### What each format promises

`spec/prism/io/roundtrip_spec.cr` runs one column per dtype (`spec/support/dtypes.cr`:
every numeric width, boolean, utf8/large-utf8, binary, date32/64, time32/64,
timestamp with and without a timezone, duration, interval, decimal, null,
dictionary, list, fixed-size list, struct and map) through every writer and
reader, with a null in the middle of each.

- **Parquet and IPC are exact.** Schema and values come back field for field —
  including interval, map, decimal and null columns, a zero-row frame, a chunked
  frame, an all-null column and names that need quoting, unicode or are empty.
  The one difference is chunk boundaries: Parquet reports row groups, so a
  three-batch frame reads back as one batch.
- **CSV is text, so it is lossy by design — but it never changes a value.** With
  the frame's own schema handed back to `read_csv(schema:)`, every dtype the
  reader can parse round-trips exactly. Without it, inference returns the text's
  own types (an `Int32` comes back `Int64`, a dictionary comes back its values'
  dtype, a duration comes back `Utf8`) and the *values* are what survived.
  `write_csv` refuses what has no faithful text form — bytes (written as hex,
  they would be inferred as a different integer) and nested values — with
  `Prism::UnsupportedOperation` naming the column and pointing at Parquet or IPC,
  before the file is opened. Polars refuses the same dtypes from its CSV
  serializer; Prism's message names the column, Polars' does not.

## Joins

Hash join with the **right side as the build side**, following Polars' model:

```text
right keys -> RowConverter -> Hash(Row, [row indices])   # build
left keys  -> RowConverter -> probe, emitting (left row, right row) pairs
pairs      -> Arrow.take per column -> compose -> suffix/coalesce -> schema
```

Keys are encoded as `arrow-row` rows (`Prism::RowKeys`): one canonical byte
string per key, hashed and compared as bytes with no per-row boxing, and the
same arena also answers `distinct`, `n_unique` and `group_by`. Float key columns
are canonicalized first (`-0.0 → 0.0`, every NaN → one quiet NaN), because the
row format is `totalOrder` and keying must follow `==` instead. Nulls encode like
values, so `nulls_equal: false` is enforced by testing the key columns' null
bitmaps before indexing or probing, not by special-casing the encoding.

Payload columns stay in Arrow and are gathered by index.

Semantics match Polars: null keys do not match unless `nulls_equal: true`; key
columns are coalesced for inner/left/right and kept apart for `full` unless
`coalesce: true`; colliding non-key columns from the right get `suffix`
(`_right`); column order is left then right. Semi/anti are membership filters
that emit left rows only.

Outer joins gather rows through `Arrow.take` with a nullable index array.
`Arrow.take_record_batch` cannot be used for that: it validates against the
source schema, which declares non-nullable columns that the join nulls. The join
therefore rebuilds the batch against a relaxed schema and restores precise
nullability when composing the result.

`Prism.concat` stacks frames vertically (names, dtypes and field metadata must
match, and nullability is **unioned** — a column is nullable when any input that
carries rows is) and `hstack` places columns side by side (row counts must match,
names must not collide). Both collapse to a single batch, since combining is the
point.

The union is what Arrow permits and Polars never has to decide: a nullable field
may hold no nulls (`RecordBatch.try_new` only rejects nulls under a *non*-nullable
field), `concat_batches` takes the caller's schema, and Polars' `Field` carries
no nullability at all — its `concat` reconciles names and dtypes only
(`vertical_relaxed` adds dtype supertypes). Refusing a nullability difference was
the stricter rule, and after Phase 44 made aggregates over full columns non-null
it rejected an ordinary pipeline: appending a computed non-null column to the
same column read from a file. The reverse direction would still be refused,
because a non-null output over nullable input claims a contract the data breaks;
the union never does.

## Distinct

`arrow-cr` has no dedupe kernel, and `ArrayBase#uniq` is a Crystal-level sort
driven by a `DynComparator` closure — correct, but it allocates an index per row
and pays an indirect call per comparison. `DataFrame#distinct`, `Series#unique`
and the `n_unique` aggregate therefore encode the key columns into
`arrow-row` rows and walk them once:

```text
keys -> RowConverter -> Row per row -> Set(Row) of seen bytes -> keep first index
```

Because the encoding is canonical, "seen" is a byte-set lookup: O(n), no sort,
and the *first* occurrence is simply the first time the encoding is seen, so
input order comes for free (the previous sort-plus-partition path had to scan
each run for its smallest original index).

Floats need one normalizing pass before they are encoded. `arrow-row` stores IEEE
`totalOrder` bits — correct for sorting, wrong for keys — so `-0.0` would encode
differently from `0.0` and NaNs would differ by payload. This is where the two
row formats part company: **`polars-row` canonicalizes floats inside the
encoding** (`-inf < neg < -0.0 = 0.0 < pos < inf < nan`, all NaNs equal), and
`arrow-row` cannot, because its bytes must also express a sort order.
`RowKeys.canonical` therefore maps `-0.0` to `0.0` and every NaN to one quiet
NaN before encoding (Polars' `canonical_f16/f32/f64`: `x + 0.0`, then the
canonical quiet NaN), which is how Prism gets `polars-row` key equality out of
`arrow-row`. Keying then follows `==` plus "all NaNs are one key", as SQL, Polars
and pandas do.

A dictionary column is keyed through its *values*, so `RowKeys.canonical`
rebuilds it with canonicalized values and keeps the keys and the dictionary
dtype; callers such as `Series#unique` gather rows from the canonical array and
must not see a different dtype. Floats nested inside a list/struct/map key are
not canonicalized — reaching a float child means rebuilding the parent layout,
which nested key columns have not justified yet. That remaining limit is stated
in the `Prism::RowKeys` docs.

Nulls form one key of their own, which is what both `distinct` and `n_unique`
want: Polars counts null as a distinct value (`ChunkUnique` adds one when
`null_count > 0`), so `n_unique == unique.size`. That makes `n_unique` the one
aggregate that does not skip nulls — `sum`, `mean`, `min`, `max` and `count` all
do, because "the average of a null and 5" has no answer. It also means `n_unique`
diverges from SQL's `COUNT(DISTINCT …)`, which drops nulls.

Grouping is still sort-based on purpose: it yields contiguous `[start, len]`
ranges as `RecordBatch#slice` views and a deterministic output order, which a
hash table would give up. It sorts *canonical* keys but emits the original key
values, so `group_by` and `distinct` agree on what one key is. See
[Grouping](#grouping).

## Decimals

Decimals are fixed-point, so their arithmetic cannot simply promise "the wider
dtype": Arrow's kernels implement Hive's scale rules, and the *result* dtype
depends on both operands. Prism declares exactly what the kernel returns, which
is what makes `expr.dtype(schema)` trustworthy before any row is read:

| Operation | Result scale | Result precision |
| --- | --- | --- |
| `+`, `-` | `max(s1, s2)` | `max(s1, s2) + max(p1 - s1, p2 - s2) + 1` |
| `*` | `s1 + s2` | `p1 + p2 + 1` |
| `/` | `s1 + 4` | `(s1 + 4 - s1 + s2) + p1` |
| `%` | `max(s1, s2)` | `max(s1, s2) + min(p1 - s1, p2 - s2)` |
| `-x` | `s1` | `p1` |

Precision caps at the kind's maximum (38 for `Decimal128`); a product whose scale
would exceed it raises `Prism::DtypeError` at planning time rather than
overflowing inside the kernel. Operand promotion is deliberately narrow:

- an **integer** operand becomes a decimal with scale 0 and its width's digit
  count (`Int64` → `decimal(19, 0)`), so the Hive rule then widens precision;
- an integer **literal** adopts the column's scale instead, so
  `decimal(10, 2) + 1` stays at scale 2;
- a **float** operand falls back to `Float64`, losing the scale (documented, not
  silent — comparisons against floats still raise);
- mixed decimal **widths** (`Decimal32`/`64`/`128`/`256`) are promoted to the
  wider kind first, because the kernels reject two kinds in one operation;
- a `Null` column or `nil` literal adopts the other side's dtype, so the result
  is all null with the dtype the rule produces.

`Prism::Values` materializes decimals as `BigDecimal`, so the scale survives all
the way to `to_a` instead of appearing as a scaled integer.

## Display

`DataFrame#to_s` and `#inspect` render an aligned table with a shape line, a dtype
row, and head/tail truncation:

```text
shape: (4, 4)
region | price | qty | note
------ | ----- | --- | ------------------------------
str    | f64   | i64 | str
east   | 10.0  | 1   | a very long note that shoul...
west   | 20.5  | 2   | short
```

Defaults follow Polars: 10 rows, 8 columns, 30 characters per string cell.
Larger frames keep `max/2` rows (or columns) from each end with an ellipsis
between them, so the shape stays readable. `to_s(max_rows:, max_cols:,
max_string:)` overrides them.

Plain ASCII is deliberate: `ljust` pads by bytes, so box-drawing characters would
misalign beside any non-ASCII value. Nulls render as `null`, and floats use
Crystal's formatting (`NaN`, `Infinity`).

For CLI output there is an optional bordered renderer:

```crystal
require "prism/lipgloss"   # after adding lipgloss to your shard.yml

puts df.to_styled
```

```text
shape: (3, 3)
┌──────┬─────┬───┐
│region│price│qty│
├──────┼─────┼───┤
│str   │f64  │i64│
│east  │10.0 │1  │
└──────┴─────┴───┘
```

It shares `Display.grid` with the plain renderer, so both show the same cells and
truncation. Styling is opt-in because `to_s` must stay free of ANSI escapes —
logs, pipes and specs consume it.

## Typed schemas

```crystal
Prism.define_schema UserSchema, id: Int64, name: String, active: Bool, salary: Float64

typed = UserSchema.from_arrow(batch)
typed.filter(&.active).select(&.salary)   # misspelt field fails to compile
typed.salary                              # => Prism::Series
```

`define_schema` generates three things: the Arrow schema, a fields struct whose
properties are `Prism::Expr` references, and `UserSchema::Frame`, a typed view.

The frame is a **generated struct**, not a generic wrapper, because per-field
accessors cannot be added to an instantiated generic type. Shared behaviour lives
in `Prism::TypedVerbs(S)`, which the struct includes — partly for reuse, and
partly because `def select` cannot be written inside a macro body: the parser
reads `select` as the channel-select keyword (plan C21).

Typing holds at the **declaration boundary**. Schema-preserving verbs (`filter`,
`sort_by`, `head`, `slice`) return the same frame type. Anything that changes the
schema (`select`, `with_column`) returns a plain `DataFrame`, because Crystal has
no way to refine a return type from the schema flowing through a call — that
needs a compiler plugin, as Kotlin DataFrame uses. `UserSchema.from_dataframe`
is the explicit way back in; it validates every declared field and accepts a
superset of columns.

Field types map to Arrow dtypes through `Prism::Typed.dtype_for`; an unsupported
type is a compile error naming it, raised from the fallback overload.

A declaration is **canonical**, and validation is not: `from_dataframe` accepts
any column that `Prism::Values.extract` decodes to the declared Crystal type, so
a `String` field reads every string encoding (`utf8`, `large_utf8`, `utf8_view`),
a `Bytes` field every binary one, and a `Time` field every timestamp, date and
time dtype (`duration`/`interval` are excluded — they decode to `Time::Span` and
an interval value). Rows already cast with `.as(T?)`, so an exact-dtype check was
stricter than the decoder and rejected frames whose rows read fine; the error now
names the field, the declared type and the dtypes it accepts. Columns are matched
**by name, never by position**, and columns the schema does not name are kept: a
typed frame is a view over the frame, not a conversion — Kotlin DataFrame's
`convertTo` with `ExcessiveColumns.Keep`.

## Parity and divergence

Polars is the execution model this library borrows, so the verb-by-verb mapping
and the deliberate differences live in
[Coming from Polars](polars-parity.md); this section covers the design decisions
behind them.

`arrow-cr` is a behaviour-faithful port of `arrow-rs`; `parquet-cr` likewise for
the `parquet` crate. This library therefore inherits upstream semantics wherever
it forwards a call, including null propagation, IEEE total ordering for floats,
and overflow behaviour. Where the DataFrame layer must choose (null-key policy,
join suffixing, dtype coercion), the choice is documented in
[`plans/plan.md` §8](../plans/plan.md#8-semantics) and covered by a spec.

## Extension points

Adding a verb means: a method on `DataFrame` (chunk-wise or collapsing), an
`Expr`-friendly signature, a spec, and — if it should be lazy — a plan node plus
`schema` propagation. Adding an aggregate means: a method returning an `Agg`
node, a `dtype` rule, and an executor case. Neither requires touching the
dependency shards.
