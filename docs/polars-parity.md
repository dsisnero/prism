# Coming from Polars

Prism borrows Polars' expression engine and lazy plan (§4.1 of the
[implementation plan](../plans/plan.md#41-design-influences)), so most of the
vocabulary carries over. This page maps the operations you already know onto
Prism, then lists the places where the semantics differ **on purpose** — each one
has a spec, and most are recorded with the measurement or upstream reference that
decided it.

Where Prism matches a Polars rule, the rule is stated here, so this page is
usable without leaving the repo; the [Polars reference
docs](https://docs.pola.rs/api/python/stable/reference/dataframe/index.html) and
its [DeepWiki](https://deepwiki.com/pola-rs/polars) are the authority for anything
that is only Polars'.

## At a glance

| Task | Polars | Prism |
| --- | --- | --- |
| Column reference | `pl.col("x")` | `col("x")` (after `include Prism::DSL`) |
| Literal | `pl.lit(1)` | `lit(1)` |
| Filter rows | `df.filter(pl.col("x") > 1)` | `df.filter(col("x") > 1)` |
| Project columns | `df.select("a", "b")` | `df.select("a", "b")` |
| Project an expression | `df.select((pl.col("a") * 2).alias("b"))` | `df.with_column("b", col("a") * 2)` — see [differences](#differences-that-bite) |
| Add/replace columns | `df.with_columns(...)` | `df.with_column(name, expr)` / `df.with_columns(name: expr)` |
| Drop columns | `df.drop("a")` | `df.drop("a")` |
| Rename | `df.rename({"a": "b"})` | `df.rename({"a" => "b"})`, or `df.rename("a", "b")` |
| Row index | `df.with_row_index()` | `df.with_row_index()`, lazy `lf.with_row_index()` |
| Sort | `df.sort("a", descending=True, nulls_last=True)` | `df.sort_by("a", order: :desc, nulls: :last)` |
| Multi-key sort | `df.sort(["a", "b"], descending=[False, True])` | `df.sort_by(col("a").asc, col("b").desc)` |
| Top *k* | `df.top_k(10, by="price")` | `df.top_n(10, "price")`, lazy `lf.top_n(10, "price")` |
| Bottom *k* | `df.bottom_k(10, by="price")` | `df.top_n(10, "price", order: :asc)` |
| Group and aggregate | `df.group_by("k").agg(pl.col("v").sum())` | `df.group_by("k").aggregate(total: col("v").sum)` |
| Named aggregate | `... .agg(pl.col("v").sum().alias("total"))` | `df.group_by("k").sum("v")` keeps the input name |
| Distinct | `df.unique(subset=["k"], maintain_order=True, keep="first")` | `df.distinct("k")` — always first, always input order |
| Null count in a key | `pl.col("k").n_unique()` (null counts as one) | `series.n_unique` — same rule |
| Join | `df.join(other, on="k", how="left")` | `df.join(other, on: "k", how: :left)` |
| Concatenate rows | `pl.concat([a, b])` | `Prism.concat([a, b])` |
| Concatenate columns | `pl.concat([a, b], how="horizontal")` | `a.hstack(b)` |
| Lazy | `df.lazy()` … `.collect()` | `df.lazy` … `.collect` |
| Explain | `lf.explain()` | `lf.explain` / `lf.explain(optimized: false)` |
| Scan Parquet | `pl.scan_parquet(path)` | `Prism.scan_parquet(path)` |
| Read Parquet | `pl.read_parquet(path)` | `Prism.read_parquet(path)` |
| Write Parquet | `df.write_parquet(path)` | `df.write_parquet(path)` |
| Conditional | `pl.when(c).then(x).otherwise(y)` | `Prism.if_else(c, x, y)` |
| Chained conditional | `.when(c1).then(x1).when(c2).then(x2).otherwise(y)` | `Prism.case_when([{c1, x1}, {c2, x2}], y)` |
| Set membership | `pl.col("x").is_in(["a", "b"])` | `col("x").is_in(["a", "b"])` |
| Series membership | `s.is_in(other)` | `series.is_in(values)` |
| Series variance / std | `s.var(ddof=1)` / `s.std(ddof=1)` | `series.variance(ddof: 1)` / `series.std(ddof: 1)` |
| Series median | `s.median()` | `series.median` |
| Series arithmetic | `s + 1`, `s1 * s2` | `series + 1`, `s1 * s2` (same coercion and kernels as `col(...)`) |
| Series sort | `s.sort(descending=True, nulls_last=True)` | `series.sort(order: :desc, nulls: :last)` (Prism defaults nulls last; pass `nulls: :first` for Polars' default) |
| Series window | `s.head(n)`, `s.tail(n)`, `s.slice(o, n)` | `series.head(n)`, `series.tail(n)`, `series.slice(o, n)` |
| Series negate | `-s` | `-series` |
| First non-null | `pl.coalesce(a, b)` | `a.coalesce(b)` |
| String length (bytes) | `pl.col("x").str.len_bytes()` | `col("x").str_length` |
| String contains (literal) | `pl.col("x").str.contains("a", literal=True)` | `col("x").str_contains("a")` |
| String contains (regex) | `pl.col("x").str.contains("^a")` | `col("x").matches("^a")` |
| Starts/ends with | `.str.starts_with("a")` / `.str.ends_with("a")` | `str_starts_with("a")` / `str_ends_with("a")` |
| String slice | `pl.col("x").str.slice(0, 4)` | `col("x").str_slice(0, 4)` |
| Case | `.str.to_uppercase()` / `.str.to_lowercase()` | `str_to_uppercase` / `str_to_lowercase` |
| Trim | `.str.strip_chars()` / `_start()` / `_end()` | `str_trim` / `str_trim_start` / `str_trim_end` |
| Variance / std | `pl.col("x").var()` / `.std()` | `col("x").variance` / `col("x").std` (Welford kernel) |
| Date parts | `pl.col("d").dt.year()` … | `col("d").year` … (`date_part(:year)`) |
| Shift | `pl.col("x").shift(1)` | `col("x").shift(1)` |
| Diff | `pl.col("x").diff(1)` | `col("x").diff(1)` |
| Rank | `pl.col("x").rank()` | `col("x").rank` |
| Fill nulls | `pl.col("x").fill_null(0)` | `col("x").fill_null(0)` (or the `df.fill_null(0)` verb) |
| Fill by direction | `pl.col("x").fill_null(strategy="forward")` | `col("x").fill_null(strategy: :forward)`, `series.fill_null(strategy: :forward)`, `df.fill_null(strategy: :forward)` |
| Null mask | `pl.col("x").is_null()` | `col("x").is_null` |
| Cast | `pl.col("x").cast(pl.Int64)` | `col("x").cast(Arrow::DataType.int64)` (strict by default; `strict: false` nulls instead of raising; `overflowing: true` wraps like `wrap_numerical`) |
| Negate | `~expr` / `.not()` | `.not` (Crystal's `!` cannot be overloaded) |

## Differences that bite

**`select` is projection only.** Polars' `select` evaluates expressions; Prism's
takes column names and shows them as they are (RedAmber's meaning). Computed
columns go through `with_column`/`mutate`, which is also the spelling Polars uses
for `with_columns`. The collision is recorded in
[§7 of the plan](../plans/plan.md#7-deviations-from-the-proposed-sample-api).

**Null placement defaults differ.** Prism sorts nulls **last** unless you say
otherwise (`nulls: :first`). Polars' `nulls_last` defaults to `False`, which puts
nulls **first** for both directions. When porting, pass `nulls:` explicitly.

**Sorts are always stable.** Equal keys keep their input order in Prism, in both
the eager verb and the plan. Polars' sort is stable only with
`maintain_order=True`; otherwise the tie order is unspecified. Prism's
`distinct`/`unique` inherit the same promise: first occurrence, input order,
where Polars defaults to `keep="any"` with unspecified order.

**`top_n` returns sorted rows.** `top_k`/`bottom_k` select the same rows (the *k*
largest / smallest) but their output order is unspecified in Polars; Prism's is
`sort_by(...).head(k)` by construction, and `order: :desc` is the default because
"top" means largest. `top_n` also sorts only as far as the window — see
[benchmarks](benchmarks.md).

**Group order is deterministic by default.** `group_by` keeps discovery order
(`maintain_order: true`), where Polars' default is no guaranteed order. With
`maintain_order: false` the groups come out sorted by key, with nulls first
unless `null_keys: :last`; `null_keys: :drop` removes null-key rows. The
`null_keys:` option is Prism's own.

**`fill_null` only fills what the value fits — and skips the rest.** A
frame-wide `fill_null(0)` fills the integer and float columns and leaves strings,
booleans and lists untouched; a named replacement that cannot fill its column
raises `Prism::DtypeError` rather than being coerced into `"0"` or `[0]`.

This is a deliberate difference in the *frame-wide* form: Polars raises when a
column cannot hold the value (`fill_null(0)` on a frame with a string column is
an `InvalidOperationError` there), which makes the convenience form unusable on
the common mixed frame. Prism skips what it cannot fill — the wording its docs have
always used, "every column that can accept the value" — and the per-column form,
`Series#fill_null` and `Expr#fill_null` are strict, so a mistake still surfaces
whenever you name the column.

**`fill_null(strategy:)` has an expression form and three column verbs.** Polars
spells direction fill as `pl.Expr.fill_null(strategy="forward")`; Prism accepts
the same call on `Expr`, plus the keyword on `Series`, `DataFrame` and
`LazyFrame`. The carry is the whole column's — the value at row *n* depends on
the nearest valid row on that side — so the expression is a **column-level node**
(`StrategyFill`), exactly like `shift` and `rank`: the verbs consolidate a
chunked frame before evaluating it, and the value form stays element-wise. The
`LazyFrame` form is a `Plan::FillNull` node, and it is the only fill node the
optimizer will not push a limit below: `:backward` reads rows after the window.

Four rules come from Arrow's `fill_null_forward`/`fill_null_backward` kernels
rather than from Prism: a leading null survives `:forward` and a trailing null
survives `:backward` (so dtypes and nullability are unchanged); the carry crosses
batch boundaries; a column that holds no nulls is skipped without a kernel call;
and a dtype with no kernel at the pin (list, struct, map, union, run-end-encoded,
dictionary) raises `Prism::DtypeError` naming the column instead of leaving the
holes silently in place. Capability is the kernel's, decided when the expression
runs, so a widened kernel starts working with no Prism change. Polars' `limit:`
argument on forward/backward fill is not modelled.

**Duplicate column names are rejected, which is stricter than Polars in one
place.** `rename` matches Polars (`DuplicateError` when the target name is taken),
and `group_by` cannot produce two columns of one name in either library. For
`select`, Polars tolerates duplicate output names — only assigning `df.columns`
raises — while Prism raises `Prism::DuplicateColumn`, because its `df[name]` is
single-valued: a second column of that name would be silently unreachable. A key
swap in `rename` and two aliases of one column are still fine, because the
*result* has unique names.

**`concat` is exact on names and dtypes.** Field for field they must match;
there is no `vertical_relaxed` that coerces to a supertype. Nullability is the
one exception, and it is **unioned** rather than compared (Phase 65): a column is
nullable in the result when any frame that carries rows declares it so, so a
nullable frame stacks onto a non-null one in either order and the result never
publishes a non-null field that holds nulls. Polars does the same. A zero-row
frame contributes nothing, so concatenating results onto an empty accumulator
also works. `Prism.from_batches` unions the flags of its batches and
`DataFrame.new` restamps a stricter batch to the frame schema for the same reason:
`from_columns` infers nullability from the data, and a chunk with no nulls is not
a different column. Horizontal stacking is `hstack`, which requires equal heights
and no colliding names — there is no `horizontal_extend` that pads with nulls.

**Joins keep Polars' vocabulary, including the sharp edges.** `how: :inner`,
`:left`, `:right`, `:full` (or its alias `:outer`), `:semi`, `:anti`; `on:` for
shared names, `left_on:`/`right_on:` otherwise; colliding non-key columns take
`suffix: "_right"`; **null keys never match** unless `nulls_equal: true`; key
columns are coalesced except for `full`, unless `coalesce:` says otherwise. That
is Polars' rule set, so a ported join usually needs only the symbol syntax
changed. Key dtypes may differ when a **lossless numeric common dtype** exists
(`Int32` against `Int64` matches as `Int64`, Polars' `upcast_supertype_lossless`);
the output keeps the left key's dtype, so a *coalesced* `right`/`full` join
refuses a right key the left dtype cannot hold instead of wrapping it, and pairs
with no lossless common dtype (integer against float, `UInt64` against a signed
width) are refused with the advice to cast.

**Coercion follows the column.** Comparing or combining a column with a literal
casts the literal into the column's dtype when that is lossless, otherwise both
sides widen (`Int32` column with `1.5` runs in `Float64`). Arithmetic,
`if_else`/`case_when` and `Series` arithmetic share the rule. A comparison
against a literal that cannot fit — `col("i32") > 2^40` — folds to a constant
rather than nulling every row.

**Temporal arithmetic changes the kind.** `timestamp - timestamp` and
`date - date` are durations, `timestamp ± duration`/`± interval` and
`date ± interval` keep the temporal dtype, and an interval adds/subtracts with
itself and scales by an integer — the pairs `arrow-cr`'s kernels implement, which
is Polars' set minus its `Datetime - Date`/`Date + Duration` spellings (those
raise `Prism::DtypeError` naming both dtypes rather than silently casting).
Every other temporal pair is refused before data is read, where Polars would
either implement it or raise at execution.

**Comparisons unify dtypes, and floats follow Arrow's total order.** Two series
compare through a lossless common dtype, exactly as two columns do (`Int32`
against `Int64` in `Int64`, `Utf8` against `LargeUtf8` in `LargeUtf8`, decimals
at the wider scale); an integer literal the column's dtype cannot hold folds to
a constant, so `int32_series > 9e9` is `false` rather than null, which is also
what the expression path answers. Floats compare by **IEEE 754 total order**, the
contract of `arrow-cr`'s comparison kernels: `NaN == NaN` is true and
`-0.0 == 0.0` is false — the opposite of IEEE `==` and of Polars. Keyed
operations (`is_in`, joins, `distinct`, `group_by`) instead canonicalize
`-0.0`/`0.0` to one key and every NaN to one key, so a membership test and `==`
can disagree about signed zero; the rule is stated in §8.2 of the plan. Nested
values have no comparison kernel, so comparing a list or struct raises
`Prism::DtypeError` naming the column instead of an Arrow error.

**Boolean nulls are SQL/Polars Kleene logic.** `and`/`or` propagate only when the
result is genuinely unknown, so `true & null` is `false`. Use `&`/`|` with
parentheses or the precedence-safe `.and(...)`/`.or(...)` forms.

**`is_in` follows Polars on nulls.** Both default to `nulls_equal: false`, so a
null cell yields null rather than false; `is_in(values, nulls_equal: true)` makes
null a value, matching only when the set contains null. The set is a constant:
Prism encodes it once, so a 12k-element list does not become a 12k-term `|` chain.
It exists on both surfaces — `col("x").is_in(...)` as an expression and
`series.is_in(...)` as a mask — and they run the same helper, so a mask filter and
an expression filter agree row for row. Dictionary-encoded columns (Polars'
categoricals) compare through their **values**: Polars compares categoricals by
physical code but implicitly converts a string set into the categorical encoding,
and two dictionaries can map one code to different values, so decoding is the
encoding-independent answer — `Dictionary(Int32)` `["b","a","c"]` against
`Dictionary(Int8)` `["a","b"]` gives `[true, true, false]`. It pushes into the
Parquet reader like any other predicate, and the kernel is a hash probe — 1.2x a
hand-written `Set` on the same input, per [benchmarks](benchmarks.md).

**A cast never invents nulls.** Polars' cast is strict by default and so is
Prism's: `"abc"` to `Int64`, `300` to `Int8` and `NaN` to `Int64` raise
`Prism::DtypeError` naming the column, the count and a sample value instead of
becoming null. The rule is Polars' own — `cast_chunks` in
`crates/polars-core/src/utils/series.rs` compares the null count before and after
the cast (`check_nulls` is set for `CastOptions::Strict`) and calls
`handle_array_casting_failures`, which raises even when the column was already
nullable, reporting "conversion from `Utf8` to `Int64` failed for 1 out of 3
values: [\"abc\"]". Prism counts the same difference (`Coerce.cast_exact`), so a
strict cast behaves identically here, and `strict: false` is the same opt-out as
Polars' `CastOptions::NonStrict`: the value becomes null and the column is
declared nullable, because a non-strict cast is exactly the mode that invents
nulls. Prism's default is strict, so a lossy cast cannot pass silently.
`Arrow.cast` is a *safe* cast, so without this check a lossy cast silently
rewrote data on a nullable column and blew up inside `Arrow::RecordBatch` on a
non-null one.

**A column's `nullable` flag is inferred from its expression.** Polars does not
carry a nullable flag at all — `Field` binds a name to a `DataType` and nulls
live in the `ChunkedArray` validity bitmap, so there is no Polars rule to port
here. The closest thing in the codebase is
`predicate_non_null_column_outputs` (`polars-plan/src/plans/aexpr/properties/`),
which reasons the same way about which expressions can materialize nulls. Prism's
version keeps that reasoning at the column level: `cast` keeps its operand's flag,
`fill_null` drops it when the replacement cannot be null and keeps the operand's
when it can (filling nulls with null is a no-op and must not widen the
schema), a comparison or arithmetic column is null only where an operand is,
`count`/`count_all`/`n_unique` never null, the value aggregates (`sum`, `mean`,
`min`, `max`, `median`, `first`, `last`) follow their operand — a group always
has at least one row — and `std`/`variance` stay nullable because a one-value
group has no sample deviation. The point is that
the eager verb and the plan answer it through one function (`Expr#nullable?`), so
`df.cast(...)` and `df.lazy.cast(...).collect` compose — the same `concat`
accepts both.

**Integer division by zero raises here, and nulls in Polars.** Polars'
`floordiv`/`mod` kernels return `null` when the divisor is zero; `arrow-cr`'s
checked kernels raise `Arrow::ArrowError: Divide by zero error`, and Prism
inherits that. It is the one place where the "an operand's nulls are the only
nulls" rule depends on a kernel choice: `Binary#nullable?` is only sound while
division raises instead of nulling (§17).

**CSV says what it cannot carry.** `infer_rows` is Polars' `infer_schema_length`,
including `0` meaning "read every column as string", and a window that holds no
value for a column falls back to string instead of a `Null` column — Polars
infers `String` there too, and a `Null` column would read every later value as
null. The classifier itself is arrow-rs': regular expressions over the window,
where Polars parses values. The observable differences: `+2` is text here (the
integer pattern has no sign but a leading `-`), an `Int64` overflow stays text
instead of becoming an approximate float, leading zeros are still integers, and
dates and timestamps are inferred by shape — Prism then validates the window, so
one impossible date (`2024-13-45`) makes the column text instead of failing the
read. Writing refuses what has no faithful text form (binary, nested), which is
what Polars' CSV serializer does with `datatype {dtype} cannot be written to
CSV`; Prism's error names the column and points at Parquet or IPC. An empty cell
is null, so a real empty string does not survive a CSV round trip (Polars has
the same rule), and a leading byte-order mark is stripped from the header where
Arrow's decoder would leave it in the first column's name. Parquet and IPC carry
every dtype exactly, so a round-trip that matters belongs there.

**A CSV schema is matched by name.** Polars matches a supplied schema to the
file's header by name, keeps the file's column order, and raises `SchemaMismatch`
for columns on one side only; Prism does the same (`Prism::SchemaError` naming
the missing and unexpected columns), and rejects two fields of one name with
`DuplicateColumn`. Two Polars knobs have no Prism spelling yet — `extra_columns`'
`ignore` and `missing_columns`' `insert` (§17) — because dropping or inventing a
column silently is the kind of convenience that hides a mismatch.

**Schema metadata rides on the schema.** A Parquet read prefers the embedded
`ARROW:schema` hint, as Polars does, so time zone, categorical/dictionary
ordering and extension metadata come back as they were written; the frame also
keeps the schema-level and field-level metadata maps, and
`select`/`filter`/`with_column`/`drop`/`rename`/`cast`/`with_row_index` carry
them. Prism has no index, so a pandas file's `pandas` key is surfaced on the
schema rather than interpreted. Merges (`concat`, `hstack`, `join`, `group_by`)
take the reference input's metadata instead of unioning it; Polars exposes no
table-level metadata merge to copy, so the rule is the Arrow `Schema#project` /
`Table::AddColumn` one.

**Strings are bytes, and `matches` is the regex one.** `str_length` counts bytes
(`str.len_bytes()`, not `len_chars`), `str_slice` offsets in bytes, and
`str_contains` is literal while `matches` takes a pattern — Polars' `str.contains`
is regex by default, so a ported call needs the split made explicit. `weekday`
is 1 = Monday .. 7 = Sunday, `week` is ISO. The string *transforms* are
`str_to_uppercase`, `str_to_lowercase`, `str_trim`, `str_trim_start` and
`str_trim_end`, backed by the UTF-8 kernels (Unicode-aware, like Polars'
default). `replace`, `split`, `find` and `count_matches` are still missing
upstream, and there is no Prism hand-rolled version of them.

**`n_unique` counts null.** One null value counts as one distinct value, matching
Polars' `ChunkUnique` (which adds one when `null_count > 0`) and
`len(unique())`, and differing from SQL's `COUNT(DISTINCT x)`.

**A conditional's null condition takes the else branch.** Arrow's `zip` reads a
null mask as false and Polars' `when/then/otherwise` does the same, so
`case_when` means "first branch that matches" with no null special case.

## Deliberately out of scope

Window functions (`over`, cumulative ops), `pivot`/`melt`/`unpivot`, SQL and
string-expression parsing, index/row labels, multi-threaded execution,
async/object-store IO, and the SQL-flavoured `select` above. The
[README](../README.md#status) lists these;
[arrow-interop.md](arrow-interop.md) shows the sync CSV/IPC/Parquet recipes
Prism does wrap. Whole-column `rank`, `shift` and
`diff` are implemented (Phases 37/40) — they are not `over` windows; a windowed
form that restarts per group is what is still out of scope.

## Reading the numbers

Prism's benchmarks are recorded per scenario with the decision they settled
([benchmarks](benchmarks.md)), and the sort strategy decisions are spelled out in
§14 of the [plan](../plans/plan.md#14-zero-copy-policy-and-performance). Two
properties of the engine are worth knowing when comparing to Polars: Prism is
single-threaded, and its multi-key sort encodes keys into `arrow-row` bytes only
when two or more keys are variable-length — Polars does that for every multi-key
sort.
