# Coding Guidelines

## Language and formatting

- Crystal **1.22.2+**. Run `make format` before committing; CI runs
  `crystal tool format --check src spec`.
- Two-space indent, LF line endings, final newline (enforced by
  `.editorconfig`).
- Prefer `snake_case` for methods and variables, `PascalCase` for types,
  `SCREAMING_SNAKE_CASE` for constants.
- Keep files under roughly 400 lines. Split by concern under `src/prism/`.

## Names

- Verbs are imperative and read as sentences: `df.filter`, `df.select`,
  `df.sort_by`, `df.group_by(...).aggregate(...)`.
- Mutating-looking verbs do not mutate: `with_column` returns a new frame. If a
  method mutates, its name must end with `!` and it must be justified in review.
- `DataFrame` is immutable. Treat every verb as returning a new frame that
  shares buffers where Arrow allows it.
- Name the column in every error, e.g.
  `Prism::ColumnNotFound.new("name: no such column (have: a, b, c)")`.

## Types

- Reuse `Arrow::DataType`, `Arrow::Schema`, `Arrow::Field`, `Arrow::RecordBatch`
  directly. Do not introduce parallel wrappers for these.
- Restrict parameters to the narrowest useful type. Prefer
  `Enumerable(String | Symbol)` over `Array(String)` for name lists so callers
  can pass either.
- Expressions are structs over an abstract struct. Do not add mutable state to
  an `Expr`.

## Never patch `lib/`

`lib/arrow-cr` and `lib/parquet-cr` are symlinks to sibling checkouts. Editing
files there:

- does not commit to this repository;
- silently changes the dependency for every project on this machine;
- will be lost on `shards update`.

If a dependency is wrong, reproduce it, file upstream, and record the workaround
in `plans/plan.md` §15.

## Never reopen `Arrow` or `Parquet`

Do not add `module Arrow` blocks in this shard. `arrow-cr` owns that namespace,
and reopening it makes `Prism` only half-requireable (its types would exist only
if the caller also required the right files in the right order). All wrapping
also avoids name collisions when `arrow-cr` adds types.

## Errors

- Raise `Prism::Error` subclasses for dataframe-level misuse: unknown column,
  duplicate name, unsupported dtype combination, bad argument mix.
- Let `Arrow::ArrowError` and `Parquet::ParquetError` propagate when the failure
  is genuinely in that layer. They carry precise context and callers may match
  them.
- Do not rescue and re-raise as a generic `Exception`.
- Every public method that can fail documents which errors it raises.

## Documentation

- Public classes and methods get a comment starting with the thing it does, not
  with the signature repeated. Use `#` doc comments so `make docs` renders them.
- Reference the dependency function being wrapped when it matters, e.g.
  "wraps `Arrow.filter_record_batch`".
- Semantics that differ from Arrow get an explicit note in the doc comment and
  in `plans/plan.md` §8.
- Keep `README.md` about *what the library is and how to use it*; development and
  dependency notes belong in [development.md](development.md).

## Crystal idioms worth knowing here

- `Expr#==` deliberately returns `Expr`, not `Bool`. Never rely on `==` for
  truthiness, never use `Expr` as a `Hash` key, and never write `should eq` on
  an expression (any non-nil object is truthy). Use `same_as?` or `key`.
- `&` binds tighter than `==` in Crystal. Boolean expression composition needs
  parentheses; prefer `Expr#and` / `Expr#or` in new code.
- `ArrayBase` is not `Enumerable` and has no `to_a`. Use `Prism::Values` for
  dtype-dispatched extraction; do not add a dtype `case` anywhere else.
- `value`/`value?` on Arrow arrays return the raw physical slot (`0.0` for a
  null float). Use `[]` / `[]?` for null-aware access.
- `select` is a keyword (channel select): a receiverless `select(...)` inside
  `DataFrame` parses as the keyword. Use `self.select(...)` internally.
- Arrow's `Field#with_name` / `with_metadata` / `with_nullable` mutate the
  receiver. Copy first (`field.copy.with_name(...)`) or you will rename the
  source frame's schema.
- Named-argument APIs use `**named` on a method (a `NamedTuple`), never a macro:
  a macro expands at the call site without the receiver.
- `Arrow::DataType::Kind` is a plain enum; use `kind.int64?` predicates rather
  than comparing to symbols.
- Avoid `not_nil!` on Arrow results. Kernels return `ArrayBase?` in some paths;
  handle the `nil` explicitly.

## Performance

- **Materialize only at edges.** A verb must not call `to_arrow`, `to_a`, or
  `Arrow.concat_batches`. Reduce per chunk and fold the partial results; the
  zero-chunk specs in `spec/prism/series_spec.cr` pin this property.
- Do not copy buffers the operation does not need to change. Element-wise verbs
  map over chunks; `select` projects.
- Prefer `Arrow.take_record_batch` over per-row Crystal loops for any row
  selection.
- Build arrays with Arrow builders, not by boxing Crystal values into `Array` and
  re-wrapping.
- Measure before optimizing; put measurements in `bench/` (Phase 9), not in
  comments.

## Expressions that read more than one row

An expression's `eval` sees one chunk, and almost every node is happy with that.
Three are not: `fill_null(strategy:)`, `shift`/`diff` and `rank`. The rules that
follow from that (Phases 39–43):

- **A node that reads neighbours goes through `Prism::EvalState`,** never through
  its own closure over the frame. The verbs build one state per call beside
  `TypeCache` and the CSE set, and hand it to `EvalContext` with the chunk's
  position; a derived batch (a group slice, a sorted batch) has no position and
  is handled within itself.
- **Pick the cheaper shape by where the neighbour is.** Behind (`:forward`, a
  positive shift): stream, keeping only the carry. Ahead or everywhere
  (`:backward`, a negative shift, `rank`): evaluate the operand once for the frame,
  run the kernel once, cache the per-chunk slices.
- **Ask the cache before evaluating.** A whole-column node that evaluates its
  operand and then finds a cached slice pays a full evaluation per chunk for
  nothing.
- **Override `element_wise?` to `false`** on every such node. Pushdown, the
  Parquet reader and the grouping fallback read that flag; a node that forgets it
  gets pushed into a reader that sees a subset of rows.
- **Specify the two-chunk case.** A window bug is invisible on a single batch: it
  produces the right answer for the wrong reason and a different answer once the
  frame is split.

## Folding partial results

Reduce per chunk, then fold the partials. The fold must use the **same overflow
rule as the kernel** it folds: `Arrow.sum` wraps, so an integer sum folds with
Crystal's `&+`; a checked `+` makes the answer depend on how many chunks the
column arrived in (Phase 46). Floats have no `&+`, so the fold branches on
`Int::Primitive` with a macro rather than at run time.

## Schema claims

- **A claim must be true, and it belongs to the verb that knows the fact.** A
  group is never empty, so `group_by` may claim non-null where a whole-column
  aggregate over a zero-row frame may not; `Agg#nullable?` therefore stays
  conservative and `GroupBy#result_schema` applies the group fact.
- **Union a claim, never intersect it.** `concat` marks a column nullable when any
  row-carrying input is; the looser flag is always legal (Arrow allows a nullable
  field to hold no nulls), while the tighter one is a promise about data the frame
  has not seen.
- **Validation must match the decoder.** Typed frames validate with
  `Typed.accepts?` — "does this column decode to the declared Crystal type?" — not
  with the exact dtype the declaration builds. A check stricter than the consumer
  rejects data that works.
- **Do not evaluate to learn a dtype.** `fold_out_of_range` reads
  `operand.dtype(schema)`; probing by evaluating costs a second evaluation per
  chunk and corrupts any node with per-execution state (Phase 41).

## Crystal arithmetic and conversion, at the pin

Verified against Crystal 1.22.3, because a port that assumes otherwise is wrong:

- `+ - * **` are **checked** and raise `OverflowError`; `&+ &- &* &**` wrap.
- `to_i8`/`to_u8` raise when the value does not fit; `to_i8!`/`to_u8!` **wrap**
  (`300 → 44`, `128 → -128`, `(-1).to_u8! → 255`), which is exactly Polars'
  `CastOptions::Overflowing` for integer sources. Float sources are different:
  `to_i8!` on `300.7` truncates then wraps (`-16`), and Polars does **not** wrap
  float→integer at all.
- **Mixed-width arithmetic runs in the left operand's type.** `2 * day` with
  `day : Int64` raises `OverflowError` because `2` is an `Int32`; `day * 2` stays
  `Int64`. Put the wide side first, or suffix the literal (`2_i64`).
- `unsafe_as` reinterprets bytes and requires equal sizes; it is not a numeric
  conversion. `unsafe_trunc` does not exist.

## One rule, one place

- **A duplicated rule drifts.** `Series#compare` once restated the coercion rule
  and disagreed with it (it refused a widening the expression performs); Series
  arithmetic and comparisons now build the same `Binary` node over a temporary
  frame, so there is nothing to drift.
- **Composition is a contract too.** `diff` is `col - col.shift(n)`; pinning
  `diff`'s chunked values is what stops a future rewrite from bypassing the
  window.
- **A mirror assertion is the red state.** When a rule changes, its old spec
  states the old behaviour; rewriting that spec *first* is what makes the change
  a decision rather than an accident.

## Review checklist

- [ ] New public API is documented and listed in the plan's API section if
      user-facing.
- [ ] Specs cover values, schema, nulls, and error paths.
- [ ] Chunking behaviour is deliberate and tested.
- [ ] No `lib/` changes; no `module Arrow`/`module Parquet` blocks.
- [ ] `make format-check lint docs-lint test` passes.
- [ ] Anything reading neighbouring rows overrides `element_wise?` and has a
      two-chunk spec.
- [ ] Anything folding partials uses the kernel's overflow rule.
- [ ] A tightened schema claim was checked against `concat`, `hstack` and `join`.
- [ ] Docs claims that name a verb have a runnable line (an example or a spec).
- [ ] Docs describe how to test, not what the suite currently covers: no spec
      counts, no per-file coverage lists. The plan's **Gates** line is the single
      record of the suite's size, and the Polars page is the single record of the
      examples.
