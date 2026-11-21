# Development

## Checkout layout

Clone it anywhere; `shards install` fetches both dependencies from GitHub into
`lib/`:

```text
prism/
├── src/prism.cr        # entrypoint: require "prism"
├── src/prism/          # library code
├── spec/               # mirrors src/prism/
├── examples/           # runnable README workflows
├── bench/              # the 1e6-row harness
├── docs/               # operator docs
└── plans/plan.md       # implementation plan — the resume source of truth
```

The shard is `prism`, the entrypoint is `src/prism.cr`, and the repository is
[`dsisnero/prism`](https://github.com/dsisnero/prism).

If you happen to have `arrow-cr` and `parquet-cr` checked out as siblings, you
can develop against them instead of the published copies (see *Dependencies*).
`lib/` is a dependency copy, so reading it is encouraged and patching it is
forbidden: see [Coding Guidelines](coding-guidelines.md#never-patch-lib).

## Dependencies

The published `shard.yml` depends on GitHub, so `shards install` works for
everyone:

```yaml
dependencies:
  prism:
    github: dsisnero/prism
# resolves transitively:
#   arrow-cr:    github: dsisnero/arrow-cr, branch: main
#   parquet-cr:  github: dsisnero/parquet-cr, branch: main
```

Both are pinned to `branch: main` explicitly rather than a tag, so consumers
track the dependencies' heads while all three shards are still moving together.
`shard.lock` records the resolved commits, so a checkout is reproducible even
though the constraint is a branch. Revisit tag pinning once the trio stabilises.

To hack on `arrow-cr` or `parquet-cr` themselves, point the two dependencies at
your sibling checkouts instead (`path: ../arrow-cr`, `path: ../parquet-cr`);
`lib/` is gitignored either way, and `shard.lock` is too, so the swap never
lands in a commit. Note that shards refuses one shard name from two sources, so
`parquet-cr`'s own `arrow-cr` dependency must point at the same place.

`development_dependencies` add three things that are not needed to *use* Prism:
`ameba`, `lipgloss` (for `require "prism/lipgloss"` styled tables) and
`bubbletea` + `bubbles` (for `examples/viewer.cr`). `lipgloss` comes from GitHub
rather than a sibling checkout because `bubbletea` depends on it and shards
refuses two sources for one name.

## Prerequisites

- Crystal **1.22.2** or newer (`shard.yml` pins `>= 1.22.2`)
- `shards`
- `ameba` for lint, `rumdl` for Markdown lint (`make docs-lint`, a gate: it
  fails loudly when `rumdl` is missing rather than skipping)
- A C toolchain for `snappy`, `brotli`, `zinc`, `flint` (Parquet compression)

## First run

```bash
make install     # shards install
make test        # crystal spec (778 examples)
make docs-lint   # rumdl over README, CLAUDE.md, docs/ and plans/
```

`make all` runs the three gates in the order CI would: `format-check`, `lint`,
`docs-lint`, `test`.

The first compile is slow: `arrow-cr` is ~42k lines and `parquet-cr` ~52k, and
Crystal compiles both into every spec binary. A warm run of the full suite is
typically 20–60 s including the dependency compile. Iterating on one file with
`crystal spec spec/prism/expr_spec.cr` does not avoid the dependency compile;
budget for it.

`make bench` compiles the same dependency graph in `--release` (the first build
can take a while — the whole surface is optimized at O3, and considerably longer
while the machine is busy) and prints the 1e6-row table; the scenarios and
current numbers are in [benchmarks.md](benchmarks.md). Its fixtures are generated
into `temp/bench/`, so nothing is committed.

## Repository layout

```text
src/prism.cr            # entrypoint: requires everything, Prism::VERSION
src/prism/              # all library code, one directory per concern
spec/                   # mirrors src/prism/
examples/               # runnable README workflows (make examples); six follow
                        # the Polars user guide chapter by chapter
bench/                  # benchmarks (make bench); see docs/benchmarks.md
plans/plan.md           # implementation plan — the resume source of truth
docs/                   # operator docs, linked from README
temp/                   # gitignored scratch; generated fixtures live here
Makefile                # the only supported command surface
```

`plans/inventory/`, `vendor/`, and upstream submodules do not exist here — this
shard wraps two ports rather than porting upstream source itself.

## Adding a verb

1. Decide whether it is **element-wise** (maps over chunks) or **ordering**
   (must collapse to one batch). That choice dictates the implementation shape;
   see [architecture.md](architecture.md#chunking).
2. Validate column names first and raise `Prism::ColumnNotFound` with the name.
3. Spec it with: values, resulting schema, null handling, and a chunk-count
   assertion for element-wise verbs.
4. Add the method to the API table in `plans/plan.md` if it is user-facing.

## Adding an aggregate

1. Add the method to `Expr` returning an `Agg` node.
2. Add a `dtype` rule (this is where `mean`'s integer promotion lives).
3. Add the executor case, including the all-null and empty-group behaviour.
4. Assert that grouped results equal a naive per-key reference loop.

## Working with the dependencies

Read their sources directly under `lib/`:

- `lib/arrow-cr/src/arrow/record_batch.cr`, `filter.cr`, `take.cr`, `sort.cr`,
  `partition.cr`, `numeric.cr`, `cmp.cr`, `aggregate.cr`
- `lib/parquet-cr/src/parquet/arrow/arrow_reader.cr`,
  `arrow_writer.cr`, `mod.cr` (projection), `filter.cr`

Do not rely on memory for signatures. The real ones differ from the obvious
guess in several places worth re-checking every time:

- `Arrow` kernels are module functions (`Arrow.filter_record_batch`), not batch
  methods.
- `RecordBatch` exposes `num_rows` **and** `row_count`; `column_by_name` returns
  `ArrayBase?`.
- Verify the dependency API before designing around it. Two accessors that look
  interchangeable are not: `value?` is bounds-only, `[]?` is null-aware.
- `Parquet::Arrow::ArrowWriter#write` — *not* `write_batch`.
- `ArrowWriter` takes an `IO`, never a path; the reader builder takes a
  `File::FileReader`, never a path.
- `Parquet::Compression` is a struct: `Parquet::Compression::SNAPPY`,
  `Parquet::Compression.zstd(3)`.
- `ArrayBase` has no `to_a`; typed leaf arrays do. Use `Prism::Values`.

## Reporting an upstream problem

If a kernel is missing or returns a wrong result:

1. Reproduce it in `temp/repro_<topic>.cr` with the smallest possible input.
2. Check whether the same input works in `arrow-rs` semantics (the port is
   behaviour-faithful, so a mismatch is a dependency bug).
3. File it against `dsisnero/arrow-cr` or `dsisnero/parquet-cr`.
4. Write the report to `shard_issues/<shard>.<n>.md` — a self-contained failure
   description with a runnable reproducer, expected vs actual, and the analysis.
   Numbers are per shard and continue across repos (for example
   `parquet-cr.1` lives in `amazon_data`, so this repo starts at
   `parquet-cr.2`). When the fix lands and Prism is updated to it, record the
   verification at the top of the report and rename the file to
   `shard_issues/<shard>.done.<n>.md`: a fixed report is **kept**, not deleted,
   because its reproducer is what re-proves the fix after the next
   `shards update`. The status line names the fixing commit and the pin it was
   last confirmed against.
5. Record the workaround and a link to that file in `plans/plan.md`.

Never edit `lib/*/src/` and commit — the symlink means the change lands in the
dependency's working tree, not this repo, and it will silently disappear.

## Where things live

`src/prism/` is split by concern rather than by verb:

| Directory / file | What it owns |
| --- | --- |
| `expression/` | the AST (`nodes.cr`, `kernel_nodes.cr`), evaluation (`expr.cr`: `EvalContext`, `EvalState`, `Datums`), coercion, literals, CSE, the type cache |
| `verbs/` | `select`, `filter`, `mutate` (`with_column`, `cast`, `fill_null`), `sort`, `distinct` |
| `plan/` | the lazy plan nodes, optimizer, scans |
| `io/` | `parquet.cr`, `csv.cr`, `ipc.cr` |
| `group_by.cr`, `grouped_agg.cr` | grouping, the vectorized aggregate tier, per-group fallbacks |
| `join.cr`, `combine.cr` | joins, `concat`, `hstack` |
| `series.cr`, `values.cr` | the column type and value materialization |
| `typed.cr` | `define_schema`, typed frames and rows |
| `sort_engine.cr`, `row_keys.cr` | the dtype-driven sort decision and row encoding |

## Environment notes

This checkout is on an exFAT volume, so macOS writes AppleDouble `._*` sidecars.
Two symptoms:

- A `._foo_spec.cr` sidecar matches `spec/**/*_spec.cr` and breaks compilation.
  The `Makefile` deletes sidecars before `format`, `lint`, and `test`.
- Git may print `non-monotonic index .git/objects/pack/._pack-*.idx`. Fix with
  `find .git -name '._*' -delete`.

## Releasing

1. Run both opt-in suites: `PRISM_COMPILE_SPECS=1 PRISM_EXAMPLE_SPECS=1 make test`,
   plus `make lint`, `make docs-lint` and `make format-check`. The plan's
   **Gates** line is the only place that records the current example count.
2. Move `CHANGELOG.md`'s `Unreleased` entries under the new version heading and
   refresh the **Where we are** block in `plans/plan.md`.
3. Bump the version in `shard.yml` and `Prism::VERSION` (`src/prism.cr`) — a
   spec asserts they match.
4. Commit, then `git tag -a vX.Y.Z -m ...` and `git push origin main vX.Y.Z`.
5. `gh release create vX.Y.Z --title vX.Y.Z --notes-file …` with the changelog
   section as the body.

Two things to keep in mind:

- **Dependency sources must agree.** `shard.yml` depends on GitHub, and shards
  refuses one shard name from two sources, so a transitive `path:` dependency
  anywhere in the graph makes the whole install unresolvable. `parquet-cr` had
  exactly that (`arrow-cr: path: ../arrow-cr`) and it had to be fixed upstream
  before v0.1.0 could be installed by anyone.
- **Verify as a consumer before tagging.** Clone into a temp directory, add
  `prism: github: dsisnero/prism` to a fresh `shard.yml`, `shards install`, and
  `require "prism"` from a program. That is the only check that exercises the
  published graph rather than `lib/`.
