# Resuming Work

This is the first thing to read in a new session. It takes a few minutes to get
back to a known-good state.

## 1. Read where we are

- [`plans/plan.md`](../plans/plan.md) — start at the **Where we are** block. It
  names the current focus, the ordered "Next up" list, per-phase status, and
  the last commit and gate results. Do not re-derive state from git history.
- The current phase's checklist lower in the same file — it is the working
  queue for this session.

## 2. Confirm the checkout exists

This repository lives on an external volume. If the volume is not mounted, every
path under it is missing and every command fails with "No such file or
directory" — that is a mount problem, not a code problem. Check with:

```bash
ls -d "$(git rev-parse --show-toplevel)" 2>/dev/null || echo "volume not mounted"
```

## 3. Confirm the working tree

```bash
git log --oneline -10
git status
```

The last commit should be the previous feature, committed atomically. If the
tree is dirty, finish or stash before starting.

## 4. Confirm a clean baseline

```bash
make lint
make docs-lint   # Markdown; needs `rumdl` (see development.md#prerequisites)
make test
```

All three must pass before changing anything — the suite is 778 examples. The
first `make test` compiles `arrow-cr` and `parquet-cr` and takes roughly 20–60 s
on a warm cache; expect longer from cold.

Before a release, also run the opt-in suites — they shell out to the compiler and
are skipped by `make test` (783 examples with both):

```bash
PRISM_COMPILE_SPECS=1 PRISM_EXAMPLE_SPECS=1 make test
```

## 5. Pick the next feature

Take the first unchecked item in **Next up** (or the next `[ ]` in the current
phase). The named probe surfaces are all covered now, so a new phase usually
starts from one of: a consumer report, a dtype `arrow-cr` gains, an untried verb
combination, or a measurement that disagrees with a §14 claim. For each feature:

1. Confirm what the dependency actually provides before designing around it —
   read the relevant file under `lib/arrow-cr/src/` or `lib/parquet-cr/src/`.
   Do not guess signatures.
2. Write the spec first (red → green).
3. Satisfy the **Definition of done** in `CLAUDE.md` (API, specs, gates, plan
   status + **Where we are** refresh, divergence notes).
4. Commit atomically using the `feat: ...` message format.

## 6. Check dependency state

```bash
shards check               # or: make install
```

Both dependencies are installed from GitHub into `lib/`. To develop against
sibling checkouts instead (`path: ../arrow-cr`), see
[development.md](development.md#dependencies) — `lib/` and `shard.lock` are
gitignored, so the swap never lands in a commit.

## If the plan is split

When `plans/plan.md` grows too large it is split into `plans/<phase>.md` files.
In that case every split file is linked from `plans/plan.md`, which marks each
file complete/in-progress and names the file being worked on plus the next one
to start.

## Environment notes

This checkout lives on an exFAT volume, which writes AppleDouble `._*` sidecars.
A `._foo_spec.cr` sidecar matches Crystal's `*_spec.cr` glob and breaks test
discovery, so the `Makefile` strips them before `format`/`lint`/`test`. If git
prints `non-monotonic index .../._pack-*.idx`, delete them with:

```bash
find .git -name '._*' -delete
```
