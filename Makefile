CRYSTAL ?= crystal
AMEBA   ?= ameba
RUMDL   ?= rumdl
SHARDS  ?= shards

.PHONY: all install update format format-check lint docs-lint test examples bench docs clean sidecars

all: format-check lint docs-lint test

# macOS AppleDouble sidecars on exFAT volumes match Crystal's *_spec.cr glob
# and break test discovery, so strip them before every code-facing target.
sidecars:
	@find . -name '._*' -not -path './.git/*' -delete 2>/dev/null || true

install:
	$(SHARDS) install

update:
	$(SHARDS) update

format: sidecars
	$(CRYSTAL) tool format src spec bench examples

format-check: sidecars
	$(CRYSTAL) tool format --check src spec bench examples

lint: sidecars
	$(AMEBA) src spec bench examples

# Markdown lint (README, CLAUDE.md, docs/, plans/). Fails loudly when rumdl is
# absent instead of skipping: a gate that silently passes is worse than one that
# is missing. `.rumdl.toml` exempts fenced output, tables, `spec/`, `lib/`,
# `temp/`, `CHANGELOG.md` and the append-only `shard_issues/` reports.
docs-lint: sidecars
	@command -v $(RUMDL) >/dev/null 2>&1 || { \
		echo "$(RUMDL) not found: install it (see docs/development.md#prerequisites)"; \
		exit 1; }
	$(RUMDL) check .

test: sidecars
	$(CRYSTAL) spec

# Builds and runs every example except the interactive viewer (which needs a
# terminal); `spec/examples_spec.cr` runs the same files under PRISM_EXAMPLE_SPECS.
# Each one costs a dependency compile, so this target is slow rather than wrong.
examples: sidecars
	@for file in $$(ls examples/*.cr | grep -v '/viewer.cr$$'); do \
		echo "--- $$file"; \
		$(CRYSTAL) run --no-color "$$file" || exit 1; \
	done

bench: sidecars
	$(CRYSTAL) run --release bench/main.cr

docs: sidecars
	$(CRYSTAL) docs -o api

clean: sidecars
	@mkdir -p temp
	@find temp -mindepth 1 -delete
	@rm -rf .crystal-cache api
