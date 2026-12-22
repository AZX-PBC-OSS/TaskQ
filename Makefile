.PHONY: help install env test test-fast test-e2e test-system test-otel clean-e2e test-docs-examples test-cov lint format type-check dead-code clean build css lint-js security docs docs-serve bench bench-save bench-check bench-profile bench-matrix bench-stall test-contended soak-contended

help:
	@echo "Available commands:"
	@echo "  make install      - Install package, all extras, and all development dependency groups"
	@echo "  make test         - Run all tests (parallel)"
	@echo "  make test-fast    - Run non-integration tests (parallel)"
	@echo "  make test-e2e      - Run e2e tests (containerized workers; serial)"
	@echo "  make test-system   - Run the system-e2e tier (worker-subprocess lifecycles; -n 2)"
	@echo "  make test-otel    - Run the OTLP round-trip validation lane (collector container; serial)"
	@echo "  make clean-e2e    - Remove e2e Docker strays and legacy repo-root dist-e2e-* wheel dirs"
	@echo "  make lint         - Run ruff linter"
	@echo "  make format       - Format code with ruff"
	@echo "  make type-check   - Run pyright type checker"
	@echo "  make dead-code    - Run vulture dead-code detection ([tool.vulture] in pyproject.toml)"
	@echo "  make clean        - Clean build artifacts"
	@echo "  make build        - Clean and build package"
	@echo "  make css          - Rebuild admin UI CSS from Tailwind source"
	@echo "  make lint-js      - Lint the first-party Admin UI JavaScript (oxlint)"
	@echo "  make security     - Run pip-audit vulnerability scan"
	@echo "  make docs         - Build docs with mkdocs (--strict)"
	@echo "  make docs-serve   - Serve docs locally for preview"
	@echo "  make bench        - Run the A/B benchmark suite (benchmarks/bench_hotspots.py)"
	@echo "  make bench-save   - Save a benchmark baseline (benchmarks/results/baseline.json)"
	@echo "  make bench-check  - Regression-gate the current run vs the saved baseline"
	@echo "  make bench-profile- Profile a single hotspot (default: di; see profile_hotspot.py)"
	@echo "  make bench-matrix - Run benchmarks across Python 3.12/3.13/3.14 (uv; needs uv)"
	@echo "  make bench-stall  - Run the event-loop stall probes"
	@echo "  make test-contended - Run the contended-CPU lane (runner + PG pinned to one core)"
	@echo "  make soak-contended - Baseline-vs-contended soak over the benchmark engines"

# ---------------------------------------------------------------------------
# Environment discipline. Mirrors the policy comment at the top of
# .github/workflows/ci.yaml.
#
# Exactly one place in this file builds the environment (the `env` target).
# Everything that runs out of it goes through $(UVRUN), which is
# `uv run --no-sync`.
#
# Why that matters: a bare `uv run` re-resolves the interpreter and re-syncs on
# every invocation. Its implicit sync is inexact, so it will not uninstall an
# extra that is already there -- but when it decides the venv it found is on
# the wrong interpreter, it REMOVES that venv and rebuilds it from the DEFAULT
# dependency set. Every extra and every non-default group is gone, and the
# command that triggered it was something as innocent as `make lint`. This
# repo's .python-version is 3.14, so any venv built on another interpreter is
# one bare `uv run` away from being discarded.
#
# $(SYNC_ARGS) is the single definition of what a complete TaskQ development
# environment contains. `--group e2e` is included because `type-check` and
# `test-e2e` both need containerspec; keeping it out of the shared definition
# is what would make those two targets the only ones that quietly re-sync.
# `--group typeprobe` is the same argument for the negative type checks: the
# gate invokes both of its pinned checkers by name, and the `dev` group carries
# only pyright, so without this group a complete environment cannot run it.
UVRUN := uv run --no-sync
SYNC_ARGS := --locked --all-extras --group dev --group e2e --group typeprobe

# `--locked`, never `--frozen`: both refuse to re-resolve, so neither can
# install a version uv.lock never described. They differ on what happens when
# pyproject.toml and uv.lock disagree -- `--frozen` ignores it and installs a
# set silently missing a newly added dependency, `--locked` fails and tells you
# to run `uv lock`. Failing is the useful behaviour.
install:
	uv sync $(SYNC_ARGS)

# The prerequisite every target below takes, so `make test` works on a fresh
# clone without any target ever pruning the environment as a side effect.
#
# The check is `uv sync --check` (a ~40ms no-op when the environment already
# matches) rather than a file-mtime rule against pyproject.toml/uv.lock. An
# mtime rule is fooled by the exact accident this whole change exists to
# prevent: a manual `uv sync` that prunes the extras also refreshes the venv's
# mtime, so make would consider the environment fresh and every --no-sync
# target would then run against the pruned set in silence. `--check` compares
# the environment against what SYNC_ARGS asks for, so it notices.
env:
	@uv sync --check $(SYNC_ARGS) >/dev/null 2>&1 || uv sync $(SYNC_ARGS)

test: env
	$(UVRUN) pytest -n 4

test-cov: env
	$(UVRUN) pytest -n 4 --cov=taskq --cov-report=term-missing --cov-report=html --cov-fail-under=90

# THE WORKFLOWS-SCOPED COVERAGE GATE: the scoped branch floor as an honest
# CI-leg-shaped gate. The wf pin suite + the attack probes run UNDER the
# scoped tracer, then the gate checks the number — and REFUSES a stale tree
# (the data predating the head, or a dirty source tree): the recorded
# artifact carries the HEAD SHA the number was measured on, and a mismatch
# fails the gate.
#
# THE LIST IS THE WALK: the wf pin files are DIRECTORY-DERIVED
# (`ls tests/test_wf_*.py`), never a hand-maintained
# list — a hand list drifts (a new pin file unwired = its executions
# invisible to the coverage number, the gate reporting 90% of a partially
# seen suite). With the derivation, the drift class is structurally
# impossible: a pin file that exists is IN the run, by construction.
# (A pin that sniffed the Makefile's file list against a second list was
# the exact structure-coupling this derivation removes; its behavioral
# residue — the scoped run EXECUTES the pin files — lives on as the
# measured assert in tests/test_wf_coverage_gate.py. The three explicit
# tests/ paths below are the deliberate NON-wf-named additions.)
# Exclude `slow` scale soaks (`slow-suite`) and `load_sensitive` wall-clock
# timing guards (`load-sensitive` serial lane), matching CI's `coverage-shard`
# filter: neither belongs under parallel `-n 4 --cov-branch` tracing.
test-wf-cov: env
	$(UVRUN) pytest \
		$(shell ls tests/test_wf_*.py 2>/dev/null) \
		tests/test_worker_execution_seam.py tests/probes_validator_rules.py \
		tests/probes_coverage_closers.py \
		-m "not slow and not load_sensitive" \
		-n 4 --cov=src/taskq/workflows --cov-branch --cov-report=term
	$(UVRUN) python scripts/check_wf_coverage.py

test-fast: env
	$(UVRUN) pytest -n 4 -m "not integration"

# Contended-CPU lane: the runner (and every process it spawns) and the suite's
# PG/Dragonfly containers share one core, so deadline, budget, lease, and
# watchdog logic runs under real starvation. Run it solo; see the script header.
test-contended: env
	scripts/test-contended.sh --core 0 --workers 2 --repeat 3

# Soak lane: wraps the existing benchmark engines (stress_dispatch,
# soak_cardinality) in the same pinning profiles and reports deltas.
soak-contended: env
	scripts/soak-contended.sh --core 0 --repeat 3

# `--group e2e` belongs in SYNC_ARGS, not on this line: passing it to `uv run`
# would ask uv to sync a second time, which is what --no-sync exists to stop.
test-e2e: env
	$(UVRUN) pytest --e2e -m e2e tests/e2e

# The OTLP validation lane: TaskQ worker exporter wiring pushed through a real
# collector container and asserted from its exported file output. Same shape as
# test-e2e: serial (one collector per module), opt-in only, Docker required.
test-otel: env
	$(UVRUN) pytest --otel-validation -m otel_validation tests/otel_validation

# The system-e2e tier: stateful, multi-process lifecycle simulations
# (rolling deploys, leader kills, broker outages, cancel storms,
# misbehaving fleets, sustained load) driven through real worker
# SUBPROCESSES against the shared PG + Dragonfly pair. Opt-in only
# (collection is gated by --system-e2e in the root conftest), Docker
# required for the containers; -n 2 like the slow lane, every scenario
# xdist-safe by construction.
test-system: env
	$(UVRUN) pytest --system-e2e -m system tests/system_e2e

# The docs-example tier: every ```python fence in docs/** (and README) that
# is not tagged `no-exec` runs in its own subprocess against the real
# package, a per-example PG schema, and the shared Redis container. Opt-in
# via the env var the module gates on (TASKQ_DOCS_EXAMPLES=1), Docker
# required. See tests/test_docs_examples.py for the fence-tag convention.
# The recipe sets the env var and runs both docs gate files, mirroring the
# docs lane in .github/workflows/ci.yaml.
test-docs-examples: env
	TASKQ_DOCS_EXAMPLES=1 $(UVRUN) pytest tests/test_docs_examples.py tests/test_docs_no_exec_apis.py --fail-on-skip --timeout=300

# Manual cleanup of e2e Docker strays and legacy pre-upgrade repo-root
# `dist-e2e-*` wheel directories: stale test containers and pid-suffixed
# networks, pid-owned worker/example images whose owner pid is dead (including
# crashed runs' leftovers), legacy `taskq-e2e-worker:sha-*` images, and
# pre-upgrade `dist-e2e-wheels/` / dead-owner `dist-e2e-<pid>/` directories.
# Current wheel builds use short-lived OS tempdirs cleaned up when the build
# returns (and left to the OS temp reaper if hard-killed with SIGKILL), while
# normal session teardown removes that run's image. Follows the env discipline
# like everything else: the script imports the docker SDK, which only the e2e
# dependency group provides, so it runs through $(UVRUN) after `env`.
clean-e2e: env
	$(UVRUN) python scripts/clean_e2e.py

lint: env
	$(UVRUN) ruff check .
	$(UVRUN) ruff format --check .

format: env
	$(UVRUN) ruff format .
	$(UVRUN) ruff check --fix .

type-check: env
	$(UVRUN) pyright src/taskq tests examples

# The dead-code gate: vulture's config (paths, confidence floor, the three
# protocol-signature names) is [tool.vulture] in pyproject.toml, so the target
# carries no arguments of its own.
dead-code: env
	$(UVRUN) vulture

clean:
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info
	rm -rf .pytest_cache
	rm -rf .mypy_cache
	rm -rf .ruff_cache
	rm -rf htmlcov
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete

# `uv build` resolves its own isolated PEP 517 build environment and never
# touches .venv, so it takes no `env` prerequisite and no --no-sync.
build: clean
	uv build

css:
	npm ci
	npm run build

# The first-party Admin JavaScript static gate. `npm ci`, not `npm install`:
# the lock exactly as CI installs it, so a stale package-lock.json fails here
# instead of on the runner. `lint:js` in package.json is the gate's single
# definition (oxlint over src/taskq/web/static), and .oxlintrc.json holds
# the browser environment, Alpine/lucide globals, *.min.js ignore, and severities.
lint-js:
	npm ci
	npm run lint:js

# pip-audit is already declared in the `dev` group and therefore resolved by
# uv.lock; `--with pip-audit` would inject a second, separately resolved copy
# that shadows the locked one, so it is not used here either.
security: env
	$(UVRUN) pip-audit

docs: env
	$(UVRUN) mkdocs build --strict

docs-serve: env
	$(UVRUN) mkdocs serve

# ---------------------------------------------------------------------------
# Benchmark toolkit (see benchmarks/README.md for the ops manual).
#
# `bench` runs the full A/B suite and drops a gitignored history file in
# benchmarks/results/. `bench-save` writes the canonical baseline that
# `bench-check` gates against: a bench regresses only when it is slower by
# MORE than 1.20x relative AND more than 100 ns/op absolute (medians of
# interleaved batches; both conditions required so sub-microsecond benches
# don't flip the gate on timer jitter). `bench-check` exits 1 on regression
# or correctness mismatch, 2 on missing baseline — wire it into CI after
# committing a fresh baseline.json.
bench: env
	$(UVRUN) python benchmarks/run_bench.py

bench-save: env
	$(UVRUN) python benchmarks/run_bench.py --save-baseline

bench-check: env
	$(UVRUN) python benchmarks/run_bench.py --check

# Default hotspot is the DI solve (the dispatch hot path). Pass a different
# one or an engine with: make bench-profile BENCH_ARGS="jsonb --engine pyinstrument"
BENCH_ARGS ?=
bench-profile: env
	$(UVRUN) python benchmarks/profile_hotspot.py $(BENCH_ARGS)

# Builds its own uv venvs under .bench-matrix/ per version; does NOT go
# through `env`/$(UVRUN) on purpose — the repo venv is not involved.
bench-matrix:
	bash benchmarks/run_matrix.sh

bench-stall: env
	$(UVRUN) python benchmarks/run_bench.py --stall
