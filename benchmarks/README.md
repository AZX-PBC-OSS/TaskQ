# Benchmark toolkit

Human-run measurement tools for TaskQ's hot paths, storage engines, and
workflows. Benchmark artifacts are written under `benchmarks/results/` unless
a command says otherwise. These measurements are investigation and
regression-review tools for people; they are not CI gates, and no wall-clock or
absolute RSS assertion runs in CI. See `tests/test_scan_budget.py` for the
deterministic plan-shape pins that run in the `load-sensitive` lane.

## Canonical inventory

Every retained runnable benchmark and its exact command:

| File | Role | Run |
|---|---|---|
| `workflow_scale.py` | Human-run workflow scale suite: static DAG throughput/latency, streaming chain throughput/backpressure, 50k-map-child RSS soak (peak plus least-squares slope), and `read_map_aggregate`/`RunReviewer` query counts with JSON `EXPLAIN (ANALYZE, BUFFERS)` plan summaries | `uv run --no-sync python benchmarks/workflow_scale.py --smoke` |
| `backlog_throughput.py` | Backlog campaign at real queue depth: claim latency p50/p95/p99 vs depth (1k to 1M), poll-vs-NOTIFY wakeup latency on a real worker, and dequeue throughput across a 1/4/16-worker ladder. Serial. Artifact: `results/backlog-throughput.json` | `uv run --no-sync python benchmarks/backlog_throughput.py [--dsn DSN] [--smoke] [--keep]` |
| `backlog_rss_soak.py` | Worker-loop memory soak: a real worker drains 50k jobs while the process samples RSS; records peak RSS and least-squares slope in bytes per job. Artifact: `results/backlog-rss-soak.json` | `uv run --no-sync python benchmarks/backlog_rss_soak.py [--jobs 50000] [--dsn DSN] [--smoke] [--keep]` |
| `archive_scale.py` | Archive at 10M rows, plain PostgreSQL vs hypertable plus columnstore: keyset pagination at depth, count queries, retention drain, and storage size. Serial. Artifact: `results/archive-scale.json` | `uv run --no-sync python benchmarks/archive_scale.py [--archive 10000000] [--pages 10000] [--keep]` |
| `timescale_tradeoffs.py` | TimescaleDB hypertable vs plain PostgreSQL A/B: retention sweeps, admin dashboard queries at 1M rows, write-path cost, and optional multi-scale sweep. Artifact: `results/timescale-tradeoffs.json` | `uv run --no-sync python benchmarks/timescale_tradeoffs.py [--scale-sweep] [--keep-containers]` |
| `timescale_compression.py` | Columnstore compression vs rowstore hypertable A/B for `jobs_archive`: storage ratio, cold archive reads, point lookups, expiry drain, and first-tick behavior. Artifact: `results/timescale-compression.json` | `uv run --no-sync python benchmarks/timescale_compression.py [--keep-containers]` |
| `latency_ladder.py` | End-to-end latency ladder (claim-to-start, SSE first frame, e2e completion) at concurrency 1/4/16, notify vs poll arms, with per-job correctness assertions | `uv run --no-sync python benchmarks/latency_ladder.py [--arm notify\|poll\|both] [--no-redis] [--ladder 1 4 16] [--rounds 5] [--json]` |
| `e2e_dispatch.py` | Real-PostgreSQL dispatch benchmark: enqueue, dispatch, terminal write, and sweep loop; EXPLAIN mode, COPY vs INSERT, and sweep round-trip cost | `uv run --no-sync python benchmarks/e2e_dispatch.py [--dsn DSN] [--mode e2e\|explain\|copy\|sweep] [--jobs 2000]` |
| `batch_reset_hotspot.py` | Per-job failure-counter reset cost on the batch-heavy terminal path plus `pg_stat_statements` share (needs an accessible PostgreSQL) | `uv run --no-sync python benchmarks/batch_reset_hotspot.py --jobs 2000 --batch-size 200` |
| `hotpath_load.py` | Profiling harness for a real worker under sustained load: worker, client, and orchestrate roles with cProfile, tracemalloc, `pg_stat_statements`, and idle-loop query sampling. Writes `results/hotpath-profile.json` | `uv run --no-sync python benchmarks/hotpath_load.py orchestrate --dsn "$TASKQ_PG_DSN" --schema tq_bench_hotpath --jobs 20000` |
| `loglevel_comparison.py` | Measures the CPU delta of `TASKQ_LOG_EVENTS_LEVEL=warning` on a real worker draining continuously enqueued jobs. Writes `results/loglevel-cpu-delta.{json,md}` | `uv run --no-sync python benchmarks/loglevel_comparison.py orchestrate --dsn "$TASKQ_PG_DSN" --jobs 4000` |
| `bench_hotspots.py` | In-process A/B harness (DI solver, JSONB, decode, cron, row decode, retry, keyed eviction, admin router marginal bind+include) with interleaved batches and correctness assertions | `uv run --no-sync python benchmarks/bench_hotspots.py [--only di,jsonb,admin] [--profile di] [--stall]` |
| `run_bench.py` | CLI runner around `bench_hotspots.py`: structured results, saved baselines, JSON output, and local baseline comparison | `uv run --no-sync python benchmarks/run_bench.py [--only di] [--stall] [--json]` |
| `bench_structlog_ctx.py` | Structlog contextvars, span-context, and per-line render cost with I/O excluded | `uv run --no-sync python benchmarks/bench_structlog_ctx.py [--json]` |
| `stress_dispatch.py` | Per-job dispatch CPU-path stress without PostgreSQL or network; prints jobs/sec | `uv run --no-sync python benchmarks/stress_dispatch.py` |
| `soak_cardinality.py` | Virtual-clock keyed-ref cardinality soak for the rate-limit registry (no PostgreSQL or Redis) | `uv run --no-sync python benchmarks/soak_cardinality.py [--memory] [--csv results/cardinality.csv]` |
| `gil_sample.py` | In-process GIL sampler and flamegraph fallback for macOS; writes `results/dispatch_gil.raw` and `results/dispatch_flame.svg` | `uv run --no-sync python benchmarks/gil_sample.py` |
| `profile_hotspot.py` | Profiles one named A/B bench under cProfile, pyinstrument, or the GIL sampler; artifacts land under `results/` | `uv run --no-sync python benchmarks/profile_hotspot.py [jsonb] [--engine cprofile\|pyinstrument\|gil-sampler]` |
| `example_image_spec.py` | Content-hashed containerspec image for the examples Compose stack; prints the tag or builds it | `uv run --no-sync python benchmarks/example_image_spec.py [--print-tag]` |
| `run_matrix.sh` | Runs the A/B suite across Python 3.12/3.13/3.14 using uv venvs under `.bench-matrix/` | `bash benchmarks/run_matrix.sh` |
| `bench_support.py` | Shared benchmark support: per-run schema names, smoke-safe artifact paths, ownership-labeled dynamic-port containers, schema cleanup, environment metadata, and RSS readers | library module; no CLI |
| `tors_harness.py` | Shared A/B statistics helpers (percentile, millisecond distribution, interleaved row dumps) | library module; no CLI |
| `results/` | Run history, baselines, and profiling artifacts. Only the canonical cited artifacts are tracked; the rest is gitignored | directory |

## Workflow scale suite

`benchmarks/workflow_scale.py` runs four independent modes against real
PostgreSQL. Each mode provisions its own unique schema and drops it on every
exit path unless `--keep` is supplied; when no `--dsn` is supplied, the script
starts one uniquely named, ownership-labeled PostgreSQL container on a
dynamic host port and removes it in `finally`.

```sh
# Fast end-to-end verification of all four modes (writes results/workflow-scale.smoke.json)
uv run --no-sync python benchmarks/workflow_scale.py --smoke

# One mode against the smoke-scaled workload
uv run --no-sync python benchmarks/workflow_scale.py --mode review --smoke

# Reuse an existing PostgreSQL instance
uv run --no-sync python benchmarks/workflow_scale.py --mode all --dsn "$TASKQ_PG_DSN"

# Retain the container and schemas for debugging
uv run --no-sync python benchmarks/workflow_scale.py --mode rss --keep
```

Modes:

- `dag`: creates a batch of static multi-stage DAG runs (source, map fan-out
  with a declared read-side aggregate, join, decision-recording summarize step,
  and finalize), drains them with a real in-process worker, and records node
  throughput plus end-to-end run latency percentiles.
- `stream`: creates a paged `chain_source` over a two-step typed-outcome chain
  under the workflow's `max_in_flight` bound, drains it with a real worker, and
  records record/node throughput plus the durable backpressure deferral count.
- `rss`: creates a workflow with 50,000 map-child nodes (fifty sequential map
  stages of one thousand children; scaled down under `--smoke`), samples
  current RSS on a child-completion cadence (Linux `/proc/self/status` VmRSS,
  `ps` fallback on macOS), and records peak RSS and the least-squares slope in
  bytes per completed map child.
- `review`: drains two runs of the DAG workflow, then measures query counts for
  `read_map_aggregate` (declared aggregate and explicit function) and the
  `RunReviewer` read surfaces (`get_run`, `list_steps`, `get_trace`,
  `list_decisions`, `get_step_io_view`, `list_runs`, `list_forks`,
  `diff_runs`). Every captured data statement also gets an
  `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` summary with planning and execution
  time, buffer totals, scan relations, indexes, and per-node actual rows. The
  `query_count` includes transaction boundaries and each call's bounded-read
  session setup statement, and `explained_statements` counts the data queries
  that also receive plan summaries.

Use `--mode {all,dag,stream,rss,review}` to select modes and `--out PATH` to
override the artifact path. By default, full runs write
`results/workflow-scale.json` and smoke runs write
`results/workflow-scale.smoke.json`, keeping canonical artifacts untouched. No
new dependency is required, and the suite is never wired into CI.

## Tracked canonical artifacts

The scale campaign's artifacts are tracked and are what the pins in
`tests/test_scan_budget.py` and the migration rationales cite:
`results/backlog-throughput.json`, `results/archive-scale.json`,
`results/archive-scale-before.json`, `results/backlog-rss-soak.json`,
`results/timescale-tradeoffs.json`, `results/timescale-tradeoffs-sweep.json`,
and `results/timescale-compression.json`. The local baseline comparison reads
`results/baseline.json`, and the cited profiling records
(`hotpath-profile.json`, `hotpath-profile.md`, `hotpath-fix-sweep-render.json`,
`loglevel-cpu-delta.md`, `batch-hotspot.md`, and the batch hotspot JSON runs)
are tracked as evidence. Everything else under `results/` is gitignored local
history.

## Scan-regression pins

`tests/test_scan_budget.py` pins plan shapes at depth (marked
`load_sensitive`: the serial lane, never under `-n`). It covers the dispatch
CTE and claimable probe at a 100k due backlog, the admin archive keyset pages
at a 100k archive, and the workflow hot reads. A regression to a scan, or to
the OR-wrapped cursor predicate that defeats the seek, goes red in CI.

## Quick spot-check

```sh
make bench                          # full A/B suite, human table
uv run --no-sync python benchmarks/run_bench.py --only di,jsonb   # subset
make bench-stall                    # plus event-loop stall probes
```

Every A/B run writes `results/run-<iso-ts>-<shortsha>.json` (gitignored).

The `admin` group compares the marginal bind+include cost of adding one app
to an admin mount: A is `AdminBlueprint.bind(...)` on an already-compiled
blueprint plus `FastAPI().include_router(...)`, and B is the full
`create_router(...)` factory plus `include_router(...)`, for workflows on and
off. The one-time blueprint compile and any `setup_admin_state(...)` call sit
outside the timed region, so the ratio is not total first-boot assembly.
Lower A is better, so a reported `speedup` below 1 is expected. The
correctness assertion checks that both paths produce the same route-table
fingerprint and that repeated binds allocate distinct per-app caches and
templates. FastAPI's lazy first-dispatch effective-route materialization is
also outside the measured assembly work.

## Save a baseline

```sh
make bench-save    # or: uv run --no-sync python benchmarks/run_bench.py --save-baseline
```

Writes `results/baseline.json` (canonical, tracked) and
`results/baseline-<pyver>-<shortsha>.json` (untracked copy).

Git metadata comes from the checkout containing `run_bench.py`, regardless
of the caller's working directory. The save is gated: it refuses (exit 2,
reasons on stderr, no baseline written) when Git cannot identify a commit,
the working tree is dirty, `--only` selected a subset of the suite, any bench
reports `correct: false`, or any bench's A-side spread exceeds 50% - medians
that unstable cannot serve as the comparison reference. The run's history
file is still written either way.
So the workflow is: land the code change first, then run `make bench-save`
on the clean committed tree, and commit the refreshed `baseline.json` as
its own follow-up commit.

## Local regression comparison

```sh
make bench-check    # exit 0 clean, 1 regression, 2 missing baseline
```

Compares the current run against `results/baseline.json` per bench name and
prints `bench / baseline / current / delta / verdict`. This is a local
comparison for the engineer running it, not a CI gate. The rule:

- Both sides are medians of interleaved batches, so the comparison uses the
  ratio of medians.
- A bench is a REGRESSION only when it is slower by both `> --threshold`
  (default 1.20x) and more than `--min-abs-delta` (default 100 ns/op).
  Requiring both conditions keeps sub-microsecond benches from flip-flopping
  on timer jitter.
- IMPROVED is symmetric; NEW and MISSING benches are reported and do not fail
  the comparison, but only when a NEW bench is correct.
- A correctness mismatch (`correct=False` in either run, including a NEW
  bench) is MISMATCH and fails the comparison, because a variant that stopped
  being output-identical is worse than a slow one.

## Cross-version matrix

```sh
make bench-matrix    # 3.12 + 3.13 + 3.14; needs uv (fetches interpreters)
BENCH_MATRIX_VERSIONS="3.12 3.14" bash benchmarks/run_matrix.sh   # subset
```

Creates one uv venv per version under `.bench-matrix/` (gitignored), installs
taskq editable with the `[fastapi]` extra and the profiling tools, runs
`run_bench.py --json` in each, collects the JSONs into
`results/matrix-<ts>/`, and prints a bench by version summary of A-side
medians. Fail-soft: an unavailable interpreter skips that version.

## Profiling spot-checks

```sh
make bench-profile                            # cProfile the DI bench (default hotspot)
uv run --no-sync python benchmarks/profile_hotspot.py jsonb    # named bench: jsonb|decode|cron|rows|retry|di|admin
uv run --no-sync python benchmarks/profile_hotspot.py cron --engine pyinstrument
uv run --no-sync python benchmarks/profile_hotspot.py --engine gil-sampler
```

`cprofile` is stdlib; `pyinstrument` falls back to `cprofile` with a warning
if not installed; `gil-sampler` runs the dispatch stress under
`gil_sample.py` and prints top GIL-holding leaf frames. Profiling artifacts
(`profile-*.txt`, `gil_dispatch-*.raw/.svg`) land in `results/`.

**py-spy on macOS needs root** (`task_for_pid`), which is usually unavailable,
which is why `gil_sample.py` exists: it samples `sys._current_frames()` from a
sampler thread around the same stress workload, producing the same GIL-holding
population py-spy `--gil` would report. On Linux, `py-spy` works without root:
`uv run py-spy record -o benchmarks/results/flip.svg --gil -- python
benchmarks/stress_dispatch.py`.

## Adding a new A/B bench

Write it in `bench_hotspots.py` following the house rules, then register it in
both `bench_hotspots.main()`'s dispatch and `run_bench.py`'s `BENCH_GROUP_NAMES`
and `_bench_groups()` so the runner and local comparison see it:

1. **Interleaved batches, always.** Measure A and B in alternating batches
   (`ab_bench()` does this) so thermal and frequency drift cancel; never run
   all of A then all of B.
2. **Correctness assertion required.** A bench that cannot prove B is
   output-identical to A must not report timings (`correct=False` fails the
   local comparison). Write the assertion before trusting any number.
3. **Honest variants.** B must implement the real proposal, not a stub that
   skips work A must do. Say in `note=` what B actually changes; the note
   travels into the JSON and the comparison table.
4. **Batch sizing.** Pick `batch` so one batch is about 0.1 to 10 ms of work:
   too small and timer resolution dominates; too large and interleaving stops
   canceling drift. Use `batch=1` (plus `batches`) for naturally batched work
   like 1000-row decodes; 200 to 500 for ns to microsecond-scale primitives.
   Keep `batches` odd: 5 to 7 suits most groups, while a noisy single-op
   assembly benchmark can use more to tighten its median.

## Results file schema

Written by `run_bench.py` to `results/run-*.json` and `results/baseline*.json`:

```jsonc
{
  "schema": 1,
  "timestamp": "2026-09-12T10:15:30.123456+00:00",  // UTC, ISO-8601
  "git_sha": "e89ba7a...",                           // "" when not a git repo
  "git_dirty": false,                                // true if uncommitted changes
  "python_version": "3.13.7",
  "platform": "macOS-15.6.1-arm64-arm-64bit",
  "cpu_brand": "Apple M4 Pro",
  "results": [                                       // one entry per A/B bench
    {
      "name": "jsonb_str[small] A=cur B=bytes",
      "a_ns": 3210.5,        // A-side median ns/op (the "current code" side)
      "b_ns": 987.6,         // B-side median ns/op (the variant)
      "speedup": 3.25,       // a_ns / b_ns
      "correct": true,       // B provably output-identical to A
      "a_spread": 0.07,      // (max-min)/median of A's batches; a save is refused above 0.50
      "note": ""             // harness annotation, travels to all tables
    }
  ],
  "stall_probes": [          // present only for --stall runs
    {"name": "cron burst 10k schedules (1 full burst)",
     "max_stall_ms": 3.2, "mean_stall_ms": 1.1, "wall_s": 2.01, "ticks": 1900}
  ]
}
```

The local comparison compares `results[].a_ns` per `name`; `stall_probes` are
recorded for trend-spotting, not compared.
