# Performance rules

These rules say how LakeSpace performance is measured, compared, claimed and
recorded. The method and history live in
[PERFORMANCE_HISTORY](../architecture/native-engine/PERFORMANCE_HISTORY.md)
and [BASELINE](../architecture/native-engine/BASELINE.md); the CI benchmark
is the `engine-tpch` job, and larger scale factors and paired trials run in
[bench.yml](../../.github/workflows/bench.yml).

## Measuring

### PRF-001 · Benchmark once, at the end of a batch of work

- **Level:** MUST
- **Scope:** all
- **Rule:** A contributor MUST implement every item of a planned batch first and run the full benchmark once at the end, not after each small step.
- **Why:** Each full run takes a long time, and a series of small runs spends it on noise instead of on the work.
- **Check:** Review
- **Exceptions:** A focused microbenchmark or a single-query check while diagnosing one change; the owner asks for an intermediate run.
- **Source:** Owner, 16 Dec 2026 ("tuntaskan semua baru benchmark, jangan dikit2 benchmark")

### PRF-002 · Runs are compared by ratios within one run

- **Level:** MUST
- **Scope:** all
- **Rule:** A comparison MUST use ratios taken within one run (LakeSpace against StarRocks or DuckDB on the same runner, or change against base in one paired run) and MUST NOT compare totals from different runs.
- **Why:** Shared CI runners vary by up to about a third between runs; the same code took 5.88 s in one run and 7.81 s in another.
- **Check:** Review
- **Exceptions:** None.

### PRF-003 · A performance change is judged by a same-run A/B

- **Level:** MUST
- **Scope:** `engine/`
- **Rule:** A change made to speed LakeSpace up MUST be judged by a same-run A/B of the change against its base (the `paired-report` job in `bench.yml` or the A/B harness the history describes), and MUST NOT be merged as a speed-up when the A/B shows no gain beyond noise.
- **Why:** Without a paired comparison a lucky runner reads as a gain, and no-gain changes add complexity for nothing.
- **Check:** CI `paired-report`; Script `.github/scripts/paired_report.py`; Review
- **Exceptions:** A change that also fixes a correctness bug is judged on correctness, with its measured cost recorded.

### PRF-004 · Every benchmark answer is checked

- **Level:** MUST
- **Scope:** `engine/`, `.github/workflows/`
- **Rule:** Every benchmark query's answer MUST be checked against a reference result, and a run with a wrong answer MUST fail.
- **Why:** A fast wrong answer is a bug, not a speed-up.
- **Check:** CI `engine-tpch`
- **Exceptions:** None.

### PRF-005 · Benchmarks are not tuned per query

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A benchmark MUST NOT use result caches (`USE_CACHED_RESULT = FALSE` for LakeSpace) or settings tuned for particular queries, on LakeSpace or on the engines it is compared with.
- **Why:** Per-query tuning measures the tuning, not the engine users get.
- **Check:** Review
- **Exceptions:** The data block cache, which is a product feature and is measured as its own track (cache on and cache off).

## Claiming

### PRF-006 · A claim names its conditions

- **Level:** MUST
- **Scope:** all
- **Rule:** A performance claim MUST name the benchmark and scale factor, the track (cache on or off, cold or warm), the host and the number of repeats, and MUST name the run it comes from.
- **Why:** The same number means different things on SF1 warm and SF5 cold.
- **Check:** Review
- **Exceptions:** None.

### PRF-007 · One run shows a direction, not a trend

- **Level:** MUST
- **Scope:** all
- **Rule:** A result from a single run MUST be reported as a direction, and estimates MUST be labelled as estimates.
- **Why:** Runner noise can exceed the effect being measured.
- **Check:** Review
- **Exceptions:** None.

### PRF-008 · Results reach the owner as tables

- **Level:** MUST
- **Scope:** all
- **Rule:** A benchmark result reported to the owner MUST include a per-query table and a summary table (totals and the geometric mean against each compared engine).
- **Why:** The owner reads results per query and in summary to decide what to work on next.
- **Check:** Review
- **Exceptions:** None.
- **Source:** Owner, 14 Dec 2026 ("Nanti berikan benchmark table nya lagi")

### PRF-009 · Regressions are reported, not hidden

- **Level:** MUST
- **Scope:** `engine/`
- **Rule:** A change to the engine's read or write path MUST report any benchmark regression beyond noise that its A/B or final run shows, with the queries affected.
- **Why:** The owner's goal is for every query to beat the compared engines; a silent regression undoes earlier work.
- **Check:** Review
- **Exceptions:** None.

## Recording

### PRF-010 · Every performance pull request adds a history entry

- **Level:** MUST
- **Scope:** `engine/`, `docs/architecture/native-engine/`
- **Rule:** A pull request whose purpose is performance MUST add an entry at the top of the Entries section of [PERFORMANCE_HISTORY](../architecture/native-engine/PERFORMANCE_HISTORY.md) and a row to its Totals table, in the form its "How to add an entry" section gives.
- **Why:** The history keeps the next change comparable with the last, and stops a dropped idea from being tried again blind.
- **Check:** Review
- **Exceptions:** None.
- **Source:** Owner, 14 Dec 2026

### PRF-011 · Rejected ideas are recorded too

- **Level:** MUST
- **Scope:** `docs/architecture/native-engine/`
- **Rule:** An idea that was tried and measured but not merged MUST be recorded in PERFORMANCE_HISTORY with its measurement and the reason it was dropped.
- **Why:** The record of what did not help is as useful as the record of what did.
- **Check:** Review
- **Exceptions:** None.
