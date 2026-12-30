# W5 R14 operational approval

On 2026-12-30, repository owner `dwickyfp` explicitly approved the
TPC-H SF1 benchmark for [W5 prerequisite R14](W5_CUTOVER_PLAN.md#r14-operational-decision)
in the LakeSpace project conversation. This record documents that decision
separately from the [technical review](BASELINE.md#w5-r14-sign-off) in #907.

[CI run 47771873869, job 146470713494](https://github.com/dwickyfp/lakespace/actions/runs/47771873869/job/146470713494)
tested the release gateway at `b00f9a3fc50724a935c69df6a09f613e0665995c` on
one host with four CPUs. All 22 queries matched DuckDB on both Iceberg and
Parquet. The sum of warm query medians was 16.0635 seconds on Iceberg and
3.4412 seconds on Parquet.

The approval covers this SF1 baseline only. Recovery and rollback remain
in the [M6 exit review](../production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#native-engine-m6-exit-review).
The owner [deferred the production capacity benchmark and operational and security signoff](../production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#deferred-production-notes).
[Release authorization](../../../RELEASING.md#versions) remains separate.
