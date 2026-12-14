//! Iceberg read-path tests, linked into one binary. Select a module with a
//! name filter, e.g. `cargo test -p lakespace-iceberg --test it -- --ignored g2_lite::`.

mod g2_lite;
mod metadata_aggregates;
mod plan_safety;
mod pruning;
mod read_caches;
mod vended_overlap;
