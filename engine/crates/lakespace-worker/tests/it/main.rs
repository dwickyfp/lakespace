//! Executor startup runs locally. The separate-process Iceberg acceptance
//! test additionally needs the catalog stack (`engine/catalog-stack/`).
//!
//! ```sh
//! cargo test --release -p lakespace-worker --test it -- --ignored --nocapture
//! ```

mod cluster;
