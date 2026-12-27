//! The core of `LakeSpaceDistributedIcebergScan`.
//!
//! - [`planner`] pins a snapshot and plans row-group-aligned scan ranges.
//! - [`exec`] reads one planned partition with iceberg-rust's delete-aware reader.
//! - [`codec`] carries bindings and scan descriptors through Ballista.
//! - [`storage`] resolves storage per process; plans hold profile names only.
//!
//! Not wired into the LakeSpace product path yet (see `engine/AGENTS.md`).

#[cfg(feature = "test-cache-observation")]
pub mod cache_observation;
pub mod catalog;
pub mod codec;
pub mod declared;
mod decoded;
pub mod descriptor;
pub mod evidence;
pub mod exec;
pub mod filters;
pub mod io_cache;
pub mod io_stats;
pub mod legacy;
pub mod parquet_read;
pub mod planner;
pub mod provider;
pub mod selectivity;
pub mod stats;
pub mod storage;
pub mod task;
pub mod tokens;

pub use codec::{LakeSpaceLogicalCodec, LakeSpacePhysicalCodec, PayloadObserver};
pub use exec::{LakeSpaceDistributedIcebergScanExec, LakeSpaceSliceableResolver};
pub use planner::{BindOptions, ReadSchema};
pub use provider::LakeSpaceIcebergTableProvider;
pub use storage::{AddedProfiles, ObjectInfo, StorageProfile, StorageProfiles};
