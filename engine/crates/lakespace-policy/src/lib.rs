//! The LakeSpace policy engine (ADR-003 D1): roles, role grants, privileges, and
//! row access and masking policies, served to the planner as a
//! [`PolicyProvider`](lakespace_sql::plan::policy::PolicyProvider).
//!
//! [`Governance::load`] reads LakeSpace governance statements;
//! [`Governance::from_store`] builds the same state from the PostgreSQL policy
//! store, which the gateway reads. [`LakeSpacePolicy::compile`] compiles the
//! policies through the LakeSpace planner.

pub mod ownership;
pub mod provider;
pub mod store;

pub use provider::LakeSpacePolicy;
pub use store::{Governance, Object, ScopedKind, TableName};
