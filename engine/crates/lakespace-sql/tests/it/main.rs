//! Conformance, planner and session tests of lakespace-sql, linked into one
//! binary so the workspace links the stack once per crate. Each module was a
//! separate `tests/*.rs` file; select one with a name filter, e.g.
//! `cargo test -p lakespace-sql --test it ddl::`.

mod ai_functions;
mod alerts;
mod analyze;
mod answered;
mod asof;
mod autoload;
mod calc;
mod conformance_registry;
mod connections;
mod copy;
mod corpus;
mod ddl;
mod diff;
mod discovery;
mod distributed;
mod dml;
mod errors;
mod events;
mod frontend;
mod geography;
mod grammar_reference;
mod linked;
mod listing;
mod ml_functions;
mod notifications;
mod parameters;
mod pipes;
mod plan_cache;
mod plan_shape;
mod planner;
mod policy;
mod procedures;
mod progress;
mod queries;
mod row_change;
mod schedule;
mod schemas;
mod semantic;
mod semantic_compile;
mod session;
mod sql_functions;
mod stage_reads;
mod stages;
mod stream_pipelines;
mod streams;
mod support;
mod travel;
mod try_cast_errors;
mod unload;
mod vectors;
mod views;
