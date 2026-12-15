//! Where a query's preparation time goes, added up over the process.
//!
//! The gateway measures a statement's whole preparation (its `prepare`
//! stage); these counters split the part spent in this crate for a query:
//!
//! - `parse`: parsing and validating the statement;
//! - `logical`: planning it, catalog table loads included;
//! - `govern`: authorizing it and applying the role's policies;
//! - `physical`: the physical plan, from the governed logical plan to a
//!   stream ready to read.
//!
//! Counters only grow (microseconds); the gateway publishes them with its
//! stages.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// One part of a query's preparation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Parse,
    Logical,
    Govern,
    Physical,
}

impl Part {
    pub const ALL: [Part; 4] = [Part::Parse, Part::Logical, Part::Govern, Part::Physical];

    pub fn label(self) -> &'static str {
        match self {
            Part::Parse => "parse",
            Part::Logical => "logical",
            Part::Govern => "govern",
            Part::Physical => "physical",
        }
    }
}

static TOTALS: [AtomicU64; Part::ALL.len()] = [const { AtomicU64::new(0) }; Part::ALL.len()];

/// Adds the time since `started` to `part`.
pub fn add(part: Part, started: Instant) {
    TOTALS[part as usize].fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
}

/// Every part with its label and total, in a fixed order.
pub fn snapshot() -> Vec<(&'static str, u64)> {
    Part::ALL
        .iter()
        .map(|p| (p.label(), TOTALS[*p as usize].load(Ordering::Relaxed)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_add_up() {
        let before = snapshot();
        add(
            Part::Govern,
            Instant::now() - std::time::Duration::from_millis(2),
        );
        let after = snapshot();
        assert_eq!(after[2].0, "govern");
        assert!(after[2].1 - before[2].1 >= 2_000);
    }
}
