//! The harness check: Rust runs the whole scenario as oracle/run-scenario.mjs does (fixtures/scenarios/README.md),
//! with the same clock, timers and random generator, and its dump and events equal `dump.json` and `events.jsonl`.

use crate::{Outcome, Scenario};

pub fn check(_scenario: &Scenario) -> Outcome {
    Outcome::NotYet("task diff-harness-scenarios".into())
}
