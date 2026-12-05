//! Differential tests against TypeScript at the pin through pi-oracle.
#![allow(dead_code)]

// The scenario runner of the pi_durable_scenarios target, for tests that run a scenario in both implementations. Its
// stage modules name the items they share as `crate::...`, so they are re-exported here.
#[path = "../scenarios/main.rs"]
#[allow(unused)]
mod scenarios;
pub use scenarios::{
    Outcome, Scenario, normalize_dump, stage_harness, stage_provider, stage_storage,
};

mod cache_retention;
mod codemode_journal;
mod crash;
mod pi_images;
