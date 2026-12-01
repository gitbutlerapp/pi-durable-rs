//! The storage check: Rust's SQLite storage applies the batches of `commits.jsonl` to a fresh file, one
//! `Storage::commit` call per recorded `call`, gets the recorded seqs, and the file's normalized dump
//! (`crate::normalize_dump`) equals `dump.json`.

use crate::{Outcome, Scenario};

pub fn check(_scenario: &Scenario) -> Outcome {
    Outcome::NotYet("task scenarios-storage".into())
}
