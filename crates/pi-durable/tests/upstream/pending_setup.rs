//! Port of packages/durable/test/pending-setup.ts at upstream 867444aa6.
//!
//! Loaded by vitest for every test file: a case that fails (its timeout, the hang guard, among the causes) prints the
//! waits it was stuck in (`pending.rs`).
//!
//! Deviations from upstream:
//! - Rust has no per-case hooks. [`setup`] installs a panic hook once per test binary, which prints the waits the
//!   panicking thread has under way (`onTestFailed`) before the default hook's message. The wait helpers call it, as
//!   `session_support::open_test_session()` calls `setup_document_retention::setup()`.
//! - `beforeEach`'s `takePendingWaits()` has nothing to forget: libtest runs every case on a new thread, and a wait
//!   ends when its guard drops, also when its case unwinds.

use std::sync::Once;

use crate::pending::take_pending_waits;

static SETUP: Once = Once::new();

/// Print the waits under way when a case fails, once installed.
pub fn setup() {
    SETUP.call_once(|| {
        let default = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let waits = take_pending_waits();
            if !waits.is_empty() {
                eprintln!(
                    "waits under way when the case failed:\n{}",
                    waits.join("\n")
                );
            }
            default(info);
        }));
    });
}
