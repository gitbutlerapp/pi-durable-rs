//! Port of packages/durable/test/setup-document-retention.ts at upstream 0b251093e.
//!
//! Vitest loads the upstream file for every test file: `PI_DURABLE_DOCUMENT_RETENTION_MS` sets the document retention
//! of every Session that keeps the default, so the suite can run with each unattached document evicted right after use
//! (`npm run test:evicting`). Rust has no per-file setup hook, so `session_support::open_test_session()` calls
//! [`setup`], which applies the variable once per test binary.

use std::sync::Once;

use pi_durable::session::session::set_default_document_retention;

static SETUP: Once = Once::new();

/// Apply `PI_DURABLE_DOCUMENT_RETENTION_MS`, once.
pub fn setup() {
    SETUP.call_once(|| {
        let Ok(forced) = std::env::var("PI_DURABLE_DOCUMENT_RETENTION_MS") else {
            return;
        };
        // `Number(forced)`: text that is not a number is NaN, which keeps the default.
        let ms = forced.trim().parse::<f64>().unwrap_or(f64::NAN);
        set_default_document_retention(ms);
    });
}
