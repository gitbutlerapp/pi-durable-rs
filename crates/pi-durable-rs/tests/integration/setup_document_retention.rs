//! `PI_DURABLE_DOCUMENT_RETENTION_MS` sets the document retention of every Session that keeps the default, so the suite
//! can run with each unattached document evicted right after use. `session_support::open_test_session()` calls
//! [`setup`], which applies the variable once per test binary.

use std::sync::Once;

use pi_durable_rs::session::session::set_default_document_retention;

static SETUP: Once = Once::new();

/// Apply `PI_DURABLE_DOCUMENT_RETENTION_MS`, once.
pub fn setup() {
    SETUP.call_once(|| {
        let Ok(forced) = std::env::var("PI_DURABLE_DOCUMENT_RETENTION_MS") else {
            return;
        };
        set_default_document_retention(pi_durable_rs_js::string_to_number(&forced));
    });
}
