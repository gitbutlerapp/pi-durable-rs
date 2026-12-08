//! A case that fails (its timeout, the hang guard, among the causes) prints the
//! waits it was stuck in (`pending.rs`).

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
