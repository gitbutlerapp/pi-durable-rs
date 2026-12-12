//! Where an abort came from (ERNDL-1190): a signal Chord links to several sources (a call's to its caller's and its
//! attempt's) remembers the one that aborted it first, so whoever reads an aborted context can tell whose end it was
//! (a transaction its own object's end cancelled is not reported; one its caller cancelled is).
//!
//! The `WeakMap` from linked signal to source is an `Origin` attached to the linked signal (`AbortSignal::attach`),
//! which lives exactly as long as the signal, as a `WeakMap` entry does.

use pi_durable_rs_js::abort::{AbortController, AbortSignal};

/// The source a linked signal was aborted by, set as it aborts (only then: nothing is kept for a signal that never
/// aborts). It lives as long as its linked signal.
#[derive(Clone)]
struct Origin(AbortSignal);

/// Aborts `linked` with `source`'s reason, remembering `source` as what aborted it; nothing when `linked` is aborted
/// already: its first cause stays its cause.
pub fn abort_from(linked: &AbortController, source: &AbortSignal) {
    if linked.signal().aborted() {
        return;
    }
    linked.signal().attach(Origin(source.clone()));
    linked.abort(source.reason());
}

/// The signal whose abort ended `signal`: followed back through every linked signal to the first source, or itself.
pub fn abort_origin(signal: &AbortSignal) -> AbortSignal {
    let mut origin = signal.clone();
    while let Some(Origin(source)) = origin.attached::<Origin>() {
        origin = source;
    }
    origin
}
