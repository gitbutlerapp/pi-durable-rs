//! Port of packages/chord/test/context/abort-origin.test.ts at upstream 0b251093e.
//!
//! Tests of where an abort came from (`src/context/abort-origin.ts`, ERNDL-1190): a signal Chord links to several
//! sources remembers the one that aborted it first, through links of links; it keeps nothing once dropped.
//!
//! `withLinkedAbortSignal` comes from packages/chord/src/host/ctx.ts, which is out of scope (Chord's host, PLAN.md
//! section 2): [`with_linked_abort_signal`] below is the minimum these tests need, ported from it. sync/paths.toml
//! maps that function to this file, so the sync follows upstream's changes to it.

use std::sync::{Arc, Mutex};

use chord::context::abort_origin::abort_from;
use chord::context::{Context, with_abort_signal, without_abort_signal};
use pi_js::abort::{AbortController, AbortListenerId, AbortSignal, WeakAbortSignal};

/// Upstream's `{ context, release }`.
struct Linked {
    context: Context,
    release: Box<dyn Fn() + Send + Sync>,
}

/// Port of `withLinkedAbortSignal` from packages/chord/src/host/ctx.ts at upstream 0b251093e: a child of `context`
/// aborted by `signal` and by the caller's signal (the caller's reason first) until `release()`; it remembers which
/// aborted it (`abortOrigin`). Without a caller's signal the child is aborted by `signal` itself and `release` does
/// nothing. Listeners hold their sources weakly, so a source and its listener do not keep each other alive.
fn with_linked_abort_signal(signal: &AbortSignal, context: &Context) -> Linked {
    let Some(caller) = context.abort_signal().cloned() else {
        return Linked {
            context: with_abort_signal(signal, context),
            release: Box::new(|| {}),
        };
    };
    let linked = AbortController::new();
    let listeners: Arc<Mutex<Vec<(WeakAbortSignal, AbortListenerId)>>> = Arc::default();
    let release = {
        let listeners = listeners.clone();
        move || {
            let removed = std::mem::take(&mut *listeners.lock().unwrap());
            for (source, forward) in removed {
                if let Some(source) = source.upgrade() {
                    source.remove_abort_listener(forward);
                }
            }
        }
    };
    let sources = [caller, signal.clone()];
    if let Some(aborted) = sources.iter().find(|source| source.aborted()) {
        abort_from(&linked, aborted);
    } else {
        for source in &sources {
            let release = release.clone();
            let linked = linked.clone();
            let weak = source.downgrade();
            let Some(forward) = source.add_abort_listener_or_run(move || {
                release();
                if let Some(source) = weak.upgrade() {
                    abort_from(&linked, &source);
                }
            }) else {
                break;
            };
            listeners
                .lock()
                .unwrap()
                .push((source.downgrade(), forward));
        }
    }
    Linked {
        context: with_abort_signal(linked.signal(), &without_abort_signal(context)),
        release: Box::new(release),
    }
}

mod the_origin_of_an_abort {
    use chord::context::BACKGROUND_CONTEXT as context;
    use chord::context::abort_origin::{abort_from, abort_origin};
    use chord::context::with_abort_signal;
    use pi_js::abort::AbortController;

    use super::with_linked_abort_signal;
    use crate::context::error;
    use crate::support::expect_collected;

    #[test]
    fn is_the_signal_itself_when_nothing_linked_it_and_the_first_source_of_a_linked_signal() {
        let own = AbortController::new();
        assert_eq!(&abort_origin(own.signal()), own.signal());
        let caller = AbortController::new();
        let attempt = AbortController::new();
        let linked = with_linked_abort_signal(
            attempt.signal(),
            &with_abort_signal(caller.signal(), &context),
        );
        caller.abort(Some(error("cancelled")));
        attempt.abort(Some(error("ended")));
        let signal = linked.context.abort_signal().unwrap();
        assert_eq!(
            (abort_origin(signal), signal.reason().unwrap().to_string()),
            (caller.signal().clone(), "cancelled".to_owned())
        );
        (linked.release)();
    }

    #[test]
    fn is_followed_back_through_a_link_of_a_link_also_to_a_source_aborted_before_the_link_was_made()
    {
        let attempt = AbortController::new();
        let reference = AbortController::new();
        attempt.abort(Some(error("ended")));
        let call = with_linked_abort_signal(
            reference.signal(),
            &with_abort_signal(AbortController::new().signal(), &context),
        );
        let handler = with_linked_abort_signal(attempt.signal(), &call.context);
        assert_eq!(
            &abort_origin(handler.context.abort_signal().unwrap()),
            attempt.signal()
        );
        reference.abort(Some(error("released")));
        let nested = with_linked_abort_signal(AbortController::new().signal(), &call.context);
        assert_eq!(
            &abort_origin(nested.context.abort_signal().unwrap()),
            reference.signal()
        );
    }

    #[tokio::test]
    async fn keeps_nothing_of_a_linked_signal_once_it_is_dropped_gc() {
        let source = AbortController::new();
        let mut linked = Some(AbortController::new());
        let signal = linked.as_ref().unwrap().signal().downgrade();
        abort_from(linked.as_ref().unwrap(), source.signal());
        linked = None;
        assert!(linked.is_none());
        expect_collected(&[&signal]).await;
    }
}
