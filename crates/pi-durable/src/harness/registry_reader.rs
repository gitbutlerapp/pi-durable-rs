//! Port of packages/durable/src/harness/registry-reader.ts at upstream 0b251093e.
//!
//! A Harness's registry over a Chord registry (Chord v2 slice 8 §5): the composed value of p3's extensions registry,
//! read as Durable's `RegistryReader`.
//!
//! Deviations from upstream: Chord registries (packages/chord/src/registries/registry.ts) and native sources
//! (packages/chord/src/state/native-source.ts) are not ported, and no task ports them. [`RegistryValue`],
//! [`NativeObserver`] and [`NativeObservation`] declare the part of them this reader uses. sync/paths.toml maps those
//! three declarations to this file, so the sync follows upstream's changes to them.

use std::sync::Arc;

use chord::context::Context;
use chord::watch::{NativeWatchCall, WatchEnd};

use crate::harness::types::{
    AsToolRegistration, RegistryListener, RegistryReader, RegistrySnapshot, Unsubscribe,
};
use crate::types::Detach;

/// `NativeObserver` of native-source.ts.
///
/// A synchronous observer of a native source (Durable's observer shape): `advance` is called inside the batch that
/// changed the source, so it only records; `end` once, when the source ended (`ended`) or the observer's context was
/// aborted (`aborted`). Not ported: packages/chord/src/state/native-source.ts.
pub trait NativeObserver<T>: Send + Sync {
    /// The source's call of this batch: its new value, or a failure it may recover from.
    fn advance(&self, call: NativeWatchCall<T>, context: &Context);
    /// The observer is detached for good with `end`.
    fn end(&self, end: WatchEnd);
}

/// `NativeObservation` of native-source.ts.
///
/// What `observe` gives: the value the observer starts at, and how to detach it (Durable's `Observation`).
pub struct NativeObservation<T> {
    pub value: T,
    pub detach: Detach,
}

/// The part of a Chord `RegistryValue` this reader uses: its current composition, and its observation. Not ported:
/// packages/chord/src/registries/registry.ts.
pub trait RegistryValue<V>: Send + Sync {
    /// The current composition; the last good one while `compose` fails.
    fn value(&self) -> V;
    fn observe(
        &self,
        observer: Arc<dyn NativeObserver<V>>,
        context: &Context,
    ) -> NativeObservation<V>;
}

/// The observer `subscribe` attaches: it calls the listener on every good composition.
struct Listener {
    listener: RegistryListener,
}

impl<V> NativeObserver<V> for Listener {
    fn advance(&self, call: NativeWatchCall<V>, _context: &Context) {
        // A failed composition keeps the last snapshot: nothing to reconsider.
        if let NativeWatchCall::Value { .. } = call {
            (self.listener)();
        }
    }

    fn end(&self, _end: WatchEnd) {}
}

struct Reader<T: AsToolRegistration> {
    value: Arc<dyn RegistryValue<Arc<dyn RegistrySnapshot<T>>>>,
    context: Context,
}

impl<T: AsToolRegistration> RegistryReader<T> for Reader<T> {
    fn snapshot(&self) -> Arc<dyn RegistrySnapshot<T>> {
        self.value.value()
    }

    fn subscribe(&self, listener: RegistryListener) -> Unsubscribe {
        let detach = self
            .value
            .observe(Arc::new(Listener { listener }), &self.context)
            .detach;
        Arc::new(move || {
            detach();
            Ok(())
        })
    }
}

/// A `RegistryReader` over a Chord registry value whose composition is a registry snapshot: `snapshot()` reads the
/// current composition (the last good one while `compose` fails), `subscribe` observes its compositions, its listener
/// called synchronously inside the Chord batch that composed (so it only wakes the scheduler; a Chord call there
/// throws `invalid/reentrant`). `context` is the observation's: aborting it detaches every listener.
pub fn registry_reader<T: AsToolRegistration>(
    value: Arc<dyn RegistryValue<Arc<dyn RegistrySnapshot<T>>>>,
    context: &Context,
) -> Arc<dyn RegistryReader<T>> {
    Arc::new(Reader {
        value,
        context: context.clone(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use parking_lot::Mutex;
    use pi_js::AbortReason;
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::harness::registry::create_default_registry;
    use crate::harness::types::ToolRegistration;

    type Snapshot = Arc<dyn RegistrySnapshot<ToolRegistration>>;

    #[derive(Default)]
    struct FakeValue {
        observers: Mutex<Vec<Arc<dyn NativeObserver<Snapshot>>>>,
        detached: Arc<AtomicUsize>,
    }

    impl RegistryValue<Snapshot> for FakeValue {
        fn value(&self) -> Snapshot {
            create_default_registry().snapshot()
        }

        fn observe(
            &self,
            observer: Arc<dyn NativeObserver<Snapshot>>,
            _context: &Context,
        ) -> NativeObservation<Snapshot> {
            self.observers.lock().push(observer);
            let detached = self.detached.clone();
            NativeObservation {
                value: self.value(),
                detach: Arc::new(move || {
                    detached.fetch_add(1, Ordering::SeqCst);
                }),
            }
        }
    }

    #[test]
    fn calls_the_listener_on_good_compositions_only() {
        let value = Arc::new(FakeValue::default());
        let context = chord::context::BACKGROUND_CONTEXT.clone();
        let reader = registry_reader(value.clone(), &context);
        assert_eq!(reader.snapshot().tasks().len(), 3);
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let detach = reader.subscribe(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        let observer = value.observers.lock()[0].clone();
        observer.advance(
            NativeWatchCall::Value {
                value: value.value(),
            },
            &context,
        );
        observer.advance(
            NativeWatchCall::Failed {
                error: AbortReason::error(chord::watch::PlainError {
                    message: "compose".into(),
                }),
            },
            &context,
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        detach().unwrap();
        assert_eq!(value.detached.load(Ordering::SeqCst), 1);
    }
}
