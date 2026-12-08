//! `expect_collected` and what it uses. Rust frees a value when its last owner drops it; there is no collector to run.

use pi_durable_rs_js::abort::WeakAbortSignal;

/// A weak reference, JavaScript's `WeakRef`: `collected` is `ref.deref() === undefined`.
pub trait Collectable {
    fn collected(&self) -> bool;
}

impl<T: ?Sized> Collectable for std::sync::Weak<T> {
    fn collected(&self) -> bool {
        self.strong_count() == 0
    }
}

impl Collectable for pi_durable_rs_js::WeakText {
    fn collected(&self) -> bool {
        self.strong_count() == 0
    }
}

impl<T: ?Sized> Collectable for std::rc::Weak<T> {
    fn collected(&self) -> bool {
        self.strong_count() == 0
    }
}

impl Collectable for WeakAbortSignal {
    fn collected(&self) -> bool {
        self.upgrade().is_none()
    }
}

/// Lets pending work run, up to ten rounds, until every reference is gone, then checks that each is. TypeScript chord
/// runs the garbage collector each round; Rust frees on drop, so the rounds only let tasks that still own a value
/// finish.
pub async fn expect_collected(refs: &[&dyn Collectable]) {
    for _round in 0..10 {
        if refs.iter().all(|reference| reference.collected()) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        refs.iter()
            .map(|reference| reference.collected())
            .collect::<Vec<_>>(),
        refs.iter().map(|_| true).collect::<Vec<_>>()
    );
}
