//! Port of packages/durable/src/harness/util.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `Waiters.add` returns a future, which settles once through `resolve`, `reject_all`, or cancellation of its
//!   context, as the promise does. Values and errors are cloned to every waiter of a key. Dropping the future before
//!   it settles withdraws the wait and removes its abort listener; a promise cannot be dropped.
//! - `closedError(session)` takes the Session's failure (`session.failure?.error`) directly.
//! - `optionalExtension` returns the extension as an `Option`, which is what `{ extension }` spreads.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Weak};

use chord::context::Context;
use futures::channel::oneshot;
use parking_lot::Mutex;
use pi_js::{AbortReason, RemoveListenerOnDrop};

use crate::errors::SessionFailed;
use crate::types::{ConversationId, Cursor, EntryQuery, Page};

type Sender<T> = oneshot::Sender<Result<T, AbortReason>>;

/// A pending wait: its id, its sender, and the abort listener on its context's signal, removed with the entry as
/// upstream's `waiter.promise.then(detach, detach)` removes it once the wait settles.
type Waiter<T> = (u64, Sender<T>, Option<RemoveListenerOnDrop>);

struct WaiterSets<K, T> {
    next: u64,
    sets: HashMap<K, Vec<Waiter<T>>>,
    /// Keys in first-added order, as a JavaScript `Map` iterates them.
    order: Vec<K>,
}

impl<K: Eq + Hash, T> WaiterSets<K, T> {
    /// Remove wait `id` of `key`, and `key` once it has no waits left. The caller drops what it returns after
    /// releasing the lock, since dropping its listener guard takes the signal's lock.
    fn take(&mut self, key: &K, id: u64) -> Option<Waiter<T>> {
        let set = self.sets.get_mut(key)?;
        let at = set.iter().position(|(waiter, ..)| *waiter == id)?;
        let waiter = set.remove(at);
        if set.is_empty() {
            self.sets.remove(key);
            self.order.retain(|other| other != key);
        }
        Some(waiter)
    }
}

/// Withdraws a wait whose future is dropped before it settles, with its abort listener: a caller that drops the wait
/// (`select!`, a timeout) leaves nothing behind on a long-lived signal. Upstream's promise cannot be dropped.
struct WithdrawOnDrop<K: Eq + Hash, T> {
    sets: Weak<Mutex<WaiterSets<K, T>>>,
    key: K,
    id: u64,
}

impl<K: Eq + Hash, T> Drop for WithdrawOnDrop<K, T> {
    fn drop(&mut self) {
        let Some(sets) = self.sets.upgrade() else {
            return;
        };
        let waiter = sets.lock().take(&self.key, self.id);
        drop(waiter);
    }
}

/// Pending waits by key. Each settles once: through `resolve`, `reject_all`, or cancellation of its context.
pub struct Waiters<K, T> {
    sets: Arc<Mutex<WaiterSets<K, T>>>,
}

impl<K, T> Default for Waiters<K, T> {
    fn default() -> Self {
        Self {
            sets: Arc::new(Mutex::new(WaiterSets {
                next: 0,
                sets: HashMap::new(),
                order: Vec::new(),
            })),
        }
    }
}

impl<K, T> Waiters<K, T>
where
    K: Clone + Eq + Hash + Send + 'static,
    T: Clone + Send + 'static,
{
    pub fn new() -> Self {
        Self::default()
    }

    /// A wait on `key`. It rejects with the context's reason once the context is aborted, also when it already is.
    /// Dropping the future before it settles withdraws the wait.
    pub fn add(
        &self,
        key: K,
        context: &Context,
    ) -> impl Future<Output = Result<T, AbortReason>> + Send + 'static + use<K, T> {
        let signal = context.abort_signal().cloned();
        let (sender, receiver) = oneshot::channel();
        let mut withdraw = None;
        match signal.as_ref().and_then(|signal| signal.reason()) {
            Some(reason) => {
                let _ = sender.send(Err(reason));
            }
            None => {
                let id = {
                    let mut sets = self.sets.lock();
                    let id = sets.next;
                    sets.next += 1;
                    if !sets.sets.contains_key(&key) {
                        sets.order.push(key.clone());
                    }
                    sets.sets
                        .entry(key.clone())
                        .or_default()
                        .push((id, sender, None));
                    id
                };
                if let Some(signal) = signal {
                    let sets = Arc::downgrade(&self.sets);
                    let weak = signal.downgrade();
                    let abort_key = key.clone();
                    let on_abort = move || {
                        let Some(sets) = sets.upgrade() else { return };
                        let waiter = sets.lock().take(&abort_key, id);
                        let reason = weak.upgrade().and_then(|signal| signal.reason());
                        if let (Some((_, waiter, _)), Some(reason)) = (waiter, reason) {
                            let _ = waiter.send(Err(reason));
                        }
                    };
                    // Run at once when another thread aborted the context since the check above.
                    if let Some(guard) = signal.add_abort_listener_or_run_guard(on_abort) {
                        let mut sets = self.sets.lock();
                        let entry = sets
                            .sets
                            .get_mut(&key)
                            .and_then(|set| set.iter_mut().find(|(waiter, ..)| *waiter == id));
                        match entry {
                            Some((.., listener)) => *listener = Some(guard),
                            // Settled since it was added: its listener goes now, outside the lock.
                            None => {
                                drop(sets);
                                drop(guard);
                            }
                        }
                    }
                }
                withdraw = Some(WithdrawOnDrop {
                    sets: Arc::downgrade(&self.sets),
                    key,
                    id,
                });
            }
        }
        async move {
            let _withdraw = withdraw;
            receiver.await.unwrap_or_else(|_| Err(closed_waiters()))
        }
    }

    pub fn keys(&self) -> Vec<K> {
        self.sets.lock().order.clone()
    }

    pub fn resolve(&self, key: &K, value: T) {
        let set = {
            let mut sets = self.sets.lock();
            sets.order.retain(|other| other != key);
            sets.sets.remove(key)
        };
        for (_, waiter, _) in set.unwrap_or_default() {
            let _ = waiter.send(Ok(value.clone()));
        }
    }

    pub fn reject_all(&self, error: AbortReason) {
        let sets = {
            let mut sets = self.sets.lock();
            let order = std::mem::take(&mut sets.order);
            let mut removed = std::mem::take(&mut sets.sets);
            order
                .into_iter()
                .filter_map(|key| removed.remove(&key))
                .collect::<Vec<_>>()
        };
        for set in sets {
            for (_, waiter, _) in set {
                let _ = waiter.send(Err(error.clone()));
            }
        }
    }
}

/// What a wait settles with when its `Waiters` is dropped before settling it.
fn closed_waiters() -> AbortReason {
    AbortReason::error(chord::watch::PlainError {
        message: "Waiters dropped".into(),
    })
}

/// Every item of a paginated scan, in page order.
pub async fn scan_all<T, F, Fut>(mut scan: F) -> Result<Vec<T>, AbortReason>
where
    F: FnMut(Option<Cursor>) -> Fut,
    Fut: Future<Output = Result<Page<T, Cursor>, AbortReason>>,
{
    let mut items = Vec::new();
    let mut cursor: Option<Cursor> = None;
    loop {
        let page = scan(cursor.take()).await?;
        items.extend(page.items);
        cursor = page.next;
        if cursor.is_none() {
            return Ok(items);
        }
    }
}

/// What a closed Harness rejects with: `SessionFailed` with the cause when it closed because the Session failed.
pub fn closed_error(failure: Option<&AbortReason>) -> AbortReason {
    match failure {
        None => AbortReason::error(chord::watch::PlainError {
            message: "Harness is closed".into(),
        }),
        Some(error) => AbortReason::error(SessionFailed::new(error.clone())),
    }
}

/// `{ extension }` when the extension is known.
pub fn optional_extension(extension: Option<&str>) -> Option<String> {
    extension.map(str::to_string)
}

/// The scan of conversation `conversation_id`'s history that `query` asks for, without fields an untyped caller added.
pub fn conversation_entries(conversation_id: ConversationId, query: &EntryQuery) -> EntryQuery {
    EntryQuery {
        conversation_id,
        min_entry_id: query.min_entry_id,
        max_entry_id: query.max_entry_id,
        order: query.order,
    }
}

#[cfg(test)]
mod tests {
    use chord::context::{BACKGROUND_CONTEXT, with_abort_signal};
    use pi_js::AbortController;
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::errors::SessionFailed;
    use crate::types::ScanOrder;

    fn plain(message: &str) -> AbortReason {
        AbortReason::error(chord::watch::PlainError {
            message: message.into(),
        })
    }

    #[tokio::test]
    async fn waiters_resolve_by_key_and_reject_all() {
        let waiters: Waiters<u32, &'static str> = Waiters::new();
        let first = waiters.add(2, &BACKGROUND_CONTEXT);
        let second = waiters.add(1, &BACKGROUND_CONTEXT);
        let third = waiters.add(2, &BACKGROUND_CONTEXT);
        assert_eq!(waiters.keys(), [2, 1]);
        waiters.resolve(&2, "done");
        assert_eq!(first.await.unwrap(), "done");
        assert_eq!(third.await.unwrap(), "done");
        assert_eq!(waiters.keys(), [1]);
        waiters.reject_all(plain("closed"));
        assert_eq!(second.await.unwrap_err().to_string(), "closed");
        assert!(waiters.keys().is_empty());
    }

    #[tokio::test]
    async fn waiters_reject_with_the_context_reason() {
        let waiters: Waiters<u32, u32> = Waiters::new();
        let controller = AbortController::new();
        let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let wait = waiters.add(7, &context);
        controller.abort(Some(plain("stop")));
        assert!(waiters.keys().is_empty());
        assert_eq!(wait.await.unwrap_err().to_string(), "stop");
        let already = waiters.add(8, &context);
        assert!(waiters.keys().is_empty());
        assert_eq!(already.await.unwrap_err().to_string(), "stop");
    }

    #[tokio::test]
    async fn a_dropped_wait_is_withdrawn_with_its_abort_listener() {
        let waiters: Waiters<u32, u32> = Waiters::new();
        let controller = AbortController::new();
        let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let wait = waiters.add(7, &context);
        assert_eq!(controller.signal().listener_count(), 1);
        let timed_out = tokio::time::timeout(std::time::Duration::from_millis(10), wait).await;
        assert!(timed_out.is_err());
        assert_eq!(controller.signal().listener_count(), 0);
        assert!(waiters.keys().is_empty());
    }

    #[tokio::test]
    async fn a_settled_wait_removes_its_abort_listener() {
        let waiters: Waiters<u32, u32> = Waiters::new();
        let controller = AbortController::new();
        let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let wait = waiters.add(7, &context);
        waiters.resolve(&7, 1);
        // Upstream's `waiter.promise.then(detach, detach)`: gone once settled, before anyone awaits it.
        assert_eq!(controller.signal().listener_count(), 0);
        assert_eq!(wait.await.unwrap(), 1);
    }

    #[tokio::test]
    async fn waiters_reject_when_the_context_aborts_from_another_thread() {
        // Each round adds a wait while another thread aborts its context: the wait rejects whichever comes first.
        let waiters: Waiters<u32, u32> = Waiters::new();
        for round in 0..2000 {
            let controller = AbortController::new();
            let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
            let start = Arc::new(std::sync::Barrier::new(2));
            let aborter = {
                let controller = controller.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    controller.abort(Some(plain("stop")));
                })
            };
            start.wait();
            let wait = waiters.add(round, &context);
            aborter.join().unwrap();
            let settled = tokio::time::timeout(std::time::Duration::from_secs(5), wait)
                .await
                .expect("the abort rejects the wait");
            assert_eq!(settled.unwrap_err().to_string(), "stop");
            assert!(waiters.keys().is_empty());
        }
    }

    #[tokio::test]
    async fn scan_all_follows_cursors() {
        let pages = scan_all(|cursor: Option<Cursor>| async move {
            Ok(match cursor {
                None => Page {
                    items: vec![1, 2],
                    next: Some(Cursor::new()),
                },
                Some(_) => Page {
                    items: vec![3],
                    next: None,
                },
            })
        })
        .await
        .unwrap();
        assert_eq!(pages, [1, 2, 3]);
    }

    #[test]
    fn closed_errors_and_entry_queries() {
        assert_eq!(closed_error(None).to_string(), "Harness is closed");
        let failed = closed_error(Some(&plain("disk")));
        assert!(failed.downcast_ref::<SessionFailed>().is_some());
        assert_eq!(optional_extension(Some("a")), Some("a".to_string()));
        let query = EntryQuery {
            conversation_id: ConversationId(9),
            min_entry_id: None,
            max_entry_id: None,
            order: Some(ScanOrder::Ascending),
        };
        assert_eq!(
            conversation_entries(ConversationId(3), &query),
            EntryQuery {
                conversation_id: ConversationId(3),
                ..query
            }
        );
    }
}
