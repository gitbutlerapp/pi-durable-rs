//! Port of packages/durable/test/pending.ts at upstream 867444aa6.
//!
//! The waits under way in the running case, each named by the line that waited: no wait of a test has a deadline of
//! its own (a deadline races the machine's speed; the case's timeout is the hang guard), so a case that times out
//! names the waits it was stuck in (`pending_setup.rs` prints them).
//!
//! Deviations from upstream:
//! - Each wait belongs to the thread that made it, and [`take_pending_waits`] says and forgets the current thread's:
//!   libtest runs every case on a thread of its own, where its single-threaded runtime runs its waits, while
//!   upstream's module-level map holds the waits of the one case vitest runs at a time in a file. A wait made on a
//!   worker of a multi-threaded runtime belongs to that worker's thread.
//! - The line that called the wait helper is the `at` argument, which the helper takes with `#[track_caller]`;
//!   upstream reads it from the third frame of a stack trace.
//! - [`pending_wait`] returns a guard that ends the wait when dropped, where upstream returns the function that ends
//!   it; a key is a counter, where upstream makes a `Symbol`.

use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::ThreadId;

use indexmap::IndexMap;
use parking_lot::Mutex;

/// A wait under way: the thread that made it, and what it says when asked.
struct Wait {
    thread: ThreadId,
    said: Box<dyn Fn() -> String + Send>,
}

/// The waits under way, by key: what each waits for (said when asked: its last value, say) and where it was made.
static WAITS: Mutex<Option<IndexMap<u64, Wait>>> = Mutex::new(None);

static NEXT_KEY: AtomicU64 = AtomicU64::new(0);

/// Ends its wait when dropped.
pub struct PendingWait {
    key: u64,
}

impl Drop for PendingWait {
    fn drop(&mut self) {
        if let Some(waits) = WAITS.lock().as_mut() {
            waits.shift_remove(&self.key);
        }
    }
}

/// Marks a wait under way, `what` saying what it waits for when asked, named also by the line that called the wait
/// helper (`at`); dropping the guard returned ends it.
pub fn pending_wait(
    what: impl Fn() -> String + Send + 'static,
    at: &'static Location<'static>,
) -> PendingWait {
    let key = NEXT_KEY.fetch_add(1, Ordering::Relaxed);
    let said = Box::new(move || format!("{} (at {at})", what()));
    WAITS.lock().get_or_insert_with(IndexMap::new).insert(
        key,
        Wait {
            thread: std::thread::current().id(),
            said,
        },
    );
    PendingWait { key }
}

/// The waits under way, said and forgotten: a case starts with none, and a failed one prints them.
pub fn take_pending_waits() -> Vec<String> {
    let thread = std::thread::current().id();
    let mut taken = Vec::new();
    if let Some(waits) = WAITS.lock().as_mut() {
        waits.retain(|_, wait| {
            if wait.thread != thread {
                return true;
            }
            taken.push((wait.said)());
            false
        });
    }
    taken
}
