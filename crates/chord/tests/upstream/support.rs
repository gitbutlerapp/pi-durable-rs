//! Port of packages/chord/test/support.ts at upstream 867444aa6.
//!
//! Partial: only `expectCollected` and what it uses.
//! Not ported: `counted`, `settledHeap`, `metered`, `delivered`, `framesOf`, `changesOf`, `valuesOf`, `failLive`,
//! `Restartable`, `StoreRestartable`, `restartable`, `storeRestartable`, `loaded`, `loadedPlugins`, `memoryStore`,
//! `compileCountingStore`, `listCountingStore`, `visitCountingStore`, `faultyDatabase`, `faultyStore`,
//! `holdNextCommit`, `tableOwner`, `tableIn`, `rejection`, `fakeTimers`, `flushed`, `failures`, `linked`, `RawPeer`, `partValue`, `CODECS`, `testCodec`, `forEachCodec`,
//! `grantedOf`, `countVersionReads`, `tickOf`, `wireNames`, `rawLinked`, `tickLabel`, `transported`, the notes, match
//! and ticker fixtures, `ticking`, `recorder`, `until`, `waitLive`, `addNote`, `rawProvider`, `rawParent`,
//! `statesOf`, `bindNext`, `bindHold`, `instancesOf`, `relayed`, `rawWorkers`, `incarnationOf`, `countInflated`,
//! `ArchiveTables`, `archiveStore`, `exported`, `Desk`, `desk`, `following`: they serve Chord tests that are out of
//! scope (Chord's store, host, link and documents; PLAN.md, section 2).
//! Not ported: `Counts`, `Equal`, `TransactionStatement`, `TestPrincipal`, `Resolved`, `Relayed` and the other
//! types: they belong to the helpers left out.
//! Not ported: `gc`: Rust frees a value when its last owner drops it; there is no collector to run.

use pi_js::abort::WeakAbortSignal;

/// A weak reference, JavaScript's `WeakRef`: `collected` is `ref.deref() === undefined`.
pub trait Collectable {
    fn collected(&self) -> bool;
}

impl<T: ?Sized> Collectable for std::sync::Weak<T> {
    fn collected(&self) -> bool {
        self.strong_count() == 0
    }
}

impl Collectable for pi_js::WeakText {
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

/// Lets pending work run, up to ten rounds, until every reference is gone, then checks that each is. Upstream runs
/// the garbage collector each round; Rust frees on drop, so the rounds only let tasks that still own a value finish.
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
