//! Port of packages/durable/test/conversation-transcript.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Identity of `items` (`toBe`) is `Arc::ptr_eq`. A `TranscriptView` is a value, so identity of a whole view is
//!   equality plus the same `items`, and `not.toBe` of views that differ only in `docs` is inequality.
//! - Two calls that share one load cannot return the same promise in Rust: each returns its own future over the shared
//!   load. Where upstream checks that the promises are the same, the case checks that one load ran and that both
//!   results hold the same `items`.
//! - A loader that throws synchronously is one whose returned future fails before its first poll: an `EntryLoader` is
//!   a function returning a future, and Rust has no throw outside the future.
//! - `shape()` lists entry IDs as strings, so they sit in one list with the gap and marker labels.
//! - In the Harness walkthrough, the timer turn that lets the listener catch up is a wait until the transcript holds
//!   the 25 entries.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use chord::context::Context;
use chord::delta::Json;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::RegisterFauxProviderOptions;
use pi_durable::harness::types::{CommitValue, Conversation, downcast_commit};
use pi_durable::{
    ConversationId, ConversationRecord, ConversationTranscript, ConversationTranscriptOptions,
    ConversationView, ConversationWindow, Cursor, EntryDraft, EntryId, EntryLoader, EntryQuery,
    EntryRecord, JsonObject, MemoryStorage, Page, ScanOrder, TranscriptItem, TranscriptView, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::chat_support::{OpenedChat, all_entries, chat_setup, open_chat};
use crate::session_support::{assert_throws, context, on_value, plain_error};
use crate::task_support::{deferred, eventually};

fn conversation() -> ConversationRecord {
    ConversationRecord {
        id: ConversationId(1),
        parent: None,
        owner: None,
    }
}

/// Entries with IDs that have holes: every third ID is missing.
fn transcript(count: usize) -> Vec<EntryRecord> {
    let mut entries = Vec::new();
    let mut id = 1;
    while entries.len() < count {
        if id % 3 != 0 {
            entries.push(EntryDraft::new("note").into_record(EntryId(id), ConversationId(1), None));
        }
        id += 1;
    }
    entries
}

/// One page of `entries` with `Conversation.entries()` semantics.
fn page_of(entries: &[EntryRecord], query: &EntryQuery, limit: usize) -> Page<EntryRecord, Cursor> {
    let mut ordered: Vec<EntryRecord> = entries
        .iter()
        .filter(|entry| query.min_entry_id.is_none_or(|min| entry.id >= min))
        .filter(|entry| query.max_entry_id.is_none_or(|max| entry.id <= max))
        .cloned()
        .collect();
    if query.order != Some(ScanOrder::Ascending) {
        ordered.reverse();
    }
    let next = (ordered.len() > limit).then(Cursor::new);
    ordered.truncate(limit);
    Page {
        items: ordered,
        next,
    }
}

/// A loader over `entries` with `Conversation.entries()` semantics, and the count of its calls.
fn loader(entries: &[EntryRecord]) -> (EntryLoader, Arc<AtomicUsize>) {
    let entries = Arc::new(entries.to_vec());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let load: EntryLoader = Arc::new(move |query: EntryQuery, limit, _context| {
        counted.fetch_add(1, Ordering::SeqCst);
        futures::future::ready(Ok(page_of(&entries, &query, limit))).boxed()
    });
    (load, calls)
}

fn new_transcript(load: EntryLoader, page_size: Option<f64>) -> ConversationTranscript {
    ConversationTranscript::new(load, Some(ConversationTranscriptOptions { page_size })).unwrap()
}

/// The view of a window: `entries` with the entry before them in `all`.
fn window_of(all: &[EntryRecord], first: usize, last: usize) -> ConversationView {
    window_with(all, first, last, IndexMap::new())
}

fn window_with(
    all: &[EntryRecord],
    first: usize,
    last: usize,
    docs: IndexMap<String, JsonObject>,
) -> ConversationView {
    let before = first
        .checked_sub(1)
        .and_then(|index| all.get(index))
        .map(|entry| entry.id);
    ConversationView {
        conversation: conversation(),
        entries: all[first..=last].iter().cloned().map(Arc::new).collect(),
        before,
        docs,
    }
}

/// Items as a compact list: entry IDs, `gap after..upTo`, and `earlier`.
fn shape(view: &TranscriptView) -> Vec<String> {
    view.items
        .iter()
        .map(|item| match item {
            TranscriptItem::Entry { entry } => entry.id.0.to_string(),
            TranscriptItem::Gap { after, up_to } => format!("gap {}..{}", after.0, up_to.0),
            TranscriptItem::Earlier => "earlier".to_owned(),
        })
        .collect()
}

fn ids_of(entries: &[EntryRecord]) -> Vec<String> {
    entries.iter().map(|entry| entry.id.0.to_string()).collect()
}

fn gap_of(view: &TranscriptView) -> Option<TranscriptItem> {
    view.items
        .iter()
        .find(|item| matches!(item, TranscriptItem::Gap { .. }))
        .cloned()
}

fn gap(view: &TranscriptView) -> TranscriptItem {
    gap_of(view).expect("a gap")
}

fn has_gap(view: &TranscriptView) -> bool {
    gap_of(view).is_some()
}

fn earlier_then(ids: Vec<String>) -> Vec<String> {
    std::iter::once("earlier".to_owned()).chain(ids).collect()
}

fn gap_label(after: EntryId, up_to: u64) -> String {
    format!("gap {}..{}", after.0, up_to)
}

fn docs(value: serde_json::Value) -> IndexMap<String, JsonObject> {
    let serde_json::Value::Object(members) = value else {
        unreachable!()
    };
    members
        .into_iter()
        .map(|(key, value)| (key, Json::from(value)))
        .collect()
}

mod conversationtranscript {
    use super::*;

    #[test]
    fn shows_a_first_window_under_an_earlier_marker_or_alone_when_it_starts_the_transcript() {
        let all = transcript(20);
        let later = new_transcript(loader(&all).0, None);
        assert_eq!(
            shape(&later.merge(&window_of(&all, 15, 19))),
            earlier_then(ids_of(&all[15..]))
        );
        assert_eq!(later.newest(), Some(all[19].id));
        let whole = new_transcript(loader(&all).0, None);
        assert_eq!(shape(&whole.merge(&window_of(&all, 0, 19))), ids_of(&all));
    }

    #[test]
    fn appends_keeps_entries_the_window_dropped_and_returns_the_same_items_when_nothing_is_added() {
        let all = transcript(30);
        let helper = new_transcript(loader(&all).0, None);
        let docs_a = docs(json!({ "a": { "n": 1 } }));
        let first = helper.merge(&window_with(&all, 10, 19, docs_a.clone()));
        let grown = helper.merge(&window_with(&all, 10, 21, docs_a.clone()));
        assert_eq!(shape(&grown), earlier_then(ids_of(&all[10..22])));
        // The window dropped its oldest; the transcript keeps them.
        let spliced = helper.merge(&window_with(&all, 18, 21, docs_a));
        assert!(Arc::ptr_eq(&spliced.items, &grown.items));
        assert_eq!(spliced, grown);
        // A docs-only change: a new view, the same items.
        let changed = docs(json!({ "a": { "n": 2 } }));
        let streamed = helper.merge(&window_with(&all, 18, 21, changed.clone()));
        assert_ne!(streamed, grown);
        assert!(Arc::ptr_eq(&streamed.items, &grown.items));
        assert_eq!(streamed.docs, changed);
        assert!(!Arc::ptr_eq(&first.items, &grown.items));
    }

    #[tokio::test]
    async fn opens_a_gap_when_a_window_does_not_continue_the_transcript_and_fills_it_page_by_page()
    {
        let all = transcript(200);
        let (load, calls) = loader(&all);
        let helper = new_transcript(load, Some(50.0));
        helper.merge(&window_of(&all, 150, 159));
        // A stall: the next window starts well past the newest entry held.
        let stalled = helper.merge(&window_of(&all, 190, 199));
        let found = gap(&stalled);
        assert_eq!(
            found,
            TranscriptItem::Gap {
                after: all[159].id,
                up_to: all[190].id
            }
        );
        let mut expected = earlier_then(ids_of(&all[150..160]));
        expected.push(gap_label(all[159].id, all[190].id.0));
        expected.extend(ids_of(&all[190..]));
        assert_eq!(shape(&stalled), expected);
        // 30 entries are missing; one page loads them all and closes the gap.
        let filled = helper.fill_gap(&found, &context()).await.unwrap();
        assert_eq!(shape(&filled), earlier_then(ids_of(&all[150..])));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn shrinks_a_gap_from_its_start_while_more_than_a_page_is_missing() {
        let all = transcript(200);
        let helper = new_transcript(loader(&all).0, Some(10.0));
        helper.merge(&window_of(&all, 100, 109));
        let mut view = helper.merge(&window_of(&all, 190, 199));
        view = helper.fill_gap(&gap(&view), &context()).await.unwrap();
        assert_eq!(
            gap(&view),
            TranscriptItem::Gap {
                after: all[119].id,
                up_to: all[190].id
            }
        );
        while has_gap(&view) {
            view = helper.fill_gap(&gap(&view), &context()).await.unwrap();
        }
        assert_eq!(shape(&view), earlier_then(ids_of(&all[100..])));
    }

    #[tokio::test]
    async fn loads_earlier_pages_until_the_start_then_drops_the_marker() {
        let all = transcript(45);
        let (load, calls) = loader(&all);
        let helper = new_transcript(load, Some(20.0));
        helper.merge(&window_of(&all, 40, 44));
        let mut view = helper.load_earlier(&context()).await.unwrap();
        assert_eq!(shape(&view), earlier_then(ids_of(&all[20..])));
        // A page without a next cursor reaches the start.
        view = helper.load_earlier(&context()).await.unwrap();
        assert_eq!(shape(&view), ids_of(&all));
        let before = calls.load(Ordering::SeqCst);
        let again = helper.load_earlier(&context()).await.unwrap();
        assert!(Arc::ptr_eq(&again.items, &view.items));
        assert_eq!(again, view);
        assert_eq!(calls.load(Ordering::SeqCst), before);
    }

    #[tokio::test]
    async fn shares_one_load_between_concurrent_calls_of_loadearlier_and_of_fillgap_for_one_gap() {
        let all = transcript(100);
        let (inner, calls) = loader(&all);
        let gate = deferred::<()>();
        let load: EntryLoader = {
            let gate = gate.clone();
            Arc::new(move |query, limit, call_context| {
                let (gate, inner) = (gate.clone(), inner.clone());
                async move {
                    gate.promise.await?;
                    inner(query, limit, call_context).await
                }
                .boxed()
            })
        };
        let helper = new_transcript(load, None);
        helper.merge(&window_of(&all, 40, 49));
        let stalled = helper.merge(&window_of(&all, 90, 99));
        let earlier = [
            helper.load_earlier(&context()),
            helper.load_earlier(&context()),
        ];
        let fills = [
            helper.fill_gap(&gap(&stalled), &context()),
            helper.fill_gap(&gap(&stalled), &context()),
        ];
        gate.resolve(());
        let [earlier_a, earlier_b] = earlier;
        let [fill_a, fill_b] = fills;
        let (earlier_a, earlier_b, fill_a, fill_b) =
            futures::join!(earlier_a, earlier_b, fill_a, fill_b);
        // Each pair settled with one load's view.
        assert!(Arc::ptr_eq(
            &earlier_a.unwrap().items,
            &earlier_b.unwrap().items
        ));
        assert!(Arc::ptr_eq(&fill_a.unwrap().items, &fill_b.unwrap().items));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            ids_of(&all)
        );
    }

    #[test]
    fn resumes_after_newest_an_empty_window_right_after_it_adds_nothing_one_past_it_opens_a_gap() {
        let all = transcript(30);
        let helper = new_transcript(loader(&all).0, None);
        let view = helper.merge(&window_of(&all, 10, 19));
        let resumed = ConversationView {
            conversation: conversation(),
            entries: Arc::from([]),
            before: helper.newest(),
            docs: IndexMap::new(),
        };
        assert!(Arc::ptr_eq(&helper.merge(&resumed).items, &view.items));
        // A window that is empty but starts past `newest`: the entries up to its `before` are missing.
        let past = helper.merge(&ConversationView {
            before: Some(all[25].id),
            ..resumed
        });
        assert_eq!(
            shape(&past).last(),
            Some(&gap_label(all[19].id, all[25].id.0 + 1))
        );
        assert_eq!(helper.newest(), Some(all[25].id));
        // The next window continues it.
        let next = shape(&helper.merge(&window_of(&all, 26, 27)));
        assert_eq!(
            next[next.len() - 3..].to_vec(),
            vec![
                gap_label(all[19].id, all[25].id.0 + 1),
                all[26].id.0.to_string(),
                all[27].id.0.to_string()
            ]
        );
    }

    #[test]
    fn fills_a_gap_from_a_window_that_covers_it() {
        let all = transcript(100);
        let helper = new_transcript(loader(&all).0, None);
        helper.merge(&window_of(&all, 40, 49));
        helper.merge(&window_of(&all, 90, 99));
        // A wider window, such as a new watch with a larger `max`, covers the second half of the gap.
        let view = helper.merge(&window_of(&all, 70, 99));
        let mut expected = earlier_then(ids_of(&all[40..50]));
        expected.push(gap_label(all[49].id, all[70].id.0));
        expected.extend(ids_of(&all[70..]));
        assert_eq!(shape(&view), expected);
    }

    #[tokio::test]
    async fn rejects_loadearlier_before_the_first_merge_and_returns_the_view_for_a_gap_that_is_gone()
     {
        let all = transcript(10);
        let helper = new_transcript(loader(&all).0, None);
        assert_throws(helper.load_earlier(&context()).await, "merge a view first");
        let view = helper.merge(&window_of(&all, 0, 9));
        let stale = TranscriptItem::Gap {
            after: EntryId(1),
            up_to: EntryId(2),
        };
        let filled = helper.fill_gap(&stale, &context()).await.unwrap();
        assert!(Arc::ptr_eq(&filled.items, &view.items));
        assert_eq!(filled, view);
    }
}

mod conversationtranscript_loads {
    use super::*;

    #[tokio::test]
    async fn retries_a_load_whose_loader_threw_synchronously_for_loadearlier_and_fillgap() {
        let all = transcript(100);
        let (inner, _) = loader(&all);
        let offline = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let load: EntryLoader = {
            let (offline, calls) = (offline.clone(), calls.clone());
            Arc::new(move |query, limit, call_context| {
                calls.fetch_add(1, Ordering::SeqCst);
                // An adapter that checks its connection before it returns a future.
                if offline.load(Ordering::SeqCst) {
                    return futures::future::ready(Err(plain_error("temporarily offline"))).boxed();
                }
                inner(query, limit, call_context)
            })
        };
        let helper = new_transcript(load, None);
        helper.merge(&window_of(&all, 40, 49));
        let stalled = helper.merge(&window_of(&all, 90, 99));
        assert_throws(helper.load_earlier(&context()).await, "temporarily offline");
        assert_throws(
            helper.fill_gap(&gap(&stalled), &context()).await,
            "temporarily offline",
        );
        offline.store(false, Ordering::SeqCst);
        let mut expected = ids_of(&all[0..50]);
        expected.push(gap_label(all[49].id, all[90].id.0));
        expected.extend(ids_of(&all[90..]));
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            expected
        );
        assert_eq!(
            shape(&helper.fill_gap(&gap(&stalled), &context()).await.unwrap()),
            ids_of(&all)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn retries_a_load_that_rejected() {
        let all = transcript(30);
        let (inner, _) = loader(&all);
        let fail = Arc::new(AtomicBool::new(true));
        let load: EntryLoader = {
            let fail = fail.clone();
            Arc::new(move |query, limit, call_context| {
                let (fail, inner) = (fail.clone(), inner.clone());
                async move {
                    if fail.load(Ordering::SeqCst) {
                        return Err(plain_error("timeout"));
                    }
                    inner(query, limit, call_context).await
                }
                .boxed()
            })
        };
        let helper = new_transcript(load, None);
        helper.merge(&window_of(&all, 20, 29));
        assert_throws(helper.load_earlier(&context()).await, "timeout");
        fail.store(false, Ordering::SeqCst);
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            ids_of(&all)
        );
    }

    #[test]
    fn keeps_one_gap_for_an_empty_window_whose_before_lies_inside_it() {
        let all = transcript(100);
        let helper = new_transcript(loader(&all).0, None);
        helper.merge(&window_of(&all, 40, 49));
        let before = helper.merge(&window_of(&all, 90, 99));
        let view = helper.merge(&ConversationView {
            conversation: conversation(),
            entries: Arc::from([]),
            before: Some(all[65].id),
            docs: before.docs.clone(),
        });
        assert!(Arc::ptr_eq(&view.items, &before.items));
        assert_eq!(
            view.items
                .iter()
                .filter(|item| matches!(item, TranscriptItem::Gap { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn shares_one_load_between_a_stale_gap_descriptor_and_the_gap_it_shrank_into() {
        let all = transcript(100);
        let (inner, calls) = loader(&all);
        let gate = deferred::<()>();
        let load: EntryLoader = {
            let gate = gate.clone();
            Arc::new(move |query, limit, call_context| {
                let (gate, inner) = (gate.clone(), inner.clone());
                async move {
                    gate.promise.await?;
                    inner(query, limit, call_context).await
                }
                .boxed()
            })
        };
        let helper = new_transcript(load, Some(10.0));
        helper.merge(&window_of(&all, 10, 19));
        let stale = gap(&helper.merge(&window_of(&all, 90, 99)));
        gate.resolve(());
        let current = gap(&helper.fill_gap(&stale, &context()).await.unwrap());
        assert_ne!(current, stale);
        let loads = calls.load(Ordering::SeqCst);
        let (a, b) = (
            helper.fill_gap(&stale, &context()),
            helper.fill_gap(&current, &context()),
        );
        let (a, b) = futures::join!(a, b);
        assert!(Arc::ptr_eq(&a.unwrap().items, &b.unwrap().items));
        assert_eq!(calls.load(Ordering::SeqCst), loads + 1);
    }

    #[tokio::test]
    async fn treats_an_empty_page_with_a_next_cursor_as_the_end_of_the_range() {
        let all = transcript(60);
        // A remote loader that always returns a cursor.
        let (inner, _) = loader(&all);
        let load: EntryLoader = Arc::new(move |query, limit, call_context| {
            let inner = inner.clone();
            async move {
                let page = inner(query, limit, call_context).await?;
                Ok(Page {
                    items: page.items,
                    next: Some(Cursor::new()),
                })
            }
            .boxed()
        });
        let helper = new_transcript(load, Some(100.0));
        helper.merge(&window_of(&all, 10, 19));
        let mut view = helper.merge(&window_of(&all, 40, 49));
        view = helper.fill_gap(&gap(&view), &context()).await.unwrap();
        // The first page held every missing entry; the next one is empty and closes the gap.
        view = helper.fill_gap(&gap(&view), &context()).await.unwrap();
        assert_eq!(gap_of(&view), None);
        helper.load_earlier(&context()).await.unwrap();
        view = helper.load_earlier(&context()).await.unwrap();
        assert_eq!(shape(&view), ids_of(&all[0..50]));
    }

    #[test]
    fn resumes_with_resume_undefined_before_a_merge_for_an_empty_transcript_from_after_the_newest()
    {
        let all = transcript(30);
        let helper = new_transcript(loader(&all).0, None);
        assert_eq!(helper.resume(), None);
        helper.merge(&ConversationView {
            conversation: conversation(),
            entries: Arc::from([]),
            before: None,
            docs: IndexMap::new(),
        });
        assert_eq!(helper.resume(), Some(ConversationWindow::default()));
        helper.merge(&window_of(&all, 0, 9));
        assert_eq!(
            helper.resume(),
            Some(ConversationWindow {
                from: Some(EntryId(all[9].id.0 + 1)),
                ..ConversationWindow::default()
            })
        );
    }
}

mod conversationtranscript_over_a_harness {
    use super::*;

    /// `root.commit((tx) => tx.appendEntry(root.id, { kind: "note" }), context)`.
    async fn note(root: &dyn Conversation) {
        let id = root.id();
        let value = root
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move {
                        let entry = tx.append_entry(id, EntryDraft::new("note")).await?;
                        Ok(Box::new(entry) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        downcast_commit::<EntryRecord>(value).expect("the appended entry");
    }

    fn entry_count(view: &TranscriptView) -> usize {
        view.items
            .iter()
            .filter(|item| matches!(item, TranscriptItem::Entry { .. }))
            .count()
    }

    #[tokio::test]
    async fn follows_the_walkthrough_live_appends_a_stall_fillgap_loadearlier_and_a_resume_with_from()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        for _ in 0..120 {
            note(root.as_ref()).await;
        }
        let helper = Arc::new(new_transcript(
            {
                let root = root.clone();
                Arc::new(
                    move |query: EntryQuery,
                          limit: usize,
                          call_context: Context|
                          -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
                        let root = root.clone();
                        async move { root.entries(query, limit, None, &call_context).await }.boxed()
                    },
                )
            },
            None,
        ));
        let window = ConversationWindow {
            from: None,
            min: Some(10.0),
            max: Some(20.0),
        };
        let watch = root.watch(&context(), Some(window)).await.unwrap();
        let view = Arc::new(Mutex::new(helper.merge(&watch.value())));
        {
            let (helper, view) = (helper.clone(), view.clone());
            watch
                .start(Arc::new(on_value(
                    move |call: crate::session_support::ValueCall<ConversationView>, _| {
                        *view.lock() = helper.merge(&call.value);
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        for _ in 0..15 {
            note(root.as_ref()).await;
        }
        eventually(|| entry_count(&view.lock()) == 25).await;
        assert!(!has_gap(&view.lock()));
        assert_eq!(entry_count(&view.lock()), 25);
        // A drop: the client misses 40 entries, more than `max`, and resumes after the newest it has.
        watch.stop().await;
        for _ in 0..40 {
            note(root.as_ref()).await;
        }
        let resumed = root
            .watch(
                &context(),
                Some(ConversationWindow {
                    from: helper.resume().and_then(|resume| resume.from),
                    ..window
                }),
            )
            .await
            .unwrap();
        let mut view = helper.merge(&resumed.value());
        assert_eq!(
            view.items
                .iter()
                .filter(|item| matches!(item, TranscriptItem::Gap { .. }))
                .count(),
            1
        );
        while has_gap(&view) {
            view = helper.fill_gap(&gap(&view), &context()).await.unwrap();
        }
        while matches!(view.items.first(), Some(TranscriptItem::Earlier)) {
            view = helper.load_earlier(&context()).await.unwrap();
        }
        let entries: Vec<String> = view
            .items
            .iter()
            .filter_map(|item| match item {
                TranscriptItem::Entry { entry } => Some(entry.id.0.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(
            entries,
            ids_of(&all_entries(root.as_ref(), None).await.unwrap())
        );
        // A short drop resumes without a gap.
        for _ in 0..3 {
            note(root.as_ref()).await;
        }
        let again = root
            .watch(
                &context(),
                Some(ConversationWindow {
                    from: helper.resume().and_then(|resume| resume.from),
                    ..window
                }),
            )
            .await
            .unwrap();
        assert_eq!(again.value().entries.len(), 3);
        view = helper.merge(&again.value());
        assert!(
            !view
                .items
                .iter()
                .any(|item| !matches!(item, TranscriptItem::Entry { .. }))
        );
        resumed.stop().await;
        again.stop().await;
        harness.close(&context()).await.unwrap();
    }
}
