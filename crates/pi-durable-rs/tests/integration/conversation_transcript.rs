use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::harness::types::{
    CommitValue, Conversation, ConversationCreateOptions, Harness, downcast_commit,
};
use pi_durable_rs::{
    ConversationId, ConversationOwnership, ConversationRecord, ConversationTranscript,
    ConversationTranscriptOptions, ConversationView, ConversationWindow, Cursor, EntryDraft,
    EntryId, EntryLoader, EntryQuery, EntryRecord, JsonObject, MemoryStorage, Page, ScanOrder,
    TranscriptItem, TranscriptView, Tx,
};
use pi_durable_rs_ai::providers::faux::RegisterFauxProviderOptions;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::Json;
use pi_durable_rs_js::AbortReason;
use serde_json::json;

use crate::chat_support::{OpenedChat, all_entries, chat_setup, open_chat};
use crate::session_support::{assert_throws, context, on_value, plain_error};
use crate::task_support::{Deferred, deferred, eventually};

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

/// Entries of these IDs.
fn notes(ids: &[u64]) -> Vec<EntryRecord> {
    ids.iter()
        .map(|id| EntryDraft::new("note").into_record(EntryId(*id), ConversationId(1), None))
        .collect()
}

/// The view of a window: entries of `ids` after `before` (none: the window starts the transcript).
fn window_at(before: Option<u64>, ids: &[u64]) -> ConversationView {
    ConversationView {
        conversation: conversation(),
        entries: notes(ids).into_iter().map(Arc::new).collect(),
        before: before.map(EntryId),
        docs: IndexMap::new(),
    }
}

/// A loader's query: its inclusive bounds and its order.
type Query = (Option<u64>, Option<u64>, ScanOrder);

fn ascending(min: u64, max: u64) -> Query {
    (Some(min), Some(max), ScanOrder::Ascending)
}

fn query_of(query: &EntryQuery) -> Query {
    (
        query.min_entry_id.map(|id| id.0),
        query.max_entry_id.map(|id| id.0),
        query.order.unwrap_or(ScanOrder::Descending),
    )
}

/// The queries a loader was called with, in order.
type Queries = Arc<Mutex<Vec<Query>>>;

/// A loader over `entries` that keeps its queries.
fn recording(entries: &[EntryRecord]) -> (EntryLoader, Queries) {
    let (inner, _) = loader(entries);
    let queries = Queries::default();
    let kept = queries.clone();
    let load: EntryLoader = Arc::new(move |query: EntryQuery, limit, call_context| {
        kept.lock().push(query_of(&query));
        inner(query, limit, call_context)
    });
    (load, queries)
}

/// A loader over `entries` whose loads wait for `gate`, keeping their queries.
fn gated(entries: &[EntryRecord], gate: &Deferred<()>) -> (EntryLoader, Queries) {
    let (inner, _) = loader(entries);
    let queries = Queries::default();
    let kept = queries.clone();
    let gate = gate.clone();
    let load: EntryLoader = Arc::new(move |query: EntryQuery, limit, call_context| {
        kept.lock().push(query_of(&query));
        let (gate, inner) = (gate.clone(), inner.clone());
        async move {
            gate.promise.await?;
            inner(query, limit, call_context).await
        }
        .boxed()
    });
    (load, queries)
}

/// The expected items of `shape()`.
fn items(labels: &[&str]) -> Vec<String> {
    labels.iter().map(|label| (*label).to_owned()).collect()
}

/// `view` is `previous` again: the same items, and an equal view.
fn assert_same(view: &TranscriptView, previous: &TranscriptView) {
    assert!(Arc::ptr_eq(&view.items, &previous.items));
    assert_eq!(view, previous);
}

fn gap_item(after: u64, up_to: u64) -> TranscriptItem {
    TranscriptItem::Gap {
        after: EntryId(after),
        up_to: EntryId(up_to),
    }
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
        let stale = gap(&view);
        // The first page held every missing entry up to the window's `before`, which showed none lies after it: the
        // page closes the gap despite its cursor, and the gap's descriptor loads nothing more.
        view = helper.fill_gap(&stale, &context()).await.unwrap();
        assert_eq!(gap_of(&view), None);
        view = helper.fill_gap(&stale, &context()).await.unwrap();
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

mod conversationtranscript_identity {
    use super::*;

    /// Entries 1 to 103 and 105 to 154: 104 belongs to another conversation.
    fn sparse() -> Vec<EntryRecord> {
        notes(&(1..=154).filter(|id| *id != 104).collect::<Vec<_>>())
    }

    /// The window of entries `first` to `last` by ID, `before` the one before it.
    fn window(
        all: &[EntryRecord],
        before: u64,
        first: u64,
        last: u64,
        docs: IndexMap<String, JsonObject>,
    ) -> ConversationView {
        ConversationView {
            conversation: conversation(),
            entries: all
                .iter()
                .filter(|entry| entry.id.0 >= first && entry.id.0 <= last)
                .cloned()
                .map(Arc::new)
                .collect(),
            before: Some(EntryId(before)),
            docs,
        }
    }

    #[tokio::test]
    async fn keeps_a_gap_s_item_when_a_range_across_a_hole_in_the_ids_leaves_its_bounds() {
        let all = sparse();
        let helper = new_transcript(loader(&all).0, None);
        helper.merge(&window(&all, 1, 2, 51, IndexMap::new()));
        // After a stall: the window's `before` (103) lies in the gap, whose last missing ID (104) is not this
        // conversation's.
        let stalled = helper.merge(&window(&all, 103, 105, 154, IndexMap::new()));
        let found = gap(&stalled);
        assert_eq!(found, gap_item(51, 105));
        // The same window again: nothing changes.
        assert_same(
            &helper.merge(&window(&all, 103, 105, 154, IndexMap::new())),
            &stalled,
        );
        // A docs-only value: a new view, the same items.
        let live = docs(json!({ "pi.live": {} }));
        let streamed = helper.merge(&window(&all, 103, 105, 154, live.clone()));
        assert_ne!(streamed, stalled);
        assert!(Arc::ptr_eq(&streamed.items, &stalled.items));
        // The page before the oldest entry (1) reaches the start: new items, the same gap.
        let earlier = helper.load_earlier(&context()).await.unwrap();
        let mut expected = items(&["1"]);
        expected.extend(ids_of(&all[1..51]));
        expected.push("gap 51..105".to_owned());
        expected.extend(ids_of(&all[103..]));
        assert_eq!(shape(&earlier), expected);
        assert_eq!(gap(&earlier), found);
        // The latest window merged again, as a client does after a page: it adds nothing.
        assert!(Arc::ptr_eq(
            &helper.merge(&window(&all, 103, 105, 154, live)).items,
            &earlier.items
        ));
    }

    #[tokio::test]
    async fn keeps_the_items_when_a_range_starts_below_the_oldest_known_id_across_a_hole_and_moves_that_start()
     {
        let all = transcript(20);
        let helper = new_transcript(loader(&all).0, Some(8.0));
        helper.merge(&window_of(&all, 10, 19));
        // A page whose oldest entry (4) follows a hole (3): the known range starts after 3.
        let loaded = helper.load_earlier(&context()).await.unwrap();
        assert_eq!(shape(&loaded), earlier_then(ids_of(&all[2..])));
        // A window starting at 4 has `before` 2: it starts lower, across the hole, and adds nothing.
        assert_same(&helper.merge(&window_of(&all, 2, 19)), &loaded);
        // The start moved to 2: a window of the first two entries continues it, without a gap.
        let start = helper.merge(&window_of(&all, 0, 1));
        assert_eq!(shape(&start), ids_of(&all));
    }

    #[test]
    fn keeps_the_items_of_a_transcript_without_entries_when_an_empty_window_s_before_moves() {
        let helper = new_transcript(loader(&[]).0, None);
        let first = helper.merge(&window_at(Some(5), &[]));
        assert_eq!(shape(&first), items(&["earlier"]));
        assert_same(&helper.merge(&window_at(Some(7), &[])), &first);
        assert_eq!(helper.newest(), Some(EntryId(7)));
    }
}

mod conversationtranscript_gaps {
    use super::*;

    #[tokio::test]
    async fn takes_an_empty_window_at_or_before_newest_as_nothing_it_may_be_an_older_value() {
        let helper = new_transcript(loader(&notes(&[7, 8, 9])).0, Some(1.0));
        let view = helper.merge(&window_at(Some(9), &[]));
        // An older empty value replayed: entries reached only 8 then.
        assert_same(&helper.merge(&window_at(Some(8), &[])), &view);
        assert_eq!(shape(&view), items(&["earlier"]));
        // The earlier pages come in order, before nothing: no gap stands for an entry above them.
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            items(&["earlier", "9"])
        );
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            items(&["earlier", "8", "9"])
        );
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            items(&["7", "8", "9"])
        );
    }

    #[tokio::test]
    async fn keeps_the_earlier_marker_after_an_empty_window_without_before_as_of_a_replica_with_no_entries_yet()
     {
        let helper = new_transcript(loader(&notes(&[1, 2, 3])).0, None);
        let view = helper.merge(&window_at(Some(2), &[3]));
        assert_same(&helper.merge(&window_at(None, &[])), &view);
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            items(&["1", "2", "3"])
        );
    }

    #[test]
    fn keeps_one_gap_per_run_of_missing_entries_a_window_past_a_gap_that_ends_at_newest_widens_it()
    {
        let helper = new_transcript(loader(&[]).0, None);
        helper.merge(&window_at(Some(4), &[5, 6]));
        helper.merge(&window_at(Some(10), &[]));
        assert_eq!(
            shape(&helper.merge(&window_at(Some(20), &[]))),
            items(&["earlier", "5", "6", "gap 6..21"])
        );
        assert_eq!(
            shape(&helper.merge(&window_at(Some(30), &[31]))),
            items(&["earlier", "5", "6", "gap 6..31", "31"])
        );
    }

    #[test]
    fn keeps_the_gap_when_a_window_continues_its_last_entry_and_appends_the_entries_after_it() {
        let helper = new_transcript(loader(&[]).0, None);
        helper.merge(&window_at(Some(4), &[5, 6]));
        helper.merge(&window_at(Some(10), &[]));
        helper.merge(&window_at(Some(20), &[]));
        assert_eq!(
            shape(&helper.merge(&window_at(Some(20), &[21, 22]))),
            items(&["earlier", "5", "6", "gap 6..21", "21", "22"])
        );
    }

    #[tokio::test]
    async fn opens_a_gap_of_its_own_after_a_held_entry_and_a_stale_descriptor_never_loads_a_neighbouring_gap()
     {
        let (load, queries) = recording(&notes(&[1, 2, 3, 4, 5, 6, 7, 8, 9]));
        let helper = new_transcript(load, None);
        helper.merge(&window_at(None, &[1]));
        let stale = gap(&helper.merge(&window_at(Some(3), &[])));
        // The run of missing entries grows past the window's `before` (5): one gap; past the held 6 a second one opens.
        assert_eq!(
            shape(&helper.merge(&window_at(Some(5), &[6]))),
            items(&["1", "gap 1..6", "6"])
        );
        assert_eq!(
            shape(&helper.merge(&window_at(Some(8), &[9]))),
            items(&["1", "gap 1..6", "6", "gap 6..9", "9"])
        );
        let filled = helper.fill_gap(&stale, &context()).await.unwrap();
        assert_eq!(
            shape(&filled),
            items(&["1", "2", "3", "4", "5", "6", "gap 6..9", "9"])
        );
        assert_same(&helper.fill_gap(&stale, &context()).await.unwrap(), &filled);
        assert_eq!(*queries.lock(), [ascending(2, 5)]);
    }

    #[tokio::test]
    async fn loads_a_stale_descriptor_of_a_gap_since_filled_no_more() {
        let (inner, calls) = loader(&notes(&[1, 2, 3]));
        let helper = new_transcript(inner, None);
        helper.merge(&window_at(None, &[1]));
        let first = gap(&helper.merge(&window_at(Some(2), &[])));
        assert_eq!(
            shape(&helper.merge(&window_at(Some(3), &[]))),
            items(&["1", "gap 1..4"])
        );
        let filled = helper.fill_gap(&first, &context()).await.unwrap();
        assert_eq!(shape(&filled), items(&["1", "2", "3"]));
        assert_same(&helper.fill_gap(&first, &context()).await.unwrap(), &filled);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn closes_a_gap_over_an_id_hole_when_a_window_shows_the_last_entry_missing() {
        let helper = new_transcript(loader(&[]).0, None);
        helper.merge(&window_at(None, &[1]));
        // 3 is no entry: the window's `before` says 2 is the last one before 4.
        assert_eq!(
            shape(&helper.merge(&window_at(Some(2), &[4]))),
            items(&["1", "gap 1..4", "4"])
        );
        let filled = helper.merge(&window_at(Some(1), &[2]));
        assert_eq!(shape(&filled), items(&["1", "2", "4"]));
        assert!(Arc::ptr_eq(
            &helper.merge(&window_at(Some(2), &[4])).items,
            &filled.items
        ));
    }

    #[tokio::test]
    async fn leaves_no_gap_of_ids_a_window_showed_hold_none_when_a_page_completes_after_it() {
        let gate = deferred::<()>();
        let helper = new_transcript(gated(&notes(&[9, 10, 11, 19, 20]), &gate).0, Some(2.0));
        helper.merge(&window_at(None, &[9]));
        let found = gap(&helper.merge(&window_at(Some(19), &[20])));
        let loading = helper.fill_gap(&found, &context());
        // A wider window: 11 is the entry before 19.
        assert_eq!(
            shape(&helper.merge(&window_at(Some(11), &[19, 20]))),
            items(&["9", "gap 9..19", "19", "20"])
        );
        gate.resolve(());
        // The page (10, 11) has a next cursor, as 19 was in its query; nothing is missing after it.
        let filled = loading.await.unwrap();
        assert_eq!(shape(&filled), items(&["9", "10", "11", "19", "20"]));
        assert!(Arc::ptr_eq(
            &helper.merge(&window_at(Some(11), &[19, 20])).items,
            &filled.items
        ));
    }

    #[tokio::test]
    async fn keeps_an_unproven_gap_below_a_descending_page_until_a_window_shows_the_ids_between_hold_none()
     {
        let helper = new_transcript(loader(&notes(&[1, 2, 4, 5])).0, Some(1.0));
        helper.merge(&window_at(Some(4), &[5]));
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            items(&["earlier", "4", "5"])
        );
        // Entries 1 and 2, from a window older than the page: 3 may be an entry.
        assert_eq!(
            shape(&helper.merge(&window_at(None, &[1, 2]))),
            items(&["1", "2", "gap 2..4", "4", "5"])
        );
        assert_eq!(
            shape(&helper.merge(&window_at(Some(2), &[4, 5]))),
            items(&["1", "2", "4", "5"])
        );
    }

    #[tokio::test]
    async fn places_an_earlier_page_that_completes_after_a_later_empty_window_moved_before() {
        let helper = new_transcript(loader(&notes(&[1, 2, 4, 5])).0, Some(1.0));
        helper.merge(&window_at(Some(2), &[]));
        let loading = helper.load_earlier(&context());
        helper.merge(&window_at(Some(5), &[]));
        assert_eq!(
            shape(&loading.await.unwrap()),
            items(&["earlier", "2", "gap 2..6"])
        );
    }

    #[tokio::test]
    async fn shares_one_load_between_a_stale_and_the_current_descriptor_while_a_window_shrinks_the_gap_from_above()
     {
        let gate = deferred::<()>();
        let (load, queries) = gated(&notes(&[1, 2, 3, 4]), &gate);
        let helper = new_transcript(load, None);
        helper.merge(&window_at(None, &[1]));
        let first = gap(&helper.merge(&window_at(Some(3), &[4])));
        let a = helper.fill_gap(&first, &context());
        let shrunk = gap(&helper.merge(&window_at(Some(2), &[3, 4])));
        assert_eq!(shrunk, gap_item(1, 3));
        let (b, c) = (
            helper.fill_gap(&first, &context()),
            helper.fill_gap(&shrunk, &context()),
        );
        gate.resolve(());
        let (a, b, c) = futures::join!(a, b, c);
        let a = a.unwrap();
        assert!(Arc::ptr_eq(&b.unwrap().items, &a.items));
        assert!(Arc::ptr_eq(&c.unwrap().items, &a.items));
        assert_eq!(shape(&a), items(&["1", "2", "3", "4"]));
        assert_eq!(*queries.lock(), [ascending(2, 3)]);
    }

    #[tokio::test]
    async fn learns_a_gap_misses_fewer_ids_without_replacing_its_item_and_fills_it_up_to_the_last_one_it_may_miss()
     {
        let (load, queries) = recording(&notes(&[13, 14, 16, 17]));
        let helper = new_transcript(load, Some(1.0));
        helper.merge(&window_at(Some(16), &[17]));
        // The page before 17 holds 16 and has more: 15 may be an entry.
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            items(&["earlier", "16", "17"])
        );
        // An older window: entries from the start up to 13; 14 and 15 may be missing.
        let old = helper.merge(&window_at(None, &[13]));
        assert_eq!(shape(&old), items(&["13", "gap 13..16", "16", "17"]));
        // A window whose `before` is 14: 15 is no entry. Nothing shown changes.
        let refined = helper.merge(&window_at(Some(14), &[16, 17]));
        assert_same(&refined, &old);
        assert_eq!(
            shape(&helper.fill_gap(&gap(&refined), &context()).await.unwrap()),
            items(&["13", "14", "16", "17"])
        );
        assert_eq!(queries.lock().last(), Some(&ascending(14, 14)));
    }

    #[tokio::test]
    async fn loads_nothing_for_a_descriptor_that_reaches_only_ids_a_window_showed_hold_none() {
        let (load, calls) = loader(&notes(&[1, 2, 3, 4, 5, 10]));
        let helper = new_transcript(load, None);
        helper.merge(&window_at(None, &[1]));
        // 5 is the entry before 10: 2 to 5 may be missing, 6 to 9 are no entries.
        let view = helper.merge(&window_at(Some(5), &[10]));
        assert_eq!(shape(&view), items(&["1", "gap 1..10", "10"]));
        let stale = gap_item(6, 10);
        assert_same(&helper.fill_gap(&stale, &context()).await.unwrap(), &view);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn shares_the_load_under_way_with_the_gap_widened_past_it_what_the_page_leaves_loads_next()
     {
        let gate = deferred::<()>();
        let (load, queries) = gated(&notes(&[1, 2, 3, 4, 5]), &gate);
        let helper = new_transcript(load, Some(2.0));
        helper.merge(&window_at(None, &[1]));
        let first = gap(&helper.merge(&window_at(Some(3), &[])));
        let loading = helper.fill_gap(&first, &context());
        let widened = gap(&helper.merge(&window_at(Some(5), &[])));
        assert_eq!(widened, gap_item(1, 6));
        let joined = helper.fill_gap(&widened, &context());
        gate.resolve(());
        let (loaded, joined) = futures::join!(loading, joined);
        let loaded = loaded.unwrap();
        assert!(Arc::ptr_eq(&joined.unwrap().items, &loaded.items));
        assert_eq!(shape(&loaded), items(&["1", "2", "3", "gap 3..6"]));
        assert_eq!(
            shape(&helper.fill_gap(&widened, &context()).await.unwrap()),
            items(&["1", "2", "3", "4", "5"])
        );
        assert_eq!(*queries.lock(), [ascending(2, 3), ascending(4, 5)]);
    }

    /// A load under way, the gap widened past it and shrunk back: the calls of every descriptor of it on the way,
    /// and the shrunk gap, with the loader's queries.
    struct WidenedAndShrunk {
        helper: ConversationTranscript,
        gate: Deferred<()>,
        queries: Queries,
        shrunk: TranscriptItem,
        loads: Vec<BoxFuture<'static, Result<TranscriptView, AbortReason>>>,
    }

    fn widened_and_shrunk() -> WidenedAndShrunk {
        let gate = deferred::<()>();
        let (load, queries) = gated(&notes(&[1, 2, 3, 4, 5]), &gate);
        let helper = new_transcript(load, None);
        helper.merge(&window_at(None, &[1]));
        let first = gap(&helper.merge(&window_at(Some(3), &[])));
        let loading = helper.fill_gap(&first, &context());
        let widened = gap(&helper.merge(&window_at(Some(5), &[])));
        let joined = helper.fill_gap(&widened, &context());
        // A window of 4 and 5 after 3: the gap misses 2 and 3 again.
        let shrunk = gap(&helper.merge(&window_at(Some(3), &[4, 5])));
        assert_eq!(shrunk, gap_item(1, 4));
        let loads = Vec::from([
            loading,
            joined,
            helper.fill_gap(&first, &context()),
            helper.fill_gap(&shrunk, &context()),
        ]);
        WidenedAndShrunk {
            helper,
            gate,
            queries,
            shrunk,
            loads,
        }
    }

    #[tokio::test]
    async fn shares_the_load_under_way_across_a_widening_and_a_shrink_back_when_it_resolves() {
        let WidenedAndShrunk {
            gate,
            queries,
            loads,
            ..
        } = widened_and_shrunk();
        gate.resolve(());
        let views: Vec<TranscriptView> = futures::future::join_all(loads)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        // The one page closes the gap.
        assert_eq!(shape(&views[0]), items(&["1", "2", "3", "4", "5"]));
        assert!(
            views
                .iter()
                .all(|view| Arc::ptr_eq(&view.items, &views[0].items))
        );
        assert_eq!(queries.lock().len(), 1);
    }

    #[tokio::test]
    async fn shares_the_load_under_way_across_a_widening_and_a_shrink_back_when_it_rejects() {
        let WidenedAndShrunk {
            helper,
            gate,
            queries,
            shrunk,
            loads,
        } = widened_and_shrunk();
        gate.reject(plain_error("offline"));
        for result in futures::future::join_all(loads).await {
            assert_throws(result, "offline");
        }
        // Released: the next ask loads the gap as it is now.
        assert_throws(helper.fill_gap(&shrunk, &context()).await, "offline");
        assert_eq!(*queries.lock(), [ascending(2, 3), ascending(2, 3)]);
    }

    /// A gap whose start moved while its first page loads, each load waiting for a gate of its own: the transcript,
    /// both loads, their gates in the order the loads started, and their queries.
    struct MovedStart {
        helper: ConversationTranscript,
        loading: BoxFuture<'static, Result<TranscriptView, AbortReason>>,
        own: BoxFuture<'static, Result<TranscriptView, AbortReason>>,
        gates: Arc<Mutex<Vec<Deferred<()>>>>,
        queries: Queries,
    }

    async fn moved_start() -> MovedStart {
        let (inner, _) = loader(&notes(&[1, 2, 3, 4, 5]));
        let gates = Arc::new(Mutex::new(Vec::<Deferred<()>>::new()));
        let queries = Queries::default();
        let load: EntryLoader = {
            let (gates, queries) = (gates.clone(), queries.clone());
            Arc::new(move |query: EntryQuery, limit, call_context| {
                let gate = deferred::<()>();
                gates.lock().push(gate.clone());
                queries.lock().push(query_of(&query));
                let inner = inner.clone();
                async move {
                    gate.promise.await?;
                    inner(query, limit, call_context).await
                }
                .boxed()
            })
        };
        let helper = new_transcript(load, Some(1.0));
        helper.merge(&window_at(None, &[1]));
        let first = gap(&helper.merge(&window_at(Some(3), &[])));
        let mut loading = helper.fill_gap(&first, &context());
        // A window of 2: the gap starts after 2 now. The page under way brings only 2, so 3 loads on its own.
        let moved = gap(&helper.merge(&window_at(Some(1), &[2])));
        assert_eq!(moved, gap_item(2, 4));
        let mut own = helper.fill_gap(&moved, &context());
        // Both loaders start once their loads are first polled.
        assert!(futures::poll!(&mut loading).is_pending());
        assert!(futures::poll!(&mut own).is_pending());
        assert_eq!(*queries.lock(), [ascending(2, 3), ascending(3, 3)]);
        MovedStart {
            helper,
            loading,
            own,
            gates,
            queries,
        }
    }

    #[tokio::test]
    async fn loads_a_gap_whose_start_moved_on_its_own_both_loads_settle_in_order() {
        let MovedStart {
            helper,
            loading,
            own,
            gates,
            queries,
        } = moved_start().await;
        let gates = gates.lock().clone();
        gates[0].resolve(());
        loading.await.unwrap();
        gates[1].resolve(());
        own.await.unwrap();
        assert_eq!(
            shape(&helper.merge(&window_at(Some(1), &[2]))),
            items(&["1", "2", "3"])
        );
        assert_eq!(queries.lock().len(), 2);
    }

    #[tokio::test]
    async fn loads_a_gap_whose_start_moved_on_its_own_both_loads_settle_in_reverse() {
        let MovedStart {
            helper,
            loading,
            own,
            gates,
            queries,
        } = moved_start().await;
        let gates = gates.lock().clone();
        gates[1].resolve(());
        own.await.unwrap();
        gates[0].resolve(());
        loading.await.unwrap();
        assert_eq!(
            shape(&helper.merge(&window_at(Some(1), &[2]))),
            items(&["1", "2", "3"])
        );
        assert_eq!(queries.lock().len(), 2);
    }

    #[tokio::test]
    async fn loads_gaps_of_separate_starts_independently_and_again_after_a_load_rejected() {
        let (inner, calls) = loader(&notes(&[1, 2, 3, 4, 5]));
        let fail = Arc::new(AtomicBool::new(true));
        let load: EntryLoader = {
            let fail = fail.clone();
            Arc::new(move |query, limit, call_context| {
                let (fail, inner) = (fail.clone(), inner.clone());
                async move {
                    if fail.load(Ordering::SeqCst) {
                        return Err(plain_error("offline"));
                    }
                    inner(query, limit, call_context).await
                }
                .boxed()
            })
        };
        let helper = new_transcript(load, None);
        helper.merge(&window_at(None, &[1]));
        helper.merge(&window_at(Some(2), &[3]));
        let view = helper.merge(&window_at(Some(4), &[5]));
        let gaps: Vec<TranscriptItem> = view
            .items
            .iter()
            .filter(|item| matches!(item, TranscriptItem::Gap { .. }))
            .cloned()
            .collect();
        let [low, high] = gaps.as_slice() else {
            panic!("two gaps, got {gaps:?}");
        };
        let (a, b) = futures::join!(
            helper.fill_gap(low, &context()),
            helper.fill_gap(high, &context())
        );
        assert_throws(a, "offline");
        assert_throws(b, "offline");
        fail.store(false, Ordering::SeqCst);
        helper.fill_gap(low, &context()).await.unwrap();
        assert_eq!(
            shape(&helper.fill_gap(high, &context()).await.unwrap()),
            items(&["1", "2", "3", "4", "5"])
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

mod conversationtranscript_over_every_sequence_of_three_windows {
    //! Every window over a transcript of six entries with holes, merged three at a time, with a gap's or an earlier
    //! page under way across the third, a gap's page completed between the second and the third, an earlier page
    //! completed between the first two, or none; then the last window again with new docs. After each step: items in
    //! order, each entry or gap once, gaps a held entry apart, unchanged items kept; then everything loaded: the whole
    //! transcript.

    use std::collections::BTreeMap;

    use super::*;

    const IDS: [u64; 6] = [1, 2, 4, 5, 8, 11];

    /// The load the explorer runs beside its windows.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Load {
        None,
        /// A gap's first page under way across the third window.
        Gap,
        /// The earlier page under way across the third window.
        Earlier,
        /// A gap's first page completed between the second window and the third.
        GapDone,
        /// The earlier page completed between the first window and the second.
        EarlierDone,
    }

    impl Load {
        fn loads_a_gap(self) -> bool {
            match self {
                Load::Gap | Load::GapDone => true,
                Load::None | Load::Earlier | Load::EarlierDone => false,
            }
        }
    }

    /// Every window: entries `IDS[start..end]` after the one before them.
    fn every_window() -> Vec<ConversationView> {
        let mut windows = Vec::new();
        for start in 0..=IDS.len() {
            for end in start..=IDS.len() {
                let before = start.checked_sub(1).map(|index| IDS[index]);
                windows.push(window_at(before, &IDS[start..end]));
            }
        }
        windows
    }

    /// The entries `view` holds and the IDs its gaps and its earlier marker stand for, of `ids`, each once, in order.
    fn stands_for(view: &TranscriptView, ids: &[u64]) -> Vec<u64> {
        let start = match view
            .items
            .iter()
            .find(|item| !matches!(item, TranscriptItem::Earlier))
        {
            Some(TranscriptItem::Entry { entry }) => entry.id.0,
            Some(TranscriptItem::Gap { after, .. }) => after.0 + 1,
            Some(TranscriptItem::Earlier) | None => u64::MAX,
        };
        let mut covered = Vec::new();
        if matches!(view.items.first(), Some(TranscriptItem::Earlier)) {
            covered.extend(ids.iter().copied().filter(|id| *id < start));
        }
        for item in view.items.iter() {
            match item {
                TranscriptItem::Entry { entry } => covered.push(entry.id.0),
                TranscriptItem::Gap { after, up_to } => covered.extend(
                    ids.iter()
                        .copied()
                        .filter(|id| *id > after.0 && *id < up_to.0),
                ),
                TranscriptItem::Earlier => {}
            }
        }
        covered
    }

    fn text(window: &ConversationView) -> String {
        let before = window
            .before
            .map_or("-".to_owned(), |before| before.0.to_string());
        let ids: Vec<String> = window
            .entries
            .iter()
            .map(|entry| entry.id.0.to_string())
            .collect();
        format!("{before}:[{}]", ids.join(","))
    }

    /// One sequence's transcript and the steps it took, keeping the first trace of each problem.
    struct Run<'a> {
        helper: ConversationTranscript,
        trace: Vec<String>,
        problems: &'a mut BTreeMap<&'static str, String>,
    }

    impl Run<'_> {
        fn fail(&mut self, problem: &'static str, view: &TranscriptView) {
            if !self.problems.contains_key(problem) {
                let shown = format!("{} -> {}", self.trace.join(" "), shape(view).join(" "));
                self.problems.insert(problem, shown);
            }
        }

        /// Record `what` gave `view` after `previous`, and check it.
        fn step(
            &mut self,
            previous: Option<&TranscriptView>,
            view: TranscriptView,
            what: String,
        ) -> TranscriptView {
            self.trace.push(what);
            let newest = self.helper.newest().map_or(0, |newest| newest.0);
            let known: Vec<u64> = IDS.iter().copied().filter(|id| *id <= newest).collect();
            if stands_for(&view, &known) != known {
                self.fail("order or coverage", &view);
            }
            for (index, item) in view.items.iter().enumerate() {
                if let TranscriptItem::Gap { after, up_to } = item {
                    if matches!(view.items.get(index + 1), Some(TranscriptItem::Gap { .. })) {
                        self.fail("adjacent gaps", &view);
                    }
                    if after >= up_to {
                        self.fail("empty gap", &view);
                    }
                }
            }
            if let Some(previous) = previous
                && (previous.items == view.items) != Arc::ptr_eq(&previous.items, &view.items)
            {
                self.fail("items identity", &view);
            }
            view
        }

        /// A gap's first page, or the earlier one, when `shown` has one to load.
        fn start(
            &self,
            load: Load,
            shown: &TranscriptView,
        ) -> Option<BoxFuture<'static, Result<TranscriptView, AbortReason>>> {
            if load.loads_a_gap() {
                let gap = gap_of(shown)?;
                return Some(self.helper.fill_gap(&gap, &context()));
            }
            matches!(shown.items.first(), Some(TranscriptItem::Earlier))
                .then(|| self.helper.load_earlier(&context()))
        }

        /// A load completed before the next window, if `shown` has one to load.
        async fn complete(&mut self, load: Load, shown: TranscriptView) -> Option<TranscriptView> {
            let loaded = self.start(load, &shown)?.await.unwrap();
            Some(self.step(Some(&shown), loaded, format!("{load:?}")))
        }
    }

    /// Every sequence of three windows with `load` beside them: the problems found, each with its first trace, and
    /// how many sequences ran through.
    async fn explore(load: Load) -> (BTreeMap<&'static str, String>, usize) {
        let windows = every_window();
        let entries = notes(&IDS);
        let mut problems = BTreeMap::new();
        let mut ran = 0;
        for a in &windows {
            for b in &windows {
                for c in &windows {
                    let mut run = Run {
                        helper: new_transcript(loader(&entries).0, Some(1.0)),
                        trace: Vec::new(),
                        problems: &mut problems,
                    };
                    let mut view = run.step(None, run.helper.merge(a), text(a));
                    if load == Load::EarlierDone {
                        let Some(loaded) = run.complete(load, view).await else {
                            continue;
                        };
                        view = loaded;
                    }
                    view = run.step(Some(&view), run.helper.merge(b), text(b));
                    if load == Load::GapDone {
                        let Some(loaded) = run.complete(load, view).await else {
                            continue;
                        };
                        view = loaded;
                    }
                    let loading = match load {
                        Load::Gap | Load::Earlier => {
                            let Some(loading) = run.start(load, &view) else {
                                continue;
                            };
                            Some(loading)
                        }
                        Load::None | Load::GapDone | Load::EarlierDone => None,
                    };
                    view = run.step(Some(&view), run.helper.merge(c), text(c));
                    if let Some(loading) = loading {
                        let loaded = loading.await.unwrap();
                        view = run.step(Some(&view), loaded, format!("{load:?}"));
                    }
                    let redocs = ConversationView {
                        docs: docs(json!({ "pi.live": {} })),
                        ..c.clone()
                    };
                    view = run.step(Some(&view), run.helper.merge(&redocs), "docs".to_owned());
                    ran += 1;
                    for _ in 0..20 {
                        let next = if let Some(gap) = gap_of(&view) {
                            run.helper.fill_gap(&gap, &context()).await.unwrap()
                        } else if matches!(view.items.first(), Some(TranscriptItem::Earlier)) {
                            run.helper.load_earlier(&context()).await.unwrap()
                        } else {
                            break;
                        };
                        view = run.step(Some(&view), next, "fill".to_owned());
                    }
                    let newest = run.helper.newest().map_or(0, |newest| newest.0);
                    let whole: Vec<String> = IDS
                        .iter()
                        .filter(|id| **id <= newest)
                        .map(u64::to_string)
                        .collect();
                    if shape(&view) != whole {
                        run.fail("loaded", &view);
                    }
                }
            }
        }
        (problems, ran)
    }

    async fn assert_holds(load: Load) {
        let (problems, ran) = explore(load).await;
        assert_eq!(problems, BTreeMap::new());
        assert!(ran > 0, "no sequence ran through with {load:?}");
    }

    #[tokio::test]
    async fn keeps_order_coverage_and_identity_and_loads_to_the_whole_transcript_without_a_load() {
        assert_holds(Load::None).await;
    }

    #[tokio::test]
    async fn keeps_order_coverage_and_identity_and_loads_to_the_whole_transcript_with_a_gap_s_page_under_way()
     {
        assert_holds(Load::Gap).await;
    }

    #[tokio::test]
    async fn keeps_order_coverage_and_identity_and_loads_to_the_whole_transcript_with_an_earlier_page_under_way()
     {
        assert_holds(Load::Earlier).await;
    }

    #[tokio::test]
    async fn keeps_order_coverage_and_identity_and_loads_to_the_whole_transcript_with_a_gap_s_page_completed()
     {
        assert_holds(Load::GapDone).await;
    }

    #[tokio::test]
    async fn keeps_order_coverage_and_identity_and_loads_to_the_whole_transcript_with_an_earlier_page_completed()
     {
        assert_holds(Load::EarlierDone).await;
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

    /// The root's watch value for `window`, taken and stopped.
    async fn snapshot(root: &dyn Conversation, window: ConversationWindow) -> ConversationView {
        let watch = root.watch(&context(), Some(window)).await.unwrap();
        let value = watch.value();
        watch.stop().await;
        value
    }

    fn min(min: f64) -> ConversationWindow {
        ConversationWindow {
            min: Some(min),
            ..ConversationWindow::default()
        }
    }

    /// `root.entries()` as a transcript's loader.
    fn entries_of(root: &Arc<dyn Conversation>) -> EntryLoader {
        let root = root.clone();
        Arc::new(
            move |query: EntryQuery, limit: usize, call_context: Context| {
                let root = root.clone();
                async move { root.entries(query, limit, None, &call_context).await }.boxed()
            },
        )
    }

    /// `entries_of(root)`, waiting for `gate` and keeping its queries.
    fn gated_entries_of(
        root: &Arc<dyn Conversation>,
        gate: &Deferred<()>,
    ) -> (EntryLoader, Queries) {
        let inner = entries_of(root);
        let queries = Queries::default();
        let kept = queries.clone();
        let gate = gate.clone();
        let load: EntryLoader = Arc::new(move |query: EntryQuery, limit, call_context| {
            kept.lock().push(query_of(&query));
            let (gate, inner) = (gate.clone(), inner.clone());
            async move {
                gate.promise.await?;
                inner(query, limit, call_context).await
            }
            .boxed()
        });
        (load, queries)
    }

    /// The root's entry IDs up to `newest`.
    async fn up_to(root: &dyn Conversation, newest: u64) -> Vec<String> {
        all_entries(root, None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| entry.id.0 <= newest)
            .map(|entry| entry.id.0.to_string())
            .collect()
    }

    /// Loads every gap and earlier page of `helper`, from `view`.
    async fn load_all(helper: &ConversationTranscript, mut view: TranscriptView) -> TranscriptView {
        for _ in 0..50 {
            view = if let Some(gap) = gap_of(&view) {
                helper.fill_gap(&gap, &context()).await.unwrap()
            } else if matches!(view.items.first(), Some(TranscriptItem::Earlier)) {
                helper.load_earlier(&context()).await.unwrap()
            } else {
                return view;
            };
        }
        panic!("still loading after 50 rounds");
    }

    async fn other_conversation(harness: &Arc<dyn Harness>) -> Arc<dyn Conversation> {
        harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap()
    }

    /// A Harness whose root got five notes, and the values watches gave after each: `empty[n]` a window resumed past
    /// the newest entry after `n` notes (`before` the newest), `one[n - 1]` a window of the newest note alone.
    struct FiveNotes {
        harness: Arc<dyn Harness>,
        root: Arc<dyn Conversation>,
        empty: Vec<ConversationView>,
        one: Vec<ConversationView>,
        /// The notes' IDs.
        ids: Vec<u64>,
    }

    async fn five_notes() -> FiveNotes {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let past = ConversationWindow {
            from: Some(EntryId(1_000_000)),
            ..ConversationWindow::default()
        };
        let mut empty = Vec::from([snapshot(root.as_ref(), past).await]);
        let mut one = Vec::new();
        for _ in 0..5 {
            note(root.as_ref()).await;
            empty.push(snapshot(root.as_ref(), past).await);
            one.push(snapshot(root.as_ref(), min(1.0)).await);
        }
        let ids = one.iter().map(|value| value.entries[0].id.0).collect();
        FiveNotes {
            harness,
            root,
            empty,
            one,
            ids,
        }
    }

    #[tokio::test]
    async fn takes_an_older_empty_value_as_nothing_earlier_pages_land_before_every_later_entry() {
        let FiveNotes {
            harness,
            root,
            empty,
            ids,
            ..
        } = five_notes().await;
        let (b, c) = (ids[1], ids[2]);
        let helper = new_transcript(entries_of(&root), Some(1.0));
        let view = helper.merge(&empty[3]);
        assert!(Arc::ptr_eq(&helper.merge(&empty[2]).items, &view.items));
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            earlier_then(Vec::from([c.to_string()]))
        );
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            earlier_then(Vec::from([b.to_string(), c.to_string()]))
        );
        assert_eq!(
            shape(&load_all(&helper, view).await),
            up_to(root.as_ref(), c).await
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_earlier_marker_after_an_empty_value_from_before_the_first_entry() {
        let FiveNotes {
            harness,
            root,
            empty,
            one,
            ids,
        } = five_notes().await;
        let helper = new_transcript(entries_of(&root), None);
        let view = helper.merge(&one[2]);
        assert!(Arc::ptr_eq(&helper.merge(&empty[0]).items, &view.items));
        assert_eq!(
            shape(&helper.load_earlier(&context()).await.unwrap()),
            up_to(root.as_ref(), ids[2]).await
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn loads_nothing_for_a_stale_descriptor_of_a_gap_since_filled() {
        let FiveNotes {
            harness,
            root,
            empty,
            one,
            ids,
        } = five_notes().await;
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        let helper = new_transcript(entries_of(&root), None);
        helper.merge(&one[0]);
        let first = gap(&helper.merge(&empty[2]));
        let shown = shape(&helper.merge(&empty[3]));
        assert_eq!(
            shown[shown.len() - 2..],
            [a.to_string(), format!("gap {a}..{}", c + 1)]
        );
        let filled = helper.fill_gap(&first, &context()).await.unwrap();
        let shown = shape(&filled);
        assert_eq!(
            shown[shown.len() - 3..],
            [a.to_string(), b.to_string(), c.to_string()]
        );
        assert_same(&helper.fill_gap(&first, &context()).await.unwrap(), &filled);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn places_an_earlier_page_that_completes_after_older_empty_values_no_gap_no_duplicate() {
        let FiveNotes {
            harness,
            root,
            empty,
            one,
            ids,
        } = five_notes().await;
        let (d, e) = (ids[3], ids[4]);
        let helper = new_transcript(entries_of(&root), Some(1.0));
        let view = helper.merge(&one[4]);
        assert!(Arc::ptr_eq(&helper.merge(&empty[3]).items, &view.items));
        let loading = helper.load_earlier(&context());
        assert!(Arc::ptr_eq(&helper.merge(&empty[2]).items, &view.items));
        assert_eq!(
            shape(&loading.await.unwrap()),
            earlier_then(Vec::from([d.to_string(), e.to_string()]))
        );
        assert_eq!(
            shape(&load_all(&helper, view).await),
            up_to(root.as_ref(), e).await
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn loads_a_gap_once_while_a_wider_window_shrinks_it_from_above() {
        let FiveNotes {
            harness, root, one, ..
        } = five_notes().await;
        let gate = deferred::<()>();
        let (load, queries) = gated_entries_of(&root, &gate);
        let helper = new_transcript(load, None);
        helper.merge(&one[0]);
        let first = gap(&helper.merge(&one[4]));
        let loading = helper.fill_gap(&first, &context());
        let current = gap(&helper.merge(&snapshot(root.as_ref(), min(2.0)).await));
        assert_ne!(current, first);
        let (stale, now) = (
            helper.fill_gap(&first, &context()),
            helper.fill_gap(&current, &context()),
        );
        gate.resolve(());
        let (loaded, stale, now) = futures::join!(loading, stale, now);
        let loaded = loaded.unwrap();
        assert!(Arc::ptr_eq(&stale.unwrap().items, &loaded.items));
        assert!(Arc::ptr_eq(&now.unwrap().items, &loaded.items));
        assert_eq!(queries.lock().len(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn learns_a_gap_misses_fewer_ids_across_another_conversation_s_entry_without_replacing_anything()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let other = other_conversation(&harness).await;
        note(root.as_ref()).await;
        let a = snapshot(root.as_ref(), min(1.0)).await;
        note(root.as_ref()).await;
        let b = snapshot(root.as_ref(), min(1.0)).await;
        note(other.as_ref()).await;
        note(root.as_ref()).await;
        note(root.as_ref()).await;
        let d = snapshot(root.as_ref(), min(1.0)).await;
        let cd = snapshot(root.as_ref(), min(2.0)).await;
        let open = deferred::<()>();
        open.resolve(());
        let (load, queries) = gated_entries_of(&root, &open);
        let helper = new_transcript(load, Some(1.0));
        helper.merge(&d);
        helper.load_earlier(&context()).await.unwrap();
        let first = helper.merge(&a);
        // The newest two notes, after the second: the other conversation's entry is no entry of this one.
        let wider = helper.merge(&ConversationView {
            conversation: a.conversation.clone(),
            docs: a.docs.clone(),
            ..cd
        });
        assert_same(&wider, &first);
        let loaded = helper.fill_gap(&gap(&first), &context()).await.unwrap();
        assert!(!has_gap(&loaded));
        assert_eq!(
            queries.lock().last().and_then(|query| query.1),
            Some(b.entries[0].id.0)
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn closes_a_gap_whose_last_entry_a_window_shows_across_another_conversation_s_entry() {
        let FiveNotes {
            harness, root, one, ..
        } = five_notes().await;
        let other = other_conversation(&harness).await;
        note(other.as_ref()).await;
        note(root.as_ref()).await;
        let helper = new_transcript(entries_of(&root), None);
        helper.merge(&one[2]);
        let high = snapshot(root.as_ref(), min(1.0)).await;
        helper.merge(&high);
        helper.merge(&one[3]);
        let filled = helper.merge(&one[4]);
        assert!(!has_gap(&filled));
        assert!(Arc::ptr_eq(&helper.merge(&high).items, &filled.items));
        assert_eq!(root.id(), high.conversation.id);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_no_gap_of_ids_a_wider_window_showed_hold_none_when_a_page_completes_after_it() {
        let FiveNotes {
            harness, root, one, ..
        } = five_notes().await;
        let other = other_conversation(&harness).await;
        note(other.as_ref()).await;
        note(root.as_ref()).await;
        note(root.as_ref()).await;
        // Held: the third note and the newest; missing: the fourth and fifth, then the one before the newest.
        let helper = new_transcript(entries_of(&root), Some(2.0));
        helper.merge(&one[2]);
        let high = helper.merge(&snapshot(root.as_ref(), min(1.0)).await);
        let loading = helper.fill_gap(&gap(&high), &context());
        let wider = snapshot(root.as_ref(), min(2.0)).await;
        helper.merge(&wider);
        // The page holds the fourth and fifth notes, with a next cursor: the note before the newest was in its query.
        let filled = loading.await.unwrap();
        assert!(!has_gap(&filled));
        assert!(Arc::ptr_eq(&helper.merge(&wider).items, &filled.items));
        harness.close(&context()).await.unwrap();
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
