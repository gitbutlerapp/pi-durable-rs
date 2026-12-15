use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::watch::PlainError;
use pi_durable_rs_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::view::{ConversationView, ConversationWindow};
use crate::ids::id_from_number;
use crate::types::{
    ConversationId, ConversationRecord, Cursor, EntryId, EntryQuery, EntryRecord, JsonObject, Page,
    ScanOrder,
};

/// One row of a client's transcript.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum TranscriptItem {
    Entry {
        entry: EntryRecord,
    },
    /// Entries strictly between `after` and `upTo` are missing: render "load more" and call `fillGap()`.
    #[serde(rename_all = "camelCase")]
    Gap {
        after: EntryId,
        up_to: EntryId,
    },
    /// The transcript continues above: render "load earlier" and call `loadEarlier()`. Always the first item.
    Earlier,
}

/// The conversation view as a renderer sees it: `items`, the client's whole transcript, instead of the window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TranscriptView {
    pub conversation: ConversationRecord,
    pub docs: IndexMap<String, JsonObject>,
    pub items: Arc<Vec<TranscriptItem>>,
}

/// Pages a conversation's entries, as `Conversation.entries()` does without a cursor. `query.conversation_id` is
/// ignored.
pub type EntryLoader = Arc<
    dyn Fn(
            EntryQuery,
            usize,
            Context,
        ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>>
        + Send
        + Sync,
>;

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ConversationTranscriptOptions {
    /// Entries `loadEarlier()` and `fillGap()` load per call; default 50.
    pub page_size: Option<f64>,
}

/// A load that concurrent callers share.
type SharedLoad = Shared<BoxFuture<'static, Result<TranscriptView, AbortReason>>>;

/// A gap item's bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Gap {
    after: EntryId,
    up_to: EntryId,
}

impl Gap {
    fn item(self) -> TranscriptItem {
        TranscriptItem::Gap {
            after: self.after,
            up_to: self.up_to,
        }
    }
}

/// A gap as the transcript keeps it: entries may be missing at IDs in (`item.after`, `last`]; the IDs after `last` and
/// before `item.up_to` hold none (a window's `before` showed it). `item` is what `items` shows. `last` drops in place
/// when a window shows that fewer IDs may be missing while the item stays.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Missing {
    item: Gap,
    last: f64,
}

/// What the transcript holds; see `ConversationTranscript`.
struct State {
    /// Every entry held, in ID order.
    entries: Vec<EntryRecord>,
    ids: HashSet<EntryId>,
    /// Gaps in ID order, a held entry between each two; a gap's item is replaced only when its bounds change.
    gaps: Vec<Missing>,
    /// Whether anything was merged yet.
    started: bool,
    /// Exclusive lower bound of the known range: entries at or below it are not loaded; `-Infinity` at the start.
    low: f64,
    /// Inclusive upper bound of the known range: the newest entry, or a later empty window's `before`.
    tail: f64,
    items: Arc<Vec<TranscriptItem>>,
    last: Option<ConversationView>,
    view: Option<TranscriptView>,
    /// The running `load_earlier()`, by its number.
    earlier: Option<(u64, SharedLoad)>,
    /// The running `fill_gap()` loads by the ID the gap starts after, each with its number.
    filling: HashMap<EntryId, (u64, SharedLoad)>,
    /// Numbers the shared loads, so a settled load clears only itself.
    loads: u64,
}

struct Inner {
    load: EntryLoader,
    page_size: usize,
    state: Mutex<State>,
}

/// What a client has of one conversation: every entry it got from a view or fetched, and the gaps between. A layer over
/// any `ConversationView`, wherever it comes from: call `merge()` with every value of the view; it returns the view
/// with the client's whole transcript as `items` instead of the window. Entries never change once committed, so the
/// transcript only grows; a window that dropped its oldest entries keeps them here.
///
/// A window whose `before` lies past the newest entry the client has does not continue it, after a stall, an
/// overflow, or a reconnect: the entries in between become a gap, one per run of missing entries. An empty window
/// only says that entries reach its `before`: one past `newest` opens or widens the gap up to it, any other changes
/// nothing (it may be an older value). Nothing counts entries or computes ranges from entry IDs, which have holes; only
/// exclusive bounds are turned into the inclusive bounds of `EntryQuery`. After a drop, a new watch with `resume` as
/// its window continues the transcript.
///
/// A merge costs O(items) and never re-sorts or re-fetches; a merge, `load_earlier()`, or `fill_gap()` that adds
/// nothing returns the previous `items`, and an item that stays (an entry, the `earlier` marker, a gap whose bounds
/// stay) keeps its place and value. Concurrent calls of `load_earlier()`, or of `fill_gap()` resolving to the same
/// gap start, share one load, so a placeholder that stays visible does not fetch twice.
pub struct ConversationTranscript {
    inner: Arc<Inner>,
}

/// `Number.isSafeInteger`.
fn is_safe_integer(value: f64) -> bool {
    value.is_finite() && value.trunc() == value && value.abs() <= 9_007_199_254_740_991.0
}

fn merge_first_error() -> AbortReason {
    AbortReason::error(PlainError {
        message: "ConversationTranscript: merge a view first".to_owned(),
    })
}

/// An entry ID as a number.
fn number(id: EntryId) -> f64 {
    id.0 as f64
}

/// A finite number of the known range as an entry ID.
fn id_of(value: f64) -> EntryId {
    id_from_number(value as u64)
}

/// A query of the loader: the conversation is the loader's.
fn loader_query(
    min_entry_id: Option<EntryId>,
    max_entry_id: Option<EntryId>,
    order: ScanOrder,
) -> EntryQuery {
    EntryQuery {
        conversation_id: ConversationId(0),
        min_entry_id,
        max_entry_id,
        order: Some(order),
    }
}

impl ConversationTranscript {
    /// Fails with a `RangeError` unless `page_size` is an integer `1` or more.
    pub fn new(
        load: EntryLoader,
        options: Option<ConversationTranscriptOptions>,
    ) -> Result<Self, AbortReason> {
        let page_size = options
            .and_then(|options| options.page_size)
            .unwrap_or(50.0);
        if !is_safe_integer(page_size) || page_size < 1.0 {
            return Err(AbortReason::error(crate::env::line_scan::RangeError {
                message: format!(
                    "Page size must be an integer >= 1, got {}",
                    pi_durable_rs_js::number_to_string(page_size)
                ),
            }));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                load,
                page_size: page_size as usize,
                state: Mutex::new(State {
                    entries: Vec::new(),
                    ids: HashSet::new(),
                    gaps: Vec::new(),
                    started: false,
                    low: f64::NEG_INFINITY,
                    tail: f64::NEG_INFINITY,
                    items: Arc::new(Vec::new()),
                    last: None,
                    view: None,
                    earlier: None,
                    filling: HashMap::new(),
                    loads: 0,
                }),
            }),
        })
    }

    /// The ID the transcript reaches: its newest entry, or the `before` of a later window that was empty. `None`
    /// before the first merge and for an empty transcript.
    pub fn newest(&self) -> Option<EntryId> {
        self.inner.state.lock().newest()
    }

    /// The window that resumes this transcript after a drop: `{ from }` right after `newest`, so a new watch returns
    /// only what was missed when it fits its window, otherwise its newest entries and a gap; `{}` for an empty
    /// transcript; `None` before the first merge. `conversation.watch(context, transcript.resume())`.
    pub fn resume(&self) -> Option<ConversationWindow> {
        let state = self.inner.state.lock();
        if !state.started {
            return None;
        }
        Some(match state.newest() {
            None => ConversationWindow::default(),
            Some(newest) => ConversationWindow {
                from: Some(id_from_number(newest.0 + 1)),
                ..ConversationWindow::default()
            },
        })
    }

    /// Take one value of the view: its window's entries join the transcript.
    pub fn merge(&self, view: &ConversationView) -> TranscriptView {
        let mut state = self.inner.state.lock();
        state.last = Some(view.clone());
        let lo = view.before.map_or(f64::NEG_INFINITY, number);
        // An empty window only says that entries reach its `before`, as of its value: past `newest` that is news (a gap
        // up to it); otherwise it may be an older value, after which entries came, so it tells nothing.
        if !view.entries.is_empty() || !state.started || lo > state.tail {
            let hi = view.entries.last().map_or(lo, |entry| number(entry.id));
            state.cover(lo, hi, &view.entries);
        }
        state.result()
    }

    /// Load the page before the oldest entry held. Without anything earlier, returns the current view. The call
    /// joins or starts the load when it is made, not when its future is first polled.
    pub fn load_earlier(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<TranscriptView, AbortReason>> {
        let loading = {
            let mut state = self.inner.state.lock();
            if state.last.is_none() {
                return futures::future::ready(Err(merge_first_error())).boxed();
            }
            if state.low == f64::NEG_INFINITY {
                return futures::future::ready(Ok(state.result())).boxed();
            }
            if let Some((_, earlier)) = &state.earlier {
                earlier.clone()
            } else {
                let low = state.low;
                state.loads += 1;
                let number = state.loads;
                let inner = self.inner.clone();
                let context = context.clone();
                let loading = async move {
                    let query = loader_query(None, Some(id_of(low)), ScanOrder::Descending);
                    let page = (inner.load)(query, inner.page_size, context).await;
                    let mut state = inner.state.lock();
                    if state
                        .earlier
                        .as_ref()
                        .is_some_and(|(each, _)| *each == number)
                    {
                        state.earlier = None;
                    }
                    let page = page?;
                    let mut items = page.items;
                    items.reverse();
                    // No next page, or an empty one: the transcript starts here.
                    match items.first() {
                        Some(oldest) if page.next.is_some() => {
                            let lo = number_of(oldest.id) - 1.0;
                            state.cover(lo, low, &items);
                        }
                        _ => state.cover(f64::NEG_INFINITY, low, &items),
                    }
                    Ok(state.result())
                }
                .boxed()
                .shared();
                state.earlier = Some((number, loading.clone()));
                loading
            }
        };
        loading.boxed()
    }

    /// Load the next page of `gap`, a gap item of `items`, shrinking it from its start, or removing it once nothing
    /// is missing. A gap that has shrunk since loads the gap it became; one that is no longer there returns the
    /// current view. Like `load_earlier()`, the call joins or starts the load when it is made.
    pub fn fill_gap(
        &self,
        gap: &TranscriptItem,
        context: &Context,
    ) -> BoxFuture<'static, Result<TranscriptView, AbortReason>> {
        let filling = {
            let mut state = self.inner.state.lock();
            // The gap itself, else the one whose missing IDs meet those the stale descriptor's query would ask for.
            let current = match *gap {
                TranscriptItem::Gap { after, up_to } => state
                    .gaps
                    .iter()
                    .find(|each| each.item == Gap { after, up_to })
                    .or_else(|| {
                        state.gaps.iter().find(|each| {
                            number(each.item.after).max(number(after)) + 1.0
                                <= each.last.min(number(up_to) - 1.0)
                        })
                    })
                    .copied(),
                TranscriptItem::Entry { .. } | TranscriptItem::Earlier => None,
            };
            let Some(current) = current else {
                if state.last.is_none() {
                    return futures::future::ready(Err(merge_first_error())).boxed();
                }
                return futures::future::ready(Ok(state.result())).boxed();
            };
            let (after, last) = (current.item.after, current.last);
            // A load from the same start serves this gap, also once a window shrank or widened it: its page is the
            // gap's first either way, and what a widened gap misses past it stays a gap to load next.
            if let Some((_, running)) = state.filling.get(&after) {
                running.clone()
            } else {
                state.loads += 1;
                let number = state.loads;
                let inner = self.inner.clone();
                let context = context.clone();
                let filling = async move {
                    let query = loader_query(
                        Some(id_from_number(after.0 + 1)),
                        Some(id_of(last)),
                        ScanOrder::Ascending,
                    );
                    let page = (inner.load)(query, inner.page_size, context).await;
                    let mut state = inner.state.lock();
                    if state
                        .filling
                        .get(&after)
                        .is_some_and(|(each, _)| *each == number)
                    {
                        state.filling.remove(&after);
                    }
                    let page = page?;
                    // No next page, or an empty one: nothing else is missing.
                    match page.items.last() {
                        Some(newest) if page.next.is_some() => {
                            let hi = number_of(newest.id);
                            state.cover(number_of(after), hi, &page.items);
                        }
                        _ => state.cover(number_of(after), last, &page.items),
                    }
                    Ok(state.result())
                }
                .boxed()
                .shared();
                state.filling.insert(after, (number, filling.clone()));
                filling
            }
        };
        filling.boxed()
    }
}

/// `number()` under a name that does not clash with the load counters.
fn number_of(id: EntryId) -> f64 {
    number(id)
}

impl State {
    fn newest(&self) -> Option<EntryId> {
        (self.tail != f64::NEG_INFINITY).then(|| id_of(self.tail))
    }

    /// Record that every entry with an ID in (`lo`, `hi`] is known, `added` being those entries in ID order: hold the
    /// new ones, shrink the gaps they fill, extend the known range, and open a gap where the range does not continue
    /// it (up to `lo`, a window's `before`, which is an entry the client lacks).
    fn cover<E: Borrow<EntryRecord>>(&mut self, lo: f64, hi: f64, added: &[E]) {
        let fresh: Vec<EntryRecord> = added
            .iter()
            .map(Borrow::borrow)
            .filter(|entry| !self.ids.contains(&entry.id))
            .cloned()
            .collect();
        for entry in &fresh {
            self.ids.insert(entry.id);
        }
        let held_empty = self.entries.is_empty();
        let held_first = self.entries.first().map(|entry| entry.id);
        let held_last = self.entries.last().map(|entry| entry.id);
        let past_held = match (fresh.first(), held_last) {
            (Some(first), Some(last)) => first.id > last,
            (None, _) | (_, None) => true,
        };
        let items: Vec<TranscriptItem> = fresh
            .iter()
            .map(|entry| TranscriptItem::Entry {
                entry: entry.clone(),
            })
            .collect();
        if !fresh.is_empty() {
            if past_held {
                self.entries.extend(fresh);
            } else {
                self.entries = merge_by_id(std::mem::take(&mut self.entries), fresh);
            }
        }
        let mut rebuild = false;
        if !self.started || (held_empty && self.gaps.is_empty() && lo >= self.tail) {
            // The first range, or one after an empty transcript: it is all the client knows. It rebuilds the items only
            // when the `earlier` marker comes or goes; new entries are appended.
            rebuild = !self.started || (lo == f64::NEG_INFINITY) != (self.low == f64::NEG_INFINITY);
            self.started = true;
            self.low = lo;
            self.tail = self.tail.max(hi);
        } else if lo > self.tail {
            // Past the newest known ID: entries up to `lo` are missing. A gap ending at the newest known ID (an empty
            // window's `before`, no entry held after it) widens: one run of missing entries, one gap.
            let up_to = added
                .first()
                .map_or(lo + 1.0, |entry| number(entry.borrow().id));
            match self.gaps.last_mut() {
                Some(trailing) if trailing.last == self.tail => {
                    *trailing = missing(number(trailing.item.after), lo, up_to);
                }
                Some(_) | None => self.gaps.push(missing(self.tail, lo, up_to)),
            }
            self.tail = hi;
            rebuild = true;
        } else if hi < self.low {
            // Below the oldest known ID: entries up to it are missing.
            let up_to = held_first.map_or(self.low + 1.0, number);
            self.gaps.insert(0, missing(hi, self.low, up_to));
            self.low = lo;
            rebuild = true;
        } else {
            if self.subtract(lo, hi) {
                rebuild = true;
            }
            if lo < self.low {
                // A lower start changes the items only at the transcript's start, where the `earlier` marker goes; new
                // entries are merged in below.
                if lo == f64::NEG_INFINITY {
                    rebuild = true;
                }
                self.low = lo;
            }
            if hi > self.tail {
                self.tail = hi;
            }
        }
        // New entries past every held one lie past every gap, or fill one, which changes the gaps: the items grow at
        // their end.
        if rebuild || !past_held {
            self.items = Arc::new(self.build());
        } else if !items.is_empty() {
            let mut all = Vec::with_capacity(self.items.len() + items.len());
            all.extend(self.items.iter().cloned());
            all.extend(items);
            self.items = Arc::new(all);
        }
    }

    /// The first held entry with an ID above `bound`.
    fn first_after(&self, bound: f64) -> Option<EntryId> {
        self.entries
            .iter()
            .find(|entry| number(entry.id) > bound)
            .map(|entry| entry.id)
    }

    /// Remove (`lo`, `hi`] from the gaps; whether any gap's item changed, as when the range is empty none does. A gap
    /// whose item stays may still learn that it misses fewer IDs.
    fn subtract(&mut self, lo: f64, hi: f64) -> bool {
        if hi <= lo {
            return false;
        }
        let mut changed = false;
        let mut gaps = Vec::with_capacity(self.gaps.len());
        for &gap in &self.gaps {
            if hi <= number(gap.item.after) || lo >= gap.last {
                gaps.push(gap);
                continue;
            }
            // What stays missing below the range, shown up to the first entry held past it (right after it without
            // one); and what stays above it.
            let up_to = (lo > number(gap.item.after))
                .then(|| self.first_after(lo).map_or(lo + 1.0, number));
            if up_to == Some(number(gap.item.up_to)) && hi >= gap.last {
                // The range only shows that the IDs after `lo` hold none (a window whose `before` lies in the gap, its
                // first entry the one the gap shows up to): fewer IDs may be missing, the item stays.
                gaps.push(Missing { last: lo, ..gap });
                continue;
            }
            changed = true;
            if let Some(up_to) = up_to {
                gaps.push(missing(number(gap.item.after), lo, up_to));
            }
            if hi < gap.last {
                gaps.push(missing(hi, gap.last, number(gap.item.up_to)));
            }
        }
        self.gaps = gaps;
        changed
    }

    /// Items in ID order: "earlier" until the start is known, then entries with each gap before the entry after it.
    fn build(&self) -> Vec<TranscriptItem> {
        let mut items = Vec::with_capacity(self.entries.len() + self.gaps.len() + 1);
        if self.low != f64::NEG_INFINITY {
            items.push(TranscriptItem::Earlier);
        }
        let mut next = 0;
        for entry in &self.entries {
            while next < self.gaps.len() && self.gaps[next].item.after < entry.id {
                items.push(self.gaps[next].item.item());
                next += 1;
            }
            items.push(TranscriptItem::Entry {
                entry: entry.clone(),
            });
        }
        items.extend(self.gaps[next..].iter().map(|gap| gap.item.item()));
        items
    }

    /// The view with the current items; the previous one when nothing changed.
    fn result(&mut self) -> TranscriptView {
        let last = self.last.as_ref().expect("a view was merged");
        if let Some(previous) = &self.view
            && Arc::ptr_eq(&previous.items, &self.items)
            && previous.docs == last.docs
            && previous.conversation == last.conversation
        {
            return previous.clone();
        }
        let view = TranscriptView {
            conversation: last.conversation.clone(),
            docs: last.docs.clone(),
            items: self.items.clone(),
        };
        self.view = Some(view.clone());
        view
    }
}

/// A gap missing entries at IDs in (`after`, `last`], shown up to `up_to`.
fn missing(after: f64, last: f64, up_to: f64) -> Missing {
    Missing {
        item: Gap {
            after: id_of(after),
            up_to: id_of(up_to),
        },
        last,
    }
}

/// Two ID-ordered entry lists merged in one pass.
fn merge_by_id(left: Vec<EntryRecord>, right: Vec<EntryRecord>) -> Vec<EntryRecord> {
    let mut merged = Vec::with_capacity(left.len() + right.len());
    let mut left = left.into_iter().peekable();
    let mut right = right.into_iter().peekable();
    loop {
        let take_left = match (left.peek(), right.peek()) {
            (Some(l), Some(r)) => l.id < r.id,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        let next = if take_left { left.next() } else { right.next() };
        merged.extend(next);
    }
    merged
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::types::KeyOrder;

    fn entry(id: u64) -> EntryRecord {
        EntryRecord {
            id: EntryId(id),
            conversation_id: ConversationId(1),
            kind: "pi.user".to_owned(),
            model: None,
            data: None,
            head: None,
            edits: None,
            by_task_id: None,
            key_order: KeyOrder::default(),
        }
    }

    /// A loader over the conversation's entries `ids`, counting its calls.
    fn loader(ids: Vec<u64>, calls: Arc<AtomicUsize>) -> EntryLoader {
        Arc::new(move |query: EntryQuery, limit, _context| {
            calls.fetch_add(1, Ordering::SeqCst);
            let mut matching: Vec<EntryRecord> = ids
                .iter()
                .copied()
                .filter(|id| query.min_entry_id.is_none_or(|min| *id >= min.0))
                .filter(|id| query.max_entry_id.is_none_or(|max| *id <= max.0))
                .map(entry)
                .collect();
            if query.order != Some(ScanOrder::Ascending) {
                matching.reverse();
            }
            let next = (matching.len() > limit).then(Cursor::new);
            matching.truncate(limit);
            futures::future::ready(Ok(Page {
                items: matching,
                next,
            }))
            .boxed()
        })
    }

    fn conversation_view(ids: &[u64], before: Option<u64>) -> ConversationView {
        ConversationView {
            conversation: ConversationRecord {
                id: ConversationId(1),
                parent: None,
                owner: None,
            },
            entries: ids.iter().copied().map(|id| Arc::new(entry(id))).collect(),
            before: before.map(EntryId),
            docs: IndexMap::new(),
        }
    }

    /// Items as short labels: `e3`, `gap 3..7`, `earlier`.
    fn labels(view: &TranscriptView) -> Vec<String> {
        view.items
            .iter()
            .map(|item| match item {
                TranscriptItem::Entry { entry } => format!("e{}", entry.id),
                TranscriptItem::Gap { after, up_to } => format!("gap {after}..{up_to}"),
                TranscriptItem::Earlier => "earlier".to_owned(),
            })
            .collect()
    }

    #[test]
    fn rejects_a_page_size_that_is_not_a_positive_integer() {
        let calls = Arc::new(AtomicUsize::new(0));
        let error = ConversationTranscript::new(
            loader(Vec::new(), calls),
            Some(ConversationTranscriptOptions {
                page_size: Some(0.5),
            }),
        )
        .err()
        .unwrap();
        assert_eq!(
            error.to_string(),
            "Page size must be an integer >= 1, got 0.5"
        );
    }

    #[test]
    fn merges_windows_and_opens_a_gap_past_the_newest_entry() {
        let calls = Arc::new(AtomicUsize::new(0));
        let transcript = ConversationTranscript::new(loader(Vec::new(), calls), None).unwrap();
        assert_eq!(transcript.resume(), None);
        let first = transcript.merge(&conversation_view(&[3, 4], Some(2)));
        assert_eq!(labels(&first), vec!["earlier", "e3", "e4"]);
        assert_eq!(transcript.newest(), Some(EntryId(4)));
        // The window continues: entries are appended to the same items.
        let second = transcript.merge(&conversation_view(&[3, 4, 5], Some(2)));
        assert_eq!(labels(&second), vec!["earlier", "e3", "e4", "e5"]);
        // Nothing new returns the previous items.
        let same = transcript.merge(&conversation_view(&[4, 5], Some(3)));
        assert!(Arc::ptr_eq(&same.items, &second.items));
        // A window past the newest entry leaves a gap.
        let later = transcript.merge(&conversation_view(&[9, 10], Some(8)));
        assert_eq!(
            labels(&later),
            vec!["earlier", "e3", "e4", "e5", "gap 5..9", "e9", "e10"]
        );
        assert_eq!(
            transcript.resume(),
            Some(ConversationWindow {
                from: Some(EntryId(11)),
                min: None,
                max: None
            })
        );
    }

    #[tokio::test]
    async fn loads_earlier_pages_and_fills_gaps() {
        let calls = Arc::new(AtomicUsize::new(0));
        let ids: Vec<u64> = (1..=12).collect();
        let transcript = ConversationTranscript::new(
            loader(ids, calls.clone()),
            Some(ConversationTranscriptOptions {
                page_size: Some(2.0),
            }),
        )
        .unwrap();
        let context = BACKGROUND_CONTEXT.clone();
        assert_eq!(
            transcript
                .load_earlier(&context)
                .await
                .unwrap_err()
                .to_string(),
            "ConversationTranscript: merge a view first"
        );
        transcript.merge(&conversation_view(&[5, 6], Some(4)));
        transcript.merge(&conversation_view(&[11, 12], Some(10)));
        // Concurrent loads of the same page share one load.
        let (earlier, again) = futures::join!(
            transcript.load_earlier(&context),
            transcript.load_earlier(&context)
        );
        let earlier = earlier.unwrap();
        assert!(Arc::ptr_eq(&earlier.items, &again.unwrap().items));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            labels(&earlier),
            vec!["earlier", "e3", "e4", "e5", "e6", "gap 6..11", "e11", "e12"]
        );
        let start = transcript.load_earlier(&context).await.unwrap();
        assert_eq!(
            labels(&start),
            vec![
                "e1",
                "e2",
                "e3",
                "e4",
                "e5",
                "e6",
                "gap 6..11",
                "e11",
                "e12"
            ]
        );
        // Nothing earlier: the current view, no load.
        let before = calls.load(Ordering::SeqCst);
        assert!(Arc::ptr_eq(
            &transcript.load_earlier(&context).await.unwrap().items,
            &start.items
        ));
        assert_eq!(calls.load(Ordering::SeqCst), before);

        let gap = TranscriptItem::Gap {
            after: EntryId(6),
            up_to: EntryId(11),
        };
        let filled = transcript.fill_gap(&gap, &context).await.unwrap();
        assert_eq!(
            labels(&filled),
            vec![
                "e1",
                "e2",
                "e3",
                "e4",
                "e5",
                "e6",
                "e7",
                "e8",
                "gap 8..11",
                "e11",
                "e12"
            ]
        );
        // A stale descriptor resolves to the gap it became: `6..11` fills `8..11` with 9 and 10, in one load.
        let before = calls.load(Ordering::SeqCst);
        let filled = transcript.fill_gap(&gap, &context).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), before + 1);
        assert_eq!(
            labels(&filled),
            (1..=12).map(|id| format!("e{id}")).collect::<Vec<_>>()
        );
        // A gap that is gone returns the current view, with no load.
        let before = calls.load(Ordering::SeqCst);
        assert!(Arc::ptr_eq(
            &transcript.fill_gap(&gap, &context).await.unwrap().items,
            &filled.items
        ));
        assert!(Arc::ptr_eq(
            &transcript
                .fill_gap(
                    &TranscriptItem::Gap {
                        after: EntryId(8),
                        up_to: EntryId(11),
                    },
                    &context,
                )
                .await
                .unwrap()
                .items,
            &filled.items
        ));
        assert_eq!(calls.load(Ordering::SeqCst), before);
    }

    #[test]
    fn an_empty_window_after_the_newest_entry_extends_the_known_range() {
        let calls = Arc::new(AtomicUsize::new(0));
        let transcript = ConversationTranscript::new(loader(Vec::new(), calls), None).unwrap();
        let empty = transcript.merge(&conversation_view(&[], None));
        assert_eq!(labels(&empty), Vec::<String>::new());
        assert_eq!(transcript.newest(), None);
        assert_eq!(transcript.resume(), Some(ConversationWindow::default()));
        let later = transcript.merge(&conversation_view(&[], Some(7)));
        assert_eq!(labels(&later), vec!["earlier"]);
        assert_eq!(transcript.newest(), Some(EntryId(7)));
    }
}
