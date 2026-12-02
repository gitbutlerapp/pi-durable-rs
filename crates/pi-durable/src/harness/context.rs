//! Port of packages/durable/src/harness/context.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `freezeJson()` is not ported: Rust values cannot be mutated through a shared range, and the returned view is its
//!   own copy.
//! - A range's baseline is compared with the leading system message by value (`leadWithSystem()` compares identity):
//!   the baseline is a copy of the message the range contributes.
//! - Session reads take `&SessionImpl`; the Session line job holds the Session through its own `Arc`.
//! - `readContext` is a plain function that puts its capture on the Session line at the call and returns the rest as
//!   a future, so it takes the off-line `storage` as an `Arc`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chord::context::Context;
use chord::watch::PlainError;
use futures::FutureExt;
use futures::future::BoxFuture;
use pi_ai::types::{
    AssistantContent, Message, StopReason, TextContent, TextOrImageContent, ToolCall,
    ToolResultMessage, ToolResultRole,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::entries::SYSTEM_ENTRY;
use crate::harness::types::ContextView;
use crate::ids::id_from_number;
use crate::types::{
    ContextEdit, ContextEditAction, ConversationId, Cursor, EntryId, EntryQuery, EntryRecord,
    Storage,
};

const SCAN_PAGE_SIZE: usize = 256;
const MISSING_RESULT_TEXT: &str =
    "Tool result unavailable: history ends before this call completed.";

/// Stop reasons whose assistant messages never enter model context.
fn excluded_stop_reason(reason: StopReason) -> bool {
    matches!(
        reason,
        StopReason::Aborted | StopReason::Error | StopReason::Deferred
    )
}

/// Head marker and newest visible entry that fix one committed context range. `head`, when present, is a head marker:
/// its `head` is set.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextBounds {
    pub head: Option<EntryRecord>,
    pub tail: EntryId,
}

impl ContextBounds {
    /// `head.id`, upstream's `bounds.head?.id`.
    fn head_id(&self) -> Option<EntryId> {
        self.head.as_ref().map(|head| head.id)
    }
}

/// The `head` of a head marker.
fn marker_head(marker: &EntryRecord) -> EntryId {
    marker.head.expect("a head marker has a head")
}

/// On the Session line: capture the bounds of the current context, or of the context cut off at the visible entry
/// `at`; `None` when the conversation has no entries. The newest entry and head marker are known from the Session's
/// commits, so the current bounds usually cost no Storage read. Entries at or below the tail are immutable, so
/// `derive_context()` can then scan them off the line. `visible`: `at` is known to be visible, as an entry of a range
/// of the conversation is.
pub async fn capture_context_bounds(
    session: &crate::session::session::SessionImpl,
    storage: &dyn Storage,
    conversation_id: ConversationId,
    context: &Context,
    at: Option<EntryId>,
    visible: bool,
) -> Result<Option<ContextBounds>, AbortReason> {
    let tail = match at {
        None => match session.latest_entry_id(conversation_id, context).await? {
            None => return Ok(None),
            Some(tail) => tail,
        },
        Some(at) => {
            if !visible
                && storage
                    .entry_in(conversation_id, at, context)
                    .await?
                    .is_none()
            {
                return Err(AbortReason::error(PlainError {
                    message: format!(
                        "Entry {at} is not visible from conversation {conversation_id}"
                    ),
                }));
            }
            at
        }
    };
    let head = session
        .latest_head_marker(conversation_id, Some(tail), context)
        .await?
        .map(|marker| (*marker).clone());
    Ok(Some(ContextBounds { head, tail }))
}

/// A baseline's system message, `Unknown` while a later entry may be one, or `None` when the range cannot have one.
#[derive(Debug, Clone, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "values are passed by value as upstream passes objects"
)]
pub enum Baseline {
    Message(Message),
    None,
    Unknown,
}

/// One context read: the visible entries it scanned, from the head marker's head, or transcript start, through
/// `bounds.tail`, oldest first, and the view derived from them. Entries at or below the tail never change, so a later
/// read with the same head marker extends both.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextRange {
    pub bounds: ContextBounds,
    pub entries: Vec<EntryRecord>,
    pub view: ContextView,
    /// Targets of the edits in `entries`.
    pub edited: HashSet<EntryId>,
    /// `view.messages` from the contributed messages before the last assistant message. Tool results are ordered
    /// within the messages up to the next assistant message, so later entries cannot change these.
    pub settled: Vec<Message>,
    /// Contributed messages from the last assistant message on, before tool result ordering.
    pub open: Vec<Message>,
    /// The baseline's system message; see `find_baseline()`.
    pub baseline: Baseline,
    /// Whether the range reached the conversation's newest entry when it was read, so the entries of later commits
    /// extend it (`advance_range()`); a range cut off at an earlier entry is not.
    pub current: bool,
}

/// `read_context()` that reuses `previous`, an earlier range of the same conversation: with the same head marker, only
/// entries after its tail are scanned. Returns the view and the range to pass to the next read. A caller that keeps
/// the range for `advance_range()` checks `current` again where it installs it: a commit can be published between
/// this function's return and the caller's continuation.
pub async fn read_context_from(
    session: &crate::session::session::SessionImpl,
    storage: &dyn Storage,
    conversation_id: ConversationId,
    context: &Context,
    at: Option<EntryId>,
    previous: Option<&ContextRange>,
) -> Result<(ContextView, Option<ContextRange>), AbortReason> {
    let visible = match (at, previous) {
        (Some(at), Some(previous)) => range_entry(previous, at).is_some(),
        _ => false,
    };
    let bounds = capture_on_line(session, conversation_id, context, at, visible).await?;
    let Some(bounds) = bounds else {
        return Ok((empty_view(), None));
    };
    let current = at.is_none();
    let mut range = match previous {
        Some(previous) if previous.bounds.head_id() == bounds.head_id() => {
            if bounds.tail == previous.bounds.tail {
                previous.clone()
            } else if bounds.tail < previous.bounds.tail {
                let entries = previous
                    .entries
                    .iter()
                    .filter(|entry| entry.id <= bounds.tail)
                    .cloned()
                    .collect();
                derive_range(bounds, entries, false)
            } else {
                let min_entry_id = id_from_number::<EntryId>(previous.bounds.tail.0 + 1);
                let added = scan_range(
                    storage,
                    conversation_id,
                    Some(min_entry_id),
                    bounds.tail,
                    context,
                )
                .await?;
                extend_range(previous, bounds, added, current)
            }
        }
        _ => {
            let (min, max) = range_query(&bounds);
            let entries = scan_range(storage, conversation_id, min, max, context).await?;
            derive_range(bounds, entries, current)
        }
    };
    // Entries committed while the scan ran off the line are not in the range: it is current only if none was.
    if range.current
        && session.known_latest_entry_id(conversation_id) != Some(Some(range.bounds.tail))
    {
        range.current = false;
    }
    Ok((range.view.clone(), Some(range)))
}

/// `capture_context_bounds()` as a job on the Session line, registered there at the call.
fn capture_on_line(
    session: &crate::session::session::SessionImpl,
    conversation_id: ConversationId,
    context: &Context,
    at: Option<EntryId>,
    visible: bool,
) -> BoxFuture<'static, Result<Option<ContextBounds>, AbortReason>> {
    let owned = session.arc();
    let context = context.clone();
    session.read_on_line(move |line| {
        async move {
            capture_context_bounds(&owned, &*line, conversation_id, &context, at, visible).await
        }
        .boxed()
    })
}

/// Committed context of one conversation: bounds captured on the Session line, entries derived off it. The capture
/// takes its place on the line at the call, as upstream's `readOnLine` does before the function's first `await`.
pub fn read_context(
    session: &crate::session::session::SessionImpl,
    storage: Arc<dyn Storage>,
    conversation_id: ConversationId,
    context: &Context,
    at: Option<EntryId>,
) -> BoxFuture<'static, Result<ContextView, AbortReason>> {
    let capture = capture_on_line(session, conversation_id, context, at, false);
    let context = context.clone();
    async move {
        let bounds = capture.await?;
        derive_context(&*storage, conversation_id, bounds.as_ref(), &context).await
    }
    .boxed()
}

/// Derive the active transcript and model context of one conversation within captured bounds.
///
/// H = newest visible head marker; the range runs from `H.head` (or transcript start) through the tail. Per target,
/// the newest edit in the range wins. Context entries are H followed by the range's non-head entries.
pub async fn derive_context(
    storage: &dyn Storage,
    conversation_id: ConversationId,
    bounds: Option<&ContextBounds>,
    context: &Context,
) -> Result<ContextView, AbortReason> {
    let Some(bounds) = bounds else {
        return Ok(empty_view());
    };
    let (min, max) = range_query(bounds);
    let entries = scan_range(storage, conversation_id, min, max, context).await?;
    Ok(derive_range(bounds.clone(), entries, false).view)
}

fn empty_view() -> ContextView {
    ContextView {
        head: None,
        entries: Vec::new(),
        contributions: Vec::new(),
        messages: Vec::new(),
    }
}

/// Entry `id` of `range`, by binary search: a range holds its entries in ID order, every one visible from its
/// conversation.
pub fn range_entry(range: &ContextRange, id: EntryId) -> Option<&EntryRecord> {
    range
        .entries
        .binary_search_by(|entry| entry.id.cmp(&id))
        .ok()
        .map(|index| &range.entries[index])
}

/// `range` with the entries one commit appended to its conversation, in ID order, without reading Storage: the
/// conversation's own new entries are its newest, and a new head marker's head never lies before the range's start.
/// A range that is not `current` stays as it is; the next read extends it from Storage. `None` drops the range.
pub fn advance_range(range: &ContextRange, appended: &[EntryRecord]) -> Option<ContextRange> {
    let Some(last) = appended.last() else {
        return Some(range.clone());
    };
    if !range.current {
        return Some(range.clone());
    }
    let mut head = range.bounds.head.as_ref();
    for entry in appended {
        if entry.head.is_some() {
            head = Some(entry);
        }
    }
    let bounds = ContextBounds {
        head: head.cloned(),
        tail: last.id,
    };
    if bounds.head_id() == range.bounds.head_id() {
        return Some(extend_range(range, bounds, appended.to_vec(), true));
    }
    let start = marker_head(head.expect("a different head marker is present"));
    // Heads only move forward: compaction keeps a later entry, a reset starts at itself, an older head is stale.
    if let Some(previous) = &range.bounds.head
        && start < marker_head(previous)
    {
        return None;
    }
    let entries = range
        .entries
        .iter()
        .chain(appended)
        .filter(|entry| entry.id >= start)
        .cloned()
        .collect();
    Some(derive_range(bounds, entries, true))
}

/// Derive the context view from the entries scanned within `bounds`.
fn derive_range(bounds: ContextBounds, entries: Vec<EntryRecord>, current: bool) -> ContextRange {
    let mut edits: HashMap<EntryId, &ContextEdit> = HashMap::new();
    // Edits of every entry in the range count, including older head markers that `select_active()` drops.
    for entry in &entries {
        for edit in entry.edits.iter().flatten() {
            edits.insert(edit.target, edit);
        }
    }
    let active = select_active(bounds.head.as_ref(), &entries);
    let contributions: Vec<Vec<Message>> = active
        .iter()
        .map(|entry| contribute(entry, edits.get(&entry.id).copied()))
        .collect();
    let edited: HashSet<EntryId> = edits.keys().copied().collect();
    let (settled, open) = settle(
        Vec::new(),
        contributions.iter().flatten().cloned().collect(),
    );
    let baseline = find_baseline(bounds.head.as_ref(), &active);
    let mut messages = settled.clone();
    messages.extend(order_tool_results(&open));
    let messages = lead_with_system(messages, &baseline);
    let view = ContextView {
        head: bounds.head.clone(),
        entries: active,
        contributions,
        messages,
    };
    ContextRange {
        bounds,
        entries,
        view,
        edited,
        settled,
        open,
        baseline,
        current,
    }
}

/// `previous` extended by the entries `added` after its tail under the same head marker: only their contributions
/// and the open messages are derived. An added edit can change an earlier entry, so it derives the whole range again.
fn extend_range(
    previous: &ContextRange,
    bounds: ContextBounds,
    added: Vec<EntryRecord>,
    current: bool,
) -> ContextRange {
    let rederive = added.iter().any(|entry| {
        entry.edits.is_some() || entry.head.is_some() || previous.edited.contains(&entry.id)
    });
    let mut entries = previous.entries.clone();
    entries.extend(added.iter().cloned());
    if rederive {
        return derive_range(bounds, entries, current);
    }
    let contributions: Vec<Vec<Message>> =
        added.iter().map(|entry| contribute(entry, None)).collect();
    let mut open = previous.open.clone();
    open.extend(contributions.iter().flatten().cloned());
    let (settled, open) = settle(previous.settled.clone(), open);
    let baseline = match &previous.baseline {
        Baseline::Unknown => find_baseline(bounds.head.as_ref(), &added),
        known => known.clone(),
    };
    let mut view_entries = previous.view.entries.clone();
    view_entries.extend(added);
    let mut view_contributions = previous.view.contributions.clone();
    view_contributions.extend(contributions);
    let mut messages = settled.clone();
    messages.extend(order_tool_results(&open));
    let view = ContextView {
        head: bounds.head.clone(),
        entries: view_entries,
        contributions: view_contributions,
        messages: lead_with_system(messages, &baseline),
    };
    ContextRange {
        bounds,
        entries,
        view,
        edited: previous.edited.clone(),
        settled,
        open,
        baseline,
        current,
    }
}

/// The baseline among `entries`, oldest first: the system message of the first `pi.system` entry after the head
/// marker, or of the transcript without one, when generation wrote it with every section and tool in effect. After a
/// head marker it always does, and omits the retained `pi.system` entries. Without one it does when it saw no system
/// message before, which holds unless an earlier entry carries one, even if an edit omits it later. An edit that
/// targets the baseline contributes other messages, or none, so none leads; a later entry does not take its place.
fn find_baseline(head: Option<&EntryRecord>, entries: &[EntryRecord]) -> Baseline {
    for entry in entries {
        if let Some(head) = head
            && entry.id <= head.id
        {
            continue;
        }
        if SYSTEM_ENTRY.is(Some(entry)) {
            return entry
                .model
                .iter()
                .flatten()
                .find(|message| matches!(message, Message::System(_)))
                .map_or(Baseline::None, |message| Baseline::Message(message.clone()));
        }
        if head.is_none() && carries_system_message(entry) {
            return Baseline::None;
        }
    }
    Baseline::Unknown
}

/// Whether an entry's own messages, or the replacement messages of its edits, include a system message.
fn carries_system_message(entry: &EntryRecord) -> bool {
    let is_system = |message: &Message| matches!(message, Message::System(_));
    entry.model.iter().flatten().any(is_system)
        || entry.edits.iter().flatten().any(|edit| match &edit.action {
            ContextEditAction::Replace { messages } => messages.iter().any(is_system),
            ContextEditAction::Omit => false,
        })
}

/// Move the first system message to the front when only user messages precede it, or when it is the baseline's. A
/// run's input is committed before generation renders the system prompt, so a transcript starts with the input
/// followed by the baseline, and the range after a compaction with the kept history, assistant messages included.
/// Providers treat only a leading system message as the initial prompt and tool set; without it, a later tool change
/// rewrites the request's tool list and invalidates the whole prompt cache. Only the first system message moves, so
/// replaying system messages in order gives the same sections and tools. Any other system message, before an
/// assistant message, stays where it was committed: moving it would change what it means to the model.
fn lead_with_system(mut messages: Vec<Message>, baseline: &Baseline) -> Vec<Message> {
    let Some(index) = messages
        .iter()
        .position(|message| matches!(message, Message::System(_)))
    else {
        return messages;
    };
    if index == 0 {
        return messages;
    }
    let is_baseline =
        matches!(baseline, Baseline::Message(baseline) if *baseline == messages[index]);
    if !is_baseline
        && messages[..index]
            .iter()
            .any(|message| !matches!(message, Message::User(_)))
    {
        return messages;
    }
    let system = messages.remove(index);
    messages.insert(0, system);
    messages
}

/// One active entry's model messages after its edit and excluded stop reasons, before tool result ordering.
fn contribute(entry: &EntryRecord, edit: Option<&ContextEdit>) -> Vec<Message> {
    let contributed: &[Message] = match edit.map(|edit| &edit.action) {
        Some(ContextEditAction::Omit) => return Vec::new(),
        Some(ContextEditAction::Replace { messages }) => messages,
        None => entry.model.as_deref().unwrap_or(&[]),
    };
    contributed
        .iter()
        .filter(|message| match message {
            Message::Assistant(assistant) => !excluded_stop_reason(assistant.stop_reason),
            _ => true,
        })
        .cloned()
        .collect()
}

/// Move the ordered messages before the last assistant message of `open` to `settled`. `order_tool_results()` of a
/// sequence equals the concatenation over its parts when each later part starts with an assistant message.
fn settle(mut settled: Vec<Message>, mut open: Vec<Message>) -> (Vec<Message>, Vec<Message>) {
    let last = open
        .iter()
        .rposition(|message| matches!(message, Message::Assistant(_)));
    match last {
        Some(last) if last > 0 => {
            let rest = open.split_off(last);
            settled.extend(order_tool_results(&open));
            (settled, rest)
        }
        _ => (settled, open),
    }
}

/// The visible range of `bounds`: from the head marker's head, or transcript start, through the tail, as
/// `(minEntryId, maxEntryId)`.
fn range_query(bounds: &ContextBounds) -> (Option<EntryId>, EntryId) {
    (bounds.head.as_ref().map(marker_head), bounds.tail)
}

/// Visible entries within the range, oldest first.
async fn scan_range(
    storage: &dyn Storage,
    conversation_id: ConversationId,
    min_entry_id: Option<EntryId>,
    max_entry_id: EntryId,
    context: &Context,
) -> Result<Vec<EntryRecord>, AbortReason> {
    let query = EntryQuery {
        min_entry_id,
        max_entry_id: Some(max_entry_id),
        ..EntryQuery::new(conversation_id)
    };
    let mut entries = Vec::new();
    let mut cursor: Option<Cursor> = None;
    loop {
        let page = storage
            .scan_entries(&query, SCAN_PAGE_SIZE, cursor.as_ref(), context)
            .await?;
        entries.extend(page.items);
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    entries.reverse();
    Ok(entries)
}

/// The head marker followed by the range's non-head entries, or the whole range without a marker.
fn select_active(head: Option<&EntryRecord>, range: &[EntryRecord]) -> Vec<EntryRecord> {
    match head {
        None => range.to_vec(),
        Some(head) => std::iter::once(head.clone())
            .chain(range.iter().filter(|entry| entry.head.is_none()).cloned())
            .collect(),
    }
}

/// Place each assistant's tool results directly after it in call order. Results are taken from the messages before
/// the next assistant; a missing result is synthesized and unmatched results are dropped.
pub fn order_tool_results(messages: &[Message]) -> Vec<Message> {
    let mut ordered = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        if matches!(message, Message::ToolResult(_)) {
            continue;
        }
        ordered.push(message.clone());
        let Message::Assistant(assistant) = message else {
            continue;
        };
        let calls: Vec<&ToolCall> = assistant
            .content
            .iter()
            .filter_map(|content| match content {
                AssistantContent::ToolCall(call) => Some(call),
                _ => None,
            })
            .collect();
        if calls.is_empty() {
            continue;
        }
        let mut results: HashMap<&str, usize> = HashMap::new();
        for (next, candidate) in messages.iter().enumerate().skip(index + 1) {
            match candidate {
                Message::Assistant(_) => break,
                Message::ToolResult(result) => {
                    results.entry(result.tool_call_id.as_str()).or_insert(next);
                }
                _ => {}
            }
        }
        for call in calls {
            match results.get(call.id.as_str()) {
                Some(&result) => ordered.push(messages[result].clone()),
                None => ordered.push(missing_result(call, assistant.timestamp)),
            }
        }
    }
    ordered
}

fn missing_result(call: &ToolCall, timestamp: f64) -> Message {
    Message::ToolResult(ToolResultMessage {
        role: ToolResultRole::ToolResult,
        tool_call_id: call.id.clone(),
        tool_name: call.name.clone(),
        content: vec![TextOrImageContent::Text(TextContent::new(
            MISSING_RESULT_TEXT,
        ))],
        details: Some(json!({ "reason": "missing_result" })),
        usage: None,
        nested_calls: None,
        is_error: true,
        duration_ms: None,
        timestamp,
        json: Default::default(),
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use chord::context::BACKGROUND_CONTEXT;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::session::session::{CommitWithFn, SessionImpl, create_session};
    use crate::session::transaction::Transaction;
    use crate::storage::memory::MemoryStorage;
    use crate::types::{DraftHead, EntryDraft, ROOT_CONVERSATION_ID};

    pub(crate) fn context() -> Context {
        BACKGROUND_CONTEXT.clone()
    }

    pub(crate) fn message(value: serde_json::Value) -> Message {
        serde_json::from_value(value).expect("a message")
    }

    pub(crate) fn user(text: &str) -> Message {
        message(json!({ "role": "user", "content": text, "timestamp": 1 }))
    }

    pub(crate) fn system(sections: serde_json::Value) -> Message {
        message(json!({ "role": "system", "content": "", "sections": sections, "timestamp": 1 }))
    }

    pub(crate) fn assistant(calls: &[&str], stop_reason: &str) -> Message {
        let content: Vec<serde_json::Value> = calls
            .iter()
            .map(|id| json!({ "type": "toolCall", "id": id, "name": "echo", "arguments": {} }))
            .collect();
        message(json!({
            "role": "assistant",
            "content": content,
            "api": "test",
            "provider": "test",
            "model": "m",
            "usage": {
                "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 }
            },
            "stopReason": stop_reason,
            "timestamp": 7
        }))
    }

    pub(crate) fn result(call: &str) -> Message {
        message(json!({
            "role": "toolResult",
            "toolCallId": call,
            "toolName": "echo",
            "content": [{ "type": "text", "text": call }],
            "isError": false,
            "timestamp": 8
        }))
    }

    /// A commit callback over the concrete transaction, with the closure's lifetimes inferred.
    pub(crate) fn change<T, F>(f: F) -> CommitWithFn<'static, T>
    where
        F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>>
            + Send
            + 'static,
    {
        Box::new(f)
    }

    /// A Session over a fresh `MemoryStorage` with the root conversation.
    pub(crate) async fn session_with_root() -> (Arc<MemoryStorage>, Arc<SessionImpl>) {
        let memory = Arc::new(MemoryStorage::new());
        let session = create_session(memory.clone(), None);
        session
            .commit_with(
                change(|tx| {
                    async move {
                        tx.create_root_conversation().await?;
                        Ok(())
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        (memory, session)
    }

    /// Append `drafts` to the root conversation in one commit.
    pub(crate) async fn append(session: &SessionImpl, drafts: Vec<EntryDraft>) -> Vec<EntryRecord> {
        session
            .commit_with(
                change(move |tx| {
                    async move {
                        let mut entries = Vec::new();
                        for draft in drafts {
                            entries.push(tx.append_entry(ROOT_CONVERSATION_ID, draft).await?);
                        }
                        Ok(entries)
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap()
    }

    pub(crate) fn draft(kind: &str, model: Vec<Message>) -> EntryDraft {
        EntryDraft {
            model: Some(model),
            ..EntryDraft::new(kind)
        }
    }

    fn roles(messages: &[Message]) -> Vec<String> {
        messages
            .iter()
            .map(|message| match message {
                Message::System(_) => "system".to_owned(),
                Message::User(_) => "user".to_owned(),
                Message::Assistant(_) => "assistant".to_owned(),
                Message::ToolResult(result) => format!("result:{}", result.tool_call_id),
            })
            .collect()
    }

    #[test]
    fn orders_tool_results_after_their_assistant_in_call_order() {
        let messages = vec![
            user("go"),
            assistant(&["a", "b", "c"], "toolUse"),
            result("b"),
            result("x"),
            result("a"),
            assistant(&[], "stop"),
            result("c"),
        ];
        let ordered = order_tool_results(&messages);
        assert_eq!(
            roles(&ordered),
            vec![
                "user",
                "assistant",
                "result:a",
                "result:b",
                "result:c",
                "assistant"
            ]
        );
        // `c` came after the next assistant: it is synthesized as missing.
        let Message::ToolResult(missing) = &ordered[4] else {
            panic!("a tool result");
        };
        assert!(missing.is_error);
        assert_eq!(missing.timestamp, 7.0);
        assert_eq!(missing.details, Some(json!({ "reason": "missing_result" })));
        assert_eq!(
            serde_json::to_value(&missing.content).unwrap(),
            json!([{ "type": "text", "text": MISSING_RESULT_TEXT }])
        );
    }

    #[tokio::test]
    async fn derives_context_from_the_newest_head_marker_with_edits_and_exclusions() {
        let (memory, session) = session_with_root().await;
        let first = append(
            &session,
            vec![
                draft("pi.user", vec![user("one")]),
                draft("pi.assistant", vec![assistant(&[], "error")]),
                draft("pi.user", vec![user("two")]),
            ],
        )
        .await;
        let kept = first[2].id;
        let marker = append(
            &session,
            vec![EntryDraft {
                head: Some(DraftHead::Entry(kept)),
                ..draft("pi.compaction", vec![user("summary")])
            }],
        )
        .await;
        let later = append(&session, vec![draft("pi.user", vec![user("three")])]).await;
        append(
            &session,
            vec![EntryDraft {
                edits: Some(vec![ContextEdit {
                    target: later[0].id,
                    action: ContextEditAction::Replace {
                        messages: vec![user("three, edited")],
                    },
                }]),
                ..EntryDraft::new("pi.edit")
            }],
        )
        .await;
        let view = read_context(
            &session,
            memory.clone(),
            ROOT_CONVERSATION_ID,
            &context(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(view.head.as_ref().map(|head| head.id), Some(marker[0].id));
        let ids: Vec<EntryId> = view.entries.iter().map(|entry| entry.id).collect();
        assert_eq!(ids[0], marker[0].id);
        assert_eq!(ids[1], kept);
        assert_eq!(
            view.messages,
            vec![user("summary"), user("two"), user("three, edited")]
        );
        assert_eq!(view.contributions.last().unwrap(), &Vec::<Message>::new());

        // Cut off before the marker: the whole transcript, with the error answer excluded.
        let cut = read_context(
            &session,
            memory.clone(),
            ROOT_CONVERSATION_ID,
            &context(),
            Some(kept),
        )
        .await
        .unwrap();
        assert_eq!(cut.head, None);
        assert_eq!(cut.messages, vec![user("one"), user("two")]);
        assert_eq!(cut.contributions[1], Vec::<Message>::new());

        let missing = read_context(
            &session,
            memory.clone(),
            ROOT_CONVERSATION_ID,
            &context(),
            Some(EntryId(9999)),
        )
        .await
        .unwrap_err();
        assert_eq!(
            missing.to_string(),
            "Entry 9999 is not visible from conversation 1"
        );
    }

    #[tokio::test]
    async fn a_read_from_a_previous_range_extends_it_and_advances_with_commits() {
        let (memory, session) = session_with_root().await;
        append(
            &session,
            vec![
                draft("pi.user", vec![user("go")]),
                draft("pi.system", vec![system(json!({ "a": "A" }))]),
                draft("pi.assistant", vec![assistant(&["c1"], "toolUse")]),
            ],
        )
        .await;
        let (view, range) = read_context_from(
            &session,
            &*memory,
            ROOT_CONVERSATION_ID,
            &context(),
            None,
            None,
        )
        .await
        .unwrap();
        let range = range.unwrap();
        assert!(range.current);
        // The baseline system message leads, ahead of the input committed before it.
        assert_eq!(
            roles(&view.messages),
            vec!["system", "user", "assistant", "result:c1"]
        );
        assert!(matches!(range.baseline, Baseline::Message(_)));

        let appended = append(&session, vec![draft("pi.tool-result", vec![result("c1")])]).await;
        let advanced = advance_range(&range, &appended).unwrap();
        let (again, reread) = read_context_from(
            &session,
            &*memory,
            ROOT_CONVERSATION_ID,
            &context(),
            None,
            Some(&range),
        )
        .await
        .unwrap();
        let reread = reread.unwrap();
        assert_eq!(advanced.view, reread.view);
        assert_eq!(again, reread.view);
        let Message::ToolResult(found) = &again.messages[3] else {
            panic!("a tool result");
        };
        assert!(!found.is_error);
        assert_eq!(range_entry(&reread, appended[0].id), Some(&appended[0]));

        // An earlier cut of the same range derives from the entries it holds.
        let tail = range.bounds.tail;
        let (cut, cut_range) = read_context_from(
            &session,
            &*memory,
            ROOT_CONVERSATION_ID,
            &context(),
            Some(tail),
            Some(&reread),
        )
        .await
        .unwrap();
        assert_eq!(cut, range.view);
        assert!(!cut_range.unwrap().current);

        // A reset moves the head forward; an older head drops the range.
        let reset = append(
            &session,
            vec![EntryDraft {
                head: Some(DraftHead::SelfEntry),
                ..draft("pi.reset", vec![user("fresh")])
            }],
        )
        .await;
        let after_reset = advance_range(&reread, &reset).unwrap();
        assert_eq!(after_reset.view.messages, vec![user("fresh")]);
        let stale = EntryRecord {
            head: Some(EntryId(1)),
            ..reset[0].clone()
        };
        let stale = EntryRecord {
            id: EntryId(reset[0].id.0 + 1),
            ..stale
        };
        assert_eq!(advance_range(&after_reset, &[stale]), None);
    }

    #[test]
    fn a_system_message_after_an_assistant_stays_in_place() {
        let messages = vec![
            user("a"),
            assistant(&[], "stop"),
            system(json!({ "x": "X" })),
        ];
        let kept = lead_with_system(messages.clone(), &Baseline::None);
        assert_eq!(kept, messages);
        let moved = lead_with_system(messages.clone(), &Baseline::Message(messages[2].clone()));
        assert_eq!(roles(&moved), vec!["system", "user", "assistant"]);
    }
}
