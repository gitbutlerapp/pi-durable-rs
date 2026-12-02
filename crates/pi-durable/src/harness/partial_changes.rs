//! Port of packages/durable/src/harness/partial-changes.ts at upstream 0b251093e.
//!
//! What a streamed answer changed in its partial message between two partial commits, so a commit costs the new text.
//!
//! Deviations from upstream:
//! - `commit()` takes the draft of `pi.live.generation` as a Chord [`Draft`] and returns the draft's `TypeError` as a
//!   failure, where upstream's Proxy draft throws.
//! - `commit()` assigns the message as JSON whose text and thinking strings share the message's `SharedText` buffers
//!   (`message_json`), where upstream assigns the message object: converting it through `serde_json` copied every
//!   text on every commit.

use std::sync::Arc;

use chord::delta::{Draft, Json, Seg, append_text};
use indexmap::IndexMap;
use pi_ai::types::{AssistantContent, AssistantMessage, AssistantMessageEvent, ToolCallArguments};
use pi_ai::utils::streaming_json::{JsonChange, JsonPathSegment, StreamingJsonParser};
use pi_js::{AbortReason, SharedText};

use crate::harness::json::{AssignPlan, assign_json};

/// A partial message as `pi.live.generation.message` holds it.
pub type PartialMessage = AssistantMessage;

/// One tracked tool call of a `PartialCommit`: its argument changes since the last commit, in order, and its snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialToolCall {
    pub changes: Vec<JsonChange>,
    pub snapshot: ToolCallArguments,
}

/// What one partial commit writes besides the partial message itself; from `PartialChanges.take()`.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialCommit {
    /// The plan `assignJson()` writes the message with: text appends, and the arguments it leaves to `changes`.
    pub plan: AssignPlan,
    /// Each tracked tool call by content index.
    pub tool_calls: IndexMap<usize, PartialToolCall>,
}

/// Which string of a text or thinking block the pending text extends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextField {
    Text,
    Thinking,
}

impl TextField {
    fn name(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Thinking => "thinking",
        }
    }
}

/// Text appended to one block since the last commit.
#[derive(Debug)]
struct PendingText {
    field: TextField,
    text: String,
}

/// What a tracked tool call changed since the last commit, and whether any commit took its changes yet.
#[derive(Debug)]
struct ToolCallState {
    parser: StreamingJsonParser,
    changes: Vec<JsonChange>,
    committed: bool,
}

/// Collects, from a response's events, what changed in its partial message since the last commit, so the commit
/// appends new text instead of reassigning growing strings. Reassigning makes Chord compare the old and new string,
/// which costs O(length) per commit.
///
/// - Text and thinking: the `text_delta` and `thinking_delta` events. The commit appends them where the committed
///   string plus the deltas has the new string's length, and compares otherwise. A block's `*_end` event drops them,
///   because providers may replace the text when a block ends.
/// - Tool-call arguments: a `StreamingJsonParser` per call, fed with the raw argument text of each `toolcall_delta`,
///   reports what each piece changed. The commit applies those changes to the committed arguments in order and leaves
///   the arguments out of the message assignment, so the committed arguments are exactly the parsed text so far.
///   `toolcall_end` ends the tracking; the call's last commit assigns its final arguments.
#[derive(Default)]
pub struct PartialChanges {
    text: IndexMap<usize, PendingText>,
    tool_calls: IndexMap<usize, ToolCallState>,
}

impl PartialChanges {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record what `event` changed.
    pub fn observe(&mut self, event: &AssistantMessageEvent) {
        match event {
            AssistantMessageEvent::TextDelta {
                content_index,
                delta,
                ..
            } => self.pend(*content_index, TextField::Text, delta),
            AssistantMessageEvent::ThinkingDelta {
                content_index,
                delta,
                ..
            } => self.pend(*content_index, TextField::Thinking, delta),
            AssistantMessageEvent::ToolcallStart { content_index, .. } => {
                self.tool_calls.insert(
                    *content_index,
                    ToolCallState {
                        parser: StreamingJsonParser::new(),
                        changes: Vec::new(),
                        committed: false,
                    },
                );
            }
            AssistantMessageEvent::ToolcallDelta {
                content_index,
                delta,
                ..
            } => {
                let Some(call) = self.tool_calls.get_mut(content_index) else {
                    return;
                };
                let mut drop_call = false;
                for change in call.parser.append(delta) {
                    // Arguments are an object: any other root shows as no arguments, so the snapshot is committed
                    // instead.
                    let root_object = match change {
                        JsonChange::Set { path, value } if path.is_empty() => value.is_object(),
                        JsonChange::Append { path, .. } if path.is_empty() => false,
                        _ => true,
                    };
                    if !root_object {
                        drop_call = true;
                        break;
                    }
                    call.changes.push(change.clone());
                }
                if drop_call {
                    self.tool_calls.shift_remove(content_index);
                }
            }
            AssistantMessageEvent::TextEnd { content_index, .. }
            | AssistantMessageEvent::ThinkingEnd { content_index, .. } => {
                self.text.shift_remove(content_index);
            }
            AssistantMessageEvent::ToolcallEnd { content_index, .. } => {
                self.tool_calls.shift_remove(content_index);
            }
            _ => {}
        }
    }

    fn pend(&mut self, index: usize, field: TextField, delta: &str) {
        match self.text.get_mut(&index) {
            Some(pending) if pending.field == field => pending.text.push_str(delta),
            _ => {
                self.text.insert(
                    index,
                    PendingText {
                        field,
                        text: delta.to_owned(),
                    },
                );
            }
        }
    }

    /// Take what changed since the last call, for a commit of `message`, a copy of the partial. Clears the arguments
    /// of tracked tool calls in `message`: the commit writes them from the changes. Call `restore()` if the commit
    /// fails.
    pub fn take(&mut self, message: &mut PartialMessage) -> PartialCommit {
        let mut blocks: IndexMap<Seg, AssignPlan> = IndexMap::new();
        for (index, PendingText { field, text }) in std::mem::take(&mut self.text) {
            blocks.insert(
                Seg::Index(index),
                AssignPlan::Fields {
                    fields: IndexMap::from([(
                        Seg::Key(field.name().to_owned()),
                        AssignPlan::Append { text },
                    )]),
                },
            );
        }
        let mut tool_calls = IndexMap::new();
        for (&index, call) in &mut self.tool_calls {
            // A tracked call is the tool call its `toolcall_start` named; the check only guards the index.
            let Some(AssistantContent::ToolCall(block)) = message.content.get_mut(index) else {
                continue;
            };
            tool_calls.insert(
                index,
                PartialToolCall {
                    changes: std::mem::take(&mut call.changes),
                    snapshot: std::mem::take(&mut block.arguments),
                },
            );
            blocks.insert(
                Seg::Index(index),
                AssignPlan::Fields {
                    fields: IndexMap::from([(Seg::Key("arguments".to_owned()), AssignPlan::Keep)]),
                },
            );
        }
        PartialCommit {
            plan: AssignPlan::Fields {
                fields: IndexMap::from([(
                    Seg::Key("content".to_owned()),
                    AssignPlan::Fields { fields: blocks },
                )]),
            },
            tool_calls,
        }
    }

    /// Write `message` with what `commit` took into `generation.message` (`generation` is the draft of
    /// `pi.live.generation`): the message leaf by leaf with the plan, then the argument changes. A tracked call whose
    /// block is new here gets its arguments from its changes, which then start at its first piece; when the committed
    /// message lost a call whose changes were already committed (another writer reset it), the call falls back to its
    /// snapshot from now on.
    pub fn commit(
        &mut self,
        generation: &Draft,
        message: &mut PartialMessage,
        commit: &PartialCommit,
    ) -> Result<(), AbortReason> {
        let committed_blocks = generation
            .get("message")
            .map_err(AbortReason::error)?
            .and_then(|message| {
                message
                    .get("content")
                    .and_then(Json::as_array)
                    .map(Vec::len)
            })
            .unwrap_or(0);
        let mut apply: Vec<(usize, &[JsonChange])> = Vec::new();
        for (&index, PartialToolCall { changes, snapshot }) in &commit.tool_calls {
            let Some(call) = self.tool_calls.get_mut(&index) else {
                continue;
            };
            if index >= committed_blocks
                && call.committed
                && let Some(AssistantContent::ToolCall(block)) = message.content.get_mut(index)
            {
                // The earlier changes are not in the committed message: commit the snapshot and stop tracking the
                // call.
                self.tool_calls.shift_remove(&index);
                block.arguments = snapshot.clone();
                continue;
            }
            call.committed = true;
            apply.push((index, changes));
        }
        let value = message_json(message)?;
        assign_json(generation, "message", &value, Some(&commit.plan))
            .map_err(AbortReason::error)?;
        let Some(content) = generation
            .get("message")
            .map_err(AbortReason::error)?
            .and_then(|message| message.get("content").cloned())
        else {
            return Ok(());
        };
        let content_draft = generation
            .at("message")
            .and_then(|message| message.at("content"))
            .map_err(AbortReason::error)?;
        for (index, changes) in apply {
            let is_tool_call = content
                .get(index)
                .and_then(|block| block.get("type"))
                .and_then(Json::as_str)
                == Some("toolCall");
            if !is_tool_call {
                continue;
            }
            let block = content_draft.at(index).map_err(AbortReason::error)?;
            for change in changes {
                apply_change(&block, change).map_err(AbortReason::error)?;
            }
        }
        Ok(())
    }

    /// Put back what a failed commit took, so the next commit applies it first.
    pub fn restore(&mut self, commit: PartialCommit) {
        for (index, PartialToolCall { changes, .. }) in commit.tool_calls {
            if let Some(call) = self.tool_calls.get_mut(&index) {
                let later = std::mem::replace(&mut call.changes, changes);
                call.changes.extend(later);
            }
        }
    }
}

/// `message` as JSON whose text and thinking strings share the message's buffers, as upstream assigns the message
/// object itself: serializing them would copy every text whole on every commit.
fn message_json(message: &mut PartialMessage) -> Result<Json, AbortReason> {
    let mut texts: Vec<(usize, &'static str, SharedText)> = Vec::new();
    for (index, block) in message.content.iter_mut().enumerate() {
        match block {
            AssistantContent::Text(block) => {
                texts.push((index, "text", std::mem::take(&mut block.text)));
            }
            AssistantContent::Thinking(block) => {
                texts.push((index, "thinking", std::mem::take(&mut block.thinking)));
            }
            _ => {}
        }
    }
    let value = serde_json::to_value(&*message);
    for (index, _, text) in &texts {
        match &mut message.content[*index] {
            AssistantContent::Text(block) => block.text = text.clone(),
            AssistantContent::Thinking(block) => block.thinking = text.clone(),
            _ => {}
        }
    }
    let mut value = Json::from(value.map_err(AbortReason::error)?);
    let Json::Object(members) = &mut value else {
        return Ok(value);
    };
    let Some(Json::Array(content)) = Arc::make_mut(members).get_mut("content") else {
        return Ok(value);
    };
    let content = Arc::make_mut(content);
    for (index, field, text) in texts {
        if let Some(Json::Object(block)) = content.get_mut(index) {
            // The member exists, so it keeps its place.
            Arc::make_mut(block).insert(field.to_owned(), Json::String(text));
        }
    }
    Ok(value)
}

fn seg(segment: &JsonPathSegment) -> Seg {
    match segment {
        JsonPathSegment::Key(key) => Seg::Key(key.clone()),
        JsonPathSegment::Index(index) => Seg::Index(*index),
    }
}

/// Apply one argument change to the committed arguments of `block`.
fn apply_change(block: &Draft, change: &JsonChange) -> Result<(), chord::delta::TypeError> {
    let path = match change {
        JsonChange::Set { path, .. } | JsonChange::Append { path, .. } => path,
    };
    let Some((key, parents)) = path.split_last() else {
        // Only an object root is tracked (`observe()` drops any other), and only `set` starts it.
        if let JsonChange::Set { value, .. } = change
            && value.is_object()
        {
            block.set("arguments", Json::from(value.clone()))?;
        }
        return Ok(());
    };
    // The path follows the parsed argument text, not a type: each segment names a container `observe()` saw set.
    let mut parent = block.at("arguments")?;
    for segment in parents {
        parent = parent.at(seg(segment))?;
    }
    let key = seg(key);
    match change {
        JsonChange::Set { value, .. } => parent.set(key, Json::from(value.clone())),
        JsonChange::Append { text, .. } => {
            // `append_text()` takes object members; a string in an array is reassigned, which compares it whole.
            if parent.value()?.as_array().is_some() {
                let current = parent
                    .get(key.clone())?
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .unwrap_or_default();
                parent.set(key, format!("{current}{text}"))
            } else {
                append_text(&parent, key, text)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chord::delta::{Op, Tracker, track};
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;

    fn partial(content: serde_json::Value) -> PartialMessage {
        serde_json::from_value(json!({
            "role": "assistant",
            "content": content,
            "api": "test",
            "provider": "test",
            "model": "m",
            "usage": {
                "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 }
            },
            "stopReason": "pending",
            "timestamp": 1
        }))
        .unwrap()
    }

    /// Commit `message` through `changes` into the tracked generation; the ops of the commit.
    fn commit(
        tracker: &Tracker,
        changes: &mut PartialChanges,
        message: &PartialMessage,
    ) -> Vec<serde_json::Value> {
        let mut copy = message.clone();
        let taken = changes.take(&mut copy);
        let mut change = tracker.begin_change();
        changes
            .commit(&change.state().unwrap(), &mut copy, &taken)
            .unwrap();
        let prepared = change.prepare().unwrap();
        tracker.adopt(&prepared).unwrap();
        prepared
            .ops()
            .iter()
            .map(|op: &Op| op.to_json().to_value())
            .collect()
    }

    fn message_of(tracker: &Tracker) -> serde_json::Value {
        tracker.value().to_value()["message"].clone()
    }

    #[test]
    fn appends_streamed_text_instead_of_reassigning_it() {
        let tracker = track(Json::from(json!({})));
        let mut changes = PartialChanges::new();
        let first = partial(json!([{ "type": "text", "text": "Hel" }]));
        changes.observe(&AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: "Hel".to_owned(),
            partial: first.clone(),
        });
        commit(&tracker, &mut changes, &first);
        let second = partial(json!([{ "type": "text", "text": "Hello" }]));
        changes.observe(&AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: "lo".to_owned(),
            partial: second.clone(),
        });
        let ops = commit(&tracker, &mut changes, &second);
        assert_eq!(
            ops,
            vec![json!(["a", ["message", "content", 0, "text"], "lo"])]
        );
        assert_eq!(
            message_of(&tracker)["content"],
            json!([{ "type": "text", "text": "Hello" }])
        );
    }

    #[test]
    fn commits_tool_call_arguments_from_their_parsed_changes() {
        let tracker = track(Json::from(json!({})));
        let mut changes = PartialChanges::new();
        let call = |arguments: serde_json::Value| {
            partial(
                json!([{ "type": "toolCall", "id": "c1", "name": "write", "arguments": arguments }]),
            )
        };
        let start = call(json!({}));
        changes.observe(&AssistantMessageEvent::ToolcallStart {
            content_index: 0,
            partial: start.clone(),
        });
        changes.observe(&AssistantMessageEvent::ToolcallDelta {
            content_index: 0,
            delta: "{\"path\":\"a.txt\",\"text\":\"ab".to_owned(),
            partial: start.clone(),
        });
        let first = call(json!({ "path": "a.txt", "text": "ab" }));
        commit(&tracker, &mut changes, &first);
        assert_eq!(
            message_of(&tracker)["content"][0]["arguments"],
            json!({ "path": "a.txt", "text": "ab" })
        );
        changes.observe(&AssistantMessageEvent::ToolcallDelta {
            content_index: 0,
            delta: "cd".to_owned(),
            partial: first.clone(),
        });
        let second = call(json!({ "path": "a.txt", "text": "abcd" }));
        let ops = commit(&tracker, &mut changes, &second);
        assert_eq!(
            ops,
            vec![json!([
                "a",
                ["message", "content", 0, "arguments", "text"],
                "cd"
            ])]
        );
        assert_eq!(
            message_of(&tracker)["content"][0]["arguments"],
            json!({ "path": "a.txt", "text": "abcd" })
        );
    }

    #[test]
    fn a_failed_commit_restores_its_changes() {
        let tracker = track(Json::from(json!({})));
        let mut changes = PartialChanges::new();
        let start =
            partial(json!([{ "type": "toolCall", "id": "c1", "name": "w", "arguments": {} }]));
        changes.observe(&AssistantMessageEvent::ToolcallStart {
            content_index: 0,
            partial: start.clone(),
        });
        changes.observe(&AssistantMessageEvent::ToolcallDelta {
            content_index: 0,
            delta: "{\"a\":1".to_owned(),
            partial: start.clone(),
        });
        let mut copy = start.clone();
        let taken = changes.take(&mut copy);
        assert_eq!(taken.tool_calls[&0].changes.len(), 1);
        changes.restore(taken);
        changes.observe(&AssistantMessageEvent::ToolcallDelta {
            content_index: 0,
            delta: ",\"b\":2}".to_owned(),
            partial: start.clone(),
        });
        let done = partial(
            json!([{ "type": "toolCall", "id": "c1", "name": "w", "arguments": { "a": 1, "b": 2 } }]),
        );
        commit(&tracker, &mut changes, &done);
        assert_eq!(
            message_of(&tracker)["content"][0]["arguments"],
            json!({ "a": 1, "b": 2 })
        );
    }
}
