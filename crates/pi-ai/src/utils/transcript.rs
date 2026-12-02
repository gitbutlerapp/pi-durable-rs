//! Port of packages/ai/src/utils/transcript.ts at upstream 0b251093e.
//!
//! Deviations: upstream's `TranscriptMessages` is any list of `{ role: string }` objects. Here it is a slice of any
//! type that implements [`TranscriptMessage`], which says whether an entry is a system message; `Message` and
//! `SystemMessage` implement it, and agent transcripts with custom roles can implement it for their own entries.
//! `TranscriptContext` is re-exported from `types` as upstream does.

use indexmap::{IndexMap, IndexSet};

use crate::types::{
    Context, Message, SystemMessage, SystemMessageContent, SystemRole, Tool, ToolReference,
};
use crate::utils::text::{content_text, get_system_message_text};

pub use crate::types::TranscriptContext;

/// Build the leading system message for a prompt and tool set. Returns undefined when
/// both are empty, so an empty transcript stays empty.
pub fn create_initial_system_message(
    system_prompt: Option<&str>,
    tools: Option<&[Tool]>,
) -> Option<SystemMessage> {
    let has_system_prompt = system_prompt.is_some_and(|prompt| !prompt.is_empty());
    let has_tools = tools.is_some_and(|tools| !tools.is_empty());
    if !has_system_prompt && !has_tools {
        return None;
    }
    Some(SystemMessage {
        role: SystemRole::System,
        content: SystemMessageContent::Text(system_prompt.unwrap_or("").to_owned()),
        sections: None,
        tools_added: if has_tools {
            tools.map(<[Tool]>::to_vec)
        } else {
            None
        },
        tools_removed: None,
        json: Default::default(),
        timestamp: 0.0,
    })
}

/// Fold `Context.systemPrompt` and `Context.tools` into a leading system message.
/// This is the only entry point that produces a [`TranscriptContext`]; every
/// provider-facing function expects the result.
pub fn normalize_context(context: &Context) -> TranscriptContext {
    let initial_message =
        create_initial_system_message(context.system_prompt.as_deref(), context.tools.as_deref());
    let messages = match initial_message {
        Some(initial_message) => std::iter::once(Message::System(initial_message))
            .chain(context.messages.iter().cloned())
            .collect(),
        None => context.messages.clone(),
    };
    TranscriptContext::new(messages)
}

/// Any message list entry. The replay helpers only read entries whose role is `"system"`, so
/// agent transcripts that carry custom message roles can be passed without filtering.
pub trait TranscriptMessage {
    /// The entry as a system message, when its role is `"system"`.
    fn as_system_message(&self) -> Option<&SystemMessage>;
}

impl TranscriptMessage for Message {
    fn as_system_message(&self) -> Option<&SystemMessage> {
        match self {
            Self::System(message) => Some(message),
            Self::User(_) | Self::Assistant(_) | Self::ToolResult(_) => None,
        }
    }
}

impl TranscriptMessage for SystemMessage {
    fn as_system_message(&self) -> Option<&SystemMessage> {
        Some(self)
    }
}

impl<M: TranscriptMessage + ?Sized> TranscriptMessage for &M {
    fn as_system_message(&self) -> Option<&SystemMessage> {
        (**self).as_system_message()
    }
}

fn system_messages<M: TranscriptMessage>(messages: &[M]) -> impl Iterator<Item = &SystemMessage> {
    messages
        .iter()
        .filter_map(TranscriptMessage::as_system_message)
}

/// Return the leading system message, if the transcript starts with one.
pub fn get_initial_system_message<M: TranscriptMessage>(messages: &[M]) -> Option<&SystemMessage> {
    messages
        .first()
        .and_then(TranscriptMessage::as_system_message)
}

/// Drop the leading system message for APIs that carry the prompt outside the message list.
pub fn without_initial_system_message(messages: &[Message]) -> &[Message] {
    if get_initial_system_message(messages).is_some() {
        &messages[1..]
    } else {
        messages
    }
}

/// Resolve the tools available after applying every transcript delta in order.
pub fn get_current_tools<M: TranscriptMessage>(messages: &[M]) -> Vec<Tool> {
    let mut tools: IndexMap<String, Tool> = IndexMap::new();
    for message in system_messages(messages) {
        for tool in message.tools_removed.iter().flatten() {
            tools.shift_remove(&tool.name);
        }
        for tool in message.tools_added.iter().flatten() {
            tools.insert(tool.name.clone(), tool.clone());
        }
    }
    tools.into_values().collect()
}

/// Replay every system message into one leading system message holding the current
/// prompt and tools. Later `content` is appended to the base prompt, `sections` are
/// patched by name, and tools are resolved with [`get_current_tools`].
pub fn get_current_system_message<M: TranscriptMessage>(messages: &[M]) -> Option<SystemMessage> {
    let mut content: Vec<String> = Vec::new();
    let mut sections: IndexMap<String, String> = IndexMap::new();
    let mut timestamp: Option<f64> = None;
    for message in system_messages(messages) {
        timestamp.get_or_insert(message.timestamp);
        let text = content_text(&message.content, None);
        if !text.is_empty() {
            content.push(text);
        }
        for (name, value) in message.sections.iter().flatten() {
            match value {
                None => {
                    sections.shift_remove(name);
                }
                Some(value) => {
                    sections.insert(name.clone(), value.clone());
                }
            }
        }
    }
    let tools = get_current_tools(messages);
    if timestamp.is_none() && tools.is_empty() {
        return None;
    }
    Some(SystemMessage {
        role: SystemRole::System,
        content: SystemMessageContent::Text(content.join("\n\n")),
        sections: (!sections.is_empty()).then(|| {
            sections
                .into_iter()
                .map(|(name, value)| (name, Some(value)))
                .collect()
        }),
        tools_added: (!tools.is_empty()).then_some(tools),
        tools_removed: None,
        json: Default::default(),
        timestamp: timestamp.unwrap_or(0.0),
    })
}

/// Render the current system prompt text after replaying every system message.
pub fn get_current_system_prompt<M: TranscriptMessage>(messages: &[M]) -> String {
    get_current_system_message(messages)
        .map(|message| get_system_message_text(&message))
        .unwrap_or_default()
}

/// Rebuild the transcript for APIs without mid-conversation system messages: the replayed
/// system message leads, and every later system message is dropped.
pub fn collapse_system_messages(context: &TranscriptContext) -> TranscriptContext {
    let head = get_current_system_message(&context.messages);
    let messages = context
        .messages
        .iter()
        .filter(|message| !matches!(message, Message::System(_)))
        .cloned();
    TranscriptContext::new(match head {
        Some(head) => std::iter::once(Message::System(head))
            .chain(messages)
            .collect(),
        None => messages.collect(),
    })
}

/// Keep later system messages in place when the model accepts them; otherwise collapse them.
pub fn resolve_transcript(
    context: &TranscriptContext,
    supports_mid_convo_system_messages: Option<bool>,
) -> TranscriptContext {
    if supports_mid_convo_system_messages == Some(true) {
        context.clone()
    } else {
        collapse_system_messages(context)
    }
}

/// Strip executable and display-only fields from a tool before transcript comparison or persistence.
pub fn to_tool_declaration(tool: &Tool) -> Tool {
    // `JSON.parse(JSON.stringify(parameters))`: the round trip normalizes numbers as JavaScript prints them.
    let parameters = serde_json::from_str(&pi_js::stringify(&tool.parameters))
        .expect("JSON text from pi_js::stringify parses");
    Tool {
        name: tool.name.clone(),
        description: tool.description.clone(),
        parameters,
        constrained_sampling: tool.constrained_sampling.clone(),
    }
}

/// Whether two tools declare the same interface to the model.
///
/// Both sides go through [`to_tool_declaration`] first: its JSON round-trip drops the
/// schema metadata keys (TypeBox's non-enumerable kind marks) and `undefined` fields that a structural comparison would see, and
/// builds both objects with the same key order, so comparing the serialized declarations
/// is exact. This avoids a deep-equal dependency in a browser-safe package.
pub fn declarations_equal(left: &Tool, right: &Tool) -> bool {
    let stringify = |tool: &Tool| {
        pi_js::to_string(&to_tool_declaration(tool)).expect("a tool declaration serializes")
    };
    stringify(left) == stringify(right)
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolStateChanges {
    pub tools_added: Vec<Tool>,
    pub tools_removed: Vec<ToolReference>,
}

/// Compare two complete tool states. A changed definition is a removal followed by an addition.
pub fn get_tool_state_changes(previous: &[Tool], current: &[Tool]) -> ToolStateChanges {
    let previous_tools: IndexMap<&str, &Tool> = previous
        .iter()
        .map(|tool| (tool.name.as_str(), tool))
        .collect();
    let current_tools: IndexMap<&str, &Tool> = current
        .iter()
        .map(|tool| (tool.name.as_str(), tool))
        .collect();
    ToolStateChanges {
        tools_added: current
            .iter()
            .filter(|tool| {
                previous_tools
                    .get(tool.name.as_str())
                    .is_none_or(|previous_tool| !declarations_equal(previous_tool, tool))
            })
            .map(to_tool_declaration)
            .collect(),
        tools_removed: previous
            .iter()
            .filter(|tool| {
                current_tools
                    .get(tool.name.as_str())
                    .is_none_or(|current_tool| !declarations_equal(tool, current_tool))
            })
            .map(|tool| ToolReference {
                name: tool.name.clone(),
            })
            .collect(),
    }
}

/// Every definition referenced by transcript tool state, in first-declaration order.
pub fn get_declared_tools<M: TranscriptMessage>(messages: &[M]) -> Vec<Tool> {
    let mut definitions: IndexMap<String, Tool> = IndexMap::new();
    for message in system_messages(messages) {
        for tool in message.tools_added.iter().flatten() {
            definitions.insert(tool.name.clone(), tool.clone());
        }
    }
    definitions.into_values().collect()
}

/// Whether a tool name was declared twice with different definitions. A transport that can
/// only reference previously declared tools by name cannot replay such a history.
#[deprecated(
    note = "No built-in transport needs this anymore: Anthropic expresses redefinitions with inline `tool_definition` blocks. Kept for API compatibility and will be removed in a future release."
)]
pub fn has_tool_redefinitions<M: TranscriptMessage>(messages: &[M]) -> bool {
    let mut declared: IndexMap<&str, &Tool> = IndexMap::new();
    for message in system_messages(messages) {
        for tool in message.tools_added.iter().flatten() {
            if let Some(previous) = declared.get(tool.name.as_str())
                && !declarations_equal(previous, tool)
            {
                return true;
            }
            declared.insert(tool.name.as_str(), tool);
        }
    }
    false
}

/// Whether tool history contains a removal or same-name redeclaration that an addition-only transport cannot replay.
pub fn has_non_additive_tool_changes<M: TranscriptMessage>(messages: &[M]) -> bool {
    find_last_non_additive_tool_change(&system_messages(messages).collect::<Vec<_>>()).is_some()
}

/// Index of the last system message with a removal or same-name redeclaration, or `None` (upstream's -1).
fn find_last_non_additive_tool_change(system_messages: &[&SystemMessage]) -> Option<usize> {
    // A name declared before counts as a redeclaration even after its removal: Kimi K3 ignores a
    // removed tool that a later tool message declares again (verified October 2026).
    let mut declared: IndexSet<&str> = IndexSet::new();
    let mut last = None;
    for (index, message) in system_messages.iter().enumerate() {
        if message
            .tools_removed
            .as_ref()
            .is_some_and(|removed| !removed.is_empty())
        {
            last = Some(index);
        }
        for tool in message.tools_added.iter().flatten() {
            if declared.contains(tool.name.as_str()) {
                last = Some(index);
            }
            declared.insert(tool.name.as_str());
        }
    }
    last
}

/// How a transport can express tool changes after the first request.
///
/// - `"none"`: only the top-level tool list exists; it always holds the current tools.
/// - `"additions"`: tools can be added at a later message, but not removed or redefined.
/// - `"changes"`: every tool, including the initial ones, is declared in place, and a later
///   declaration under the same name replaces the earlier one. Removals are not expressible on
///   the wire, so the transport announces them as text and the removed tools stay declared.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TranscriptToolSupport {
    None,
    Additions,
    Changes,
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptTools {
    /// Tools sent in the top-level request field.
    pub request_tools: Vec<Tool>,
    /// Number of leading system messages whose tool changes `requestTools` already holds. Every
    /// later system message carries its own tool changes in place.
    pub folded_system_messages: usize,
}

/// Split tool declarations between the top-level request field and in-place changes.
///
/// With `"changes"`, the top-level list stays empty and every system message, including the
/// leading one, declares its tools in place: an in-place declaration can replace an earlier
/// in-place one, but not a top-level one. With `"additions"`, a removal or redefinition cannot be
/// expressed in place, so the top-level list becomes the tool state after the last such change;
/// later additions stay anchored, and the cached prefix is invalidated once per removal instead
/// of on every later addition. With `"none"`, the top-level list is the current tool set.
pub fn resolve_transcript_tools<M: TranscriptMessage>(
    messages: &[M],
    support: TranscriptToolSupport,
) -> TranscriptTools {
    let system_messages: Vec<&SystemMessage> = system_messages(messages).collect();
    if support == TranscriptToolSupport::None {
        return TranscriptTools {
            request_tools: get_current_tools(&system_messages),
            folded_system_messages: system_messages.len(),
        };
    }
    if support == TranscriptToolSupport::Changes {
        return TranscriptTools {
            request_tools: Vec::new(),
            folded_system_messages: 0,
        };
    }
    let folded = usize::from(get_initial_system_message(messages).is_some())
        .max(find_last_non_additive_tool_change(&system_messages).map_or(0, |index| index + 1));
    TranscriptTools {
        request_tools: get_current_tools(&system_messages[..folded]),
        folded_system_messages: folded,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool(name: &str, description: &str) -> Tool {
        Tool {
            name: name.to_owned(),
            description: description.to_owned(),
            parameters: json!({ "type": "object", "properties": {} }),
            constrained_sampling: None,
        }
    }

    fn messages(value: serde_json::Value) -> Vec<Message> {
        serde_json::from_value(value).expect("messages deserialize")
    }

    #[test]
    fn normalizes_and_replays_system_messages() {
        let a = tool("a", "a tool");
        let b = tool("b", "b tool");
        let context = Context {
            system_prompt: Some("base".to_owned()),
            tools: Some(vec![a.clone()]),
            messages: messages(json!([
                { "role": "user", "content": "hi", "timestamp": 1 },
                {
                    "role": "system",
                    "content": "more",
                    "sections": { "s": "section", "t": null },
                    "toolsRemoved": [{ "name": "a" }],
                    "toolsAdded": [b],
                    "timestamp": 2,
                },
            ])),
        };
        let transcript = normalize_context(&context);
        assert_eq!(transcript.messages.len(), 3);
        assert_eq!(get_current_tools(&transcript.messages), vec![b.clone()]);
        assert_eq!(get_declared_tools(&transcript.messages), vec![a, b.clone()]);
        assert!(has_non_additive_tool_changes(&transcript.messages));
        assert_eq!(
            get_current_system_prompt(&transcript.messages),
            "base\n\nmore\n\nsection"
        );
        let collapsed = collapse_system_messages(&transcript);
        assert_eq!(collapsed.messages.len(), 2);
        let Message::System(head) = &collapsed.messages[0] else {
            panic!("a leading system message");
        };
        assert_eq!(
            serde_json::to_value(head).expect("serializes"),
            json!({
                "role": "system",
                "content": "base\n\nmore",
                "sections": { "s": "section" },
                "toolsAdded": [b],
                "timestamp": 0.0,
            })
        );
        assert_eq!(resolve_transcript(&transcript, Some(true)), transcript);
        assert_eq!(
            without_initial_system_message(&transcript.messages).len(),
            2
        );
        assert!(normalize_context(&Context::default()).messages.is_empty());
    }

    #[test]
    fn compares_tool_states() {
        let a = tool("a", "a tool");
        let changed = tool("a", "changed");
        let b = tool("b", "b tool");
        assert!(declarations_equal(&a, &a.clone()));
        assert!(!declarations_equal(&a, &changed));
        assert_eq!(
            get_tool_state_changes(&[a.clone(), b.clone()], &[changed.clone(), b]),
            ToolStateChanges {
                tools_added: vec![changed],
                tools_removed: vec![ToolReference {
                    name: "a".to_owned()
                }],
            }
        );
        #[allow(deprecated, reason = "upstream still exports it")]
        let redefined = has_tool_redefinitions(&messages(json!([
            { "role": "system", "content": "", "toolsAdded": [a], "timestamp": 0 },
            { "role": "system", "content": "", "toolsAdded": [tool("a", "other")], "timestamp": 1 },
        ])));
        assert!(redefined);
    }
}
