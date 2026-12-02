//! Port of packages/ai/test/system-message-replay.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `toEqual` on messages compares their JSON, where `undefined` fields are absent as in upstream's comparison.
//! - The assistant message the transcript holds carries `api`, `provider`, `model`, `usage` and `stopReason`, which
//!   upstream leaves out with an `as never` cast: a Rust `AssistantMessage` cannot be read without them.
//! - The executable tool of "compares tool declarations without executable or undefined fields" has no `execute`:
//!   a Rust `Tool` is only the declaration, so the case compares a tool with `constrainedSampling` unset.

use pi_ai::types::ToolReference;
use pi_ai::types::{Context, Message, Tool, ToolConstrainedSampling, TranscriptContext};
use pi_ai::utils::text::{get_system_message_text, render_system_message_update};
#[allow(deprecated)]
use pi_ai::utils::transcript::has_tool_redefinitions;
use pi_ai::utils::transcript::{
    ToolStateChanges, collapse_system_messages, declarations_equal, get_current_system_message,
    get_current_system_prompt, get_tool_state_changes, has_non_additive_tool_changes,
    normalize_context,
};
use serde_json::{Value, json};

fn tool(name: &str) -> Tool {
    tool_with(name, &format!("{name} tool"))
}

fn tool_with(name: &str, description: &str) -> Tool {
    Tool {
        name: name.to_owned(),
        description: description.to_owned(),
        // Type.Object({})
        parameters: json!({ "type": "object", "properties": {} }),
        constrained_sampling: None,
    }
}

fn to_json<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap()
}

fn context_of(value: Value) -> TranscriptContext {
    normalize_context(&serde_json::from_value::<Context>(value).unwrap())
}

/// `{ role: "assistant", content: [{ type: "text", text: "ok" }], timestamp: 13 } as never`, with the fields a Rust
/// `AssistantMessage` needs to read it, which the cast leaves out upstream.
fn assistant_ok() -> Value {
    json!({
        "role": "assistant",
        "content": [{ "type": "text", "text": "ok" }],
        "api": "test-api",
        "provider": "test-provider",
        "model": "test-model",
        "usage": {
            "input": 0,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        },
        "stopReason": "stop",
        "timestamp": 13,
    })
}

fn transcript() -> TranscriptContext {
    context_of(json!({
        "messages": [
            {
                "role": "system",
                "content": "base",
                "sections": { "a": "<a>1</a>", "b": "<b>1</b>" },
                "toolsAdded": [to_json(&tool("first"))],
                "timestamp": 10,
            },
            { "role": "user", "content": "hello", "timestamp": 11 },
            { "role": "system", "content": "also do this", "timestamp": 12 },
            assistant_ok(),
            {
                "role": "system",
                "content": "",
                "sections": { "a": "<a>2</a>", "b": null, "c": "<c>1</c>" },
                "toolsRemoved": [{ "name": "first" }],
                "toolsAdded": [to_json(&tool("second"))],
                "timestamp": 14,
            },
        ],
    }))
}

fn roles(messages: &[Message]) -> Vec<Value> {
    messages
        .iter()
        .map(|message| to_json(message)["role"].clone())
        .collect()
}

mod system_message_replay {
    use super::*;

    #[test]
    fn replays_content_sections_and_tools_into_one_leading_message() {
        let transcript = transcript();
        let current = get_current_system_message(&transcript.messages);
        assert_eq!(
            to_json(&current),
            json!({
                "role": "system",
                "content": "base\n\nalso do this",
                "sections": { "a": "<a>2</a>", "c": "<c>1</c>" },
                "toolsAdded": [to_json(&tool("second"))],
                "timestamp": 10.0,
            })
        );
        assert_eq!(
            get_current_system_prompt(&transcript.messages),
            "base\n\nalso do this\n\n<a>2</a>\n\n<c>1</c>"
        );
    }

    #[test]
    fn collapse_keeps_only_non_system_messages_after_the_replayed_head() {
        let collapsed = collapse_system_messages(&transcript());
        assert_eq!(
            roles(&collapsed.messages),
            vec![json!("system"), json!("user"), json!("assistant")]
        );
        assert_eq!(collapse_system_messages(&collapsed), collapsed);
    }

    #[test]
    fn replay_of_a_transcript_without_system_messages_is_empty() {
        let context = context_of(
            json!({ "messages": [{ "role": "user", "content": "hi", "timestamp": 1 }] }),
        );
        assert!(get_current_system_message(&context.messages).is_none());
        assert_eq!(get_current_system_prompt(&context.messages), "");
        assert_eq!(
            collapse_system_messages(&context).messages,
            context.messages
        );
    }

    #[test]
    fn a_late_full_patch_on_a_transcript_without_a_leading_message_replays_as_the_prompt() {
        let context = context_of(json!({
            "messages": [
                { "role": "user", "content": "old session", "timestamp": 1 },
                {
                    "role": "system",
                    "content": "",
                    "sections": { "preamble": "You are pi." },
                    "toolsAdded": [to_json(&tool("x"))],
                    "timestamp": 2,
                },
            ],
        }));
        assert_eq!(get_current_system_prompt(&context.messages), "You are pi.");
        // toMatchObject({ role: "system", toolsAdded: [tool("x")] })
        let head = to_json(&collapse_system_messages(&context).messages[0]);
        assert_eq!(head["role"], "system");
        assert_eq!(head["toolsAdded"], json!([to_json(&tool("x"))]));
    }

    #[test]
    fn renders_complete_prompts_and_framed_updates() {
        let transcript = transcript();
        let (Some(Message::System(leading)), Some(Message::System(update))) =
            (transcript.messages.first(), transcript.messages.get(4))
        else {
            panic!("expected system messages");
        };
        assert_eq!(
            get_system_message_text(leading),
            "base\n\n<a>1</a>\n\n<b>1</b>"
        );
        assert_eq!(
            render_system_message_update(update),
            [
                "Updated system prompt section \"a\":\n\n<a>2</a>",
                "Removed system prompt section \"b\".",
                "Updated system prompt section \"c\":\n\n<c>1</c>",
            ]
            .join("\n\n")
        );
    }

    #[test]
    fn normalizes_the_legacy_prompt_and_tool_fields_into_a_leading_system_message() {
        let messages: Vec<Message> = serde_json::from_value(json!([
            { "role": "user", "content": "hi", "timestamp": 1 },
        ]))
        .unwrap();
        let context = |system_prompt: Option<&str>, tools: Option<Vec<Tool>>| Context {
            system_prompt: system_prompt.map(str::to_owned),
            messages: messages.clone(),
            tools,
        };
        assert_eq!(normalize_context(&context(None, None)).messages, messages);
        assert_eq!(
            normalize_context(&context(Some(""), Some(Vec::new()))).messages,
            messages
        );
        assert_eq!(
            to_json(&normalize_context(&context(Some("be brief"), Some(vec![tool("a")]))).messages),
            json!([
                { "role": "system", "content": "be brief", "toolsAdded": [to_json(&tool("a"))], "timestamp": 0.0 },
                to_json(&messages[0]),
            ])
        );
    }

    #[test]
    fn compares_tool_declarations_without_executable_or_undefined_fields() {
        let executable = Tool {
            constrained_sampling: None,
            ..tool("a")
        };
        assert!(declarations_equal(&executable, &tool("a")));
        assert!(!declarations_equal(&tool("a"), &tool_with("a", "changed")));
        assert!(!declarations_equal(
            &tool("a"),
            &Tool {
                constrained_sampling: Some(ToolConstrainedSampling::Disabled),
                ..tool("a")
            }
        ));
    }

    #[test]
    fn tool_state_changes_treat_changed_definitions_as_removal_plus_addition() {
        let changes = get_tool_state_changes(
            &[tool("a"), tool("b")],
            &[tool_with("b", "changed"), tool("c")],
        );
        assert_eq!(
            changes,
            ToolStateChanges {
                tools_added: vec![tool_with("b", "changed"), tool("c")],
                tools_removed: vec![
                    ToolReference {
                        name: "a".to_owned()
                    },
                    ToolReference {
                        name: "b".to_owned()
                    },
                ],
            }
        );
        assert_eq!(
            get_tool_state_changes(&[tool("a")], &[tool("a")]),
            ToolStateChanges {
                tools_added: Vec::new(),
                tools_removed: Vec::new(),
            }
        );
    }

    #[test]
    #[allow(deprecated)]
    fn detects_non_additive_tool_history_and_redefinitions() {
        let transcript = transcript();
        assert!(has_non_additive_tool_changes(&transcript.messages));
        assert!(!has_tool_redefinitions(&transcript.messages));
        let additive = context_of(json!({
            "messages": [
                { "role": "system", "content": "", "toolsAdded": [to_json(&tool("a"))], "timestamp": 1 },
                { "role": "system", "content": "", "toolsAdded": [to_json(&tool("b"))], "timestamp": 2 },
            ],
        }));
        assert!(!has_non_additive_tool_changes(&additive.messages));
        let redeclared = context_of(json!({
            "messages": [
                { "role": "system", "content": "", "toolsAdded": [to_json(&tool("a"))], "timestamp": 1 },
                {
                    "role": "system",
                    "content": "",
                    "toolsAdded": [to_json(&tool_with("a", "changed"))],
                    "timestamp": 2,
                },
            ],
        }));
        assert!(has_non_additive_tool_changes(&redeclared.messages));
        assert!(has_tool_redefinitions(&redeclared.messages));
    }
}
