//! Port of packages/ai/test/anthropic-tool-name-normalization.test.ts at upstream 0b251093e.
//!
//! Tests for Anthropic OAuth tool name normalization.
//!
//! When using Claude Code OAuth, tool names must match CC's canonical casing.
//! The normalization should:
//! 1. Convert tool names that match CC tools (case-insensitive) to CC casing on outbound
//! 2. Convert tool names back to the original casing on inbound
//!
//! This is a simple case-insensitive lookup, NOT a mapping of different names.
//! e.g., "todowrite" -> "TodoWrite" -> "todowrite" (round-trip works)
//!
//! The old `find -> Glob` mapping was WRONG because:
//! - Outbound: "find" -> "Glob"
//! - Inbound: "Glob" -> ??? (no tool named "glob" in context.tools, only "find")
//! - Result: tool call has name "Glob" but no tool exists with that name
//!
//! Deviations:
//! - Upstream runs these cases against the live API with the Anthropic OAuth token that test/oauth.ts's `resolveApiKey`
//!   reads from `~/.pi/agent/auth.json` (`describe.skipIf(!oauthToken)`). The port never reads that file: the token
//!   comes from `ANTHROPIC_OAUTH_TOKEN`, and the cases are ignored until David provides it. The `fixture` module
//!   checks the same name mapping without the token, against a fake server.
//! - `stream` from compat.ts is the Anthropic Messages API's `stream` after `normalizeContext`, which compat.ts does.

use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::providers::all::get_builtin_model;
use pi_ai::types::{Context, StopReason};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

/// `resolveApiKey("anthropic")`.
fn oauth_token() -> Option<String> {
    std::env::var("ANTHROPIC_OAUTH_TOKEN")
        .ok()
        .filter(|token| !token.is_empty())
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

/// Streams `context` and returns the name of the tool call that `toolcall_end` reports, after checking that the
/// response stopped for tool use.
async fn stream_tool_call_name(context: Value) -> Option<String> {
    let _env = lock_env_async().await;
    let oauth_token = oauth_token().expect("ANTHROPIC_OAUTH_TOKEN");
    let model = get_builtin_model("anthropic", "claude-sonnet-4-6").expect("claude-sonnet-4-6");
    let context: Context = serde_json::from_value(context).unwrap();
    let mut options = AnthropicOptions::default();
    options.base.api_key = Some(oauth_token);
    let s = stream_anthropic(&model, &normalize_context(&context), Some(options));
    let mut tool_call_name = None;

    let mut events = s.iter();
    while let Some(event) = events.next().await {
        let event = serde_json::to_value(&event).unwrap();
        if event["type"] == "toolcall_end" {
            let index = event["contentIndex"].as_u64().unwrap() as usize;
            let tool_call = &event["partial"]["content"][index];
            if tool_call["type"] == "toolCall" {
                tool_call_name = tool_call["name"].as_str().map(str::to_owned);
            }
        }
    }

    let response = s.result().await;
    assert_eq!(
        response.stop_reason,
        StopReason::ToolUse,
        "Error: {:?}",
        response.error_message
    );
    tool_call_name
}

mod anthropic_oauth_tool_name_normalization {
    use super::*;

    #[tokio::test]
    #[ignore = "credentials: ANTHROPIC_OAUTH_TOKEN; live round trip; the fixture module runs the same name mapping against a fake server"]
    async fn should_normalize_user_defined_tool_matching_cc_name_todowrite_todowrite_todowrite() {
        // User defines a tool named "todowrite" (lowercase)
        // CC has "TodoWrite" - this should round-trip correctly
        let todo_tool = json!({
            "name": "todowrite",
            "description": "Write a todo item",
            "parameters": {
                "type": "object",
                "properties": { "task": { "description": "The task to add", "type": "string" } },
                "required": ["task"],
            },
        });

        let tool_call_name = stream_tool_call_name(json!({
            "systemPrompt": "You are a helpful assistant. Use the todowrite tool when asked to add todos.",
            "messages": [
                {
                    "role": "user",
                    "content": "Add a todo: buy milk. Use the todowrite tool.",
                    "timestamp": now(),
                },
            ],
            "tools": [todo_tool],
        }))
        .await;

        // The tool call should come back with the ORIGINAL name "todowrite", not "TodoWrite"
        assert_eq!(tool_call_name.as_deref(), Some("todowrite"));
    }

    #[tokio::test]
    #[ignore = "credentials: ANTHROPIC_OAUTH_TOKEN; live round trip; the fixture module runs the same name mapping against a fake server"]
    async fn should_handle_pi_s_built_in_tools_read_write_edit_bash() {
        // Pi's tools use lowercase names, CC uses PascalCase
        let read_tool = json!({
            "name": "read",
            "description": "Read a file",
            "parameters": {
                "type": "object",
                "properties": { "path": { "description": "File path", "type": "string" } },
                "required": ["path"],
            },
        });

        let tool_call_name = stream_tool_call_name(json!({
            "systemPrompt": "You are a helpful assistant. Use the read tool to read files.",
            "messages": [
                {
                    "role": "user",
                    "content": "Read the file /tmp/test.txt using the read tool.",
                    "timestamp": now(),
                },
            ],
            "tools": [read_tool],
        }))
        .await;

        // The tool call should come back with the ORIGINAL name "read", not "Read"
        assert_eq!(tool_call_name.as_deref(), Some("read"));
    }

    #[tokio::test]
    #[ignore = "credentials: ANTHROPIC_OAUTH_TOKEN; live round trip; the fixture module runs the same name mapping against a fake server"]
    async fn should_not_map_find_to_glob_find_is_not_a_cc_tool_name() {
        // Pi has a "find" tool, CC has "Glob" - these are DIFFERENT tools
        // The old code incorrectly mapped find -> Glob, which broke the round-trip
        // because there's no tool named "glob" in context.tools
        let find_tool = json!({
            "name": "find",
            "description": "Find files by pattern",
            "parameters": {
                "type": "object",
                "properties": { "pattern": { "description": "Glob pattern", "type": "string" } },
                "required": ["pattern"],
            },
        });

        let tool_call_name = stream_tool_call_name(json!({
            "systemPrompt": "You are a helpful assistant. Use the find tool to search for files.",
            "messages": [
                {
                    "role": "user",
                    "content": "Find all .ts files using the find tool.",
                    "timestamp": now(),
                },
            ],
            "tools": [find_tool],
        }))
        .await;

        // With the BROKEN find -> Glob mapping:
        // - Sent as "Glob" to Anthropic
        // - Received back as "Glob"
        // - fromClaudeCodeName("Glob", tools) looks for tool.name.toLowerCase() === "glob"
        // - No match (tool is named "find"), returns "Glob"
        // - Test fails: toolCallName is "Glob" instead of "find"
        //
        // With the CORRECT implementation (no find->Glob mapping):
        // - Sent as "find" to Anthropic (no CC tool named "Find")
        // - Received back as "find"
        // - Test passes: toolCallName is "find"
        assert_eq!(tool_call_name.as_deref(), Some("find"));
    }

    #[tokio::test]
    #[ignore = "credentials: ANTHROPIC_OAUTH_TOKEN; live round trip; the fixture module runs the same name mapping against a fake server"]
    async fn should_handle_custom_tools_that_don_t_match_any_cc_tool_names() {
        // A completely custom tool should pass through unchanged
        let custom_tool = json!({
            "name": "my_custom_tool",
            "description": "A custom tool",
            "parameters": {
                "type": "object",
                "properties": { "input": { "description": "Input value", "type": "string" } },
                "required": ["input"],
            },
        });

        let tool_call_name = stream_tool_call_name(json!({
            "systemPrompt": "You are a helpful assistant. Use my_custom_tool when asked.",
            "messages": [
                {
                    "role": "user",
                    "content": "Use my_custom_tool with input 'hello'.",
                    "timestamp": now(),
                },
            ],
            "tools": [custom_tool],
        }))
        .await;

        // Custom tool names should pass through unchanged
        assert_eq!(tool_call_name.as_deref(), Some("my_custom_tool"));
    }
}

/// The cases above without the live API, which they need a token for. A fake Anthropic server reads the tool name
/// the request declares and answers with a `tool_use` block that calls it by that name, as the model does. Each test
/// checks the name on the wire (Claude Code's casing for a Claude Code tool, the original name otherwise) and the
/// name the tool call comes back with. The OAuth path turns on for any key that contains `sk-ant-oat`
/// (`isOAuthToken` in api/anthropic-messages.ts), so a fake one runs it.
mod fixture {
    use std::sync::Arc;

    use futures::FutureExt;
    use parking_lot::Mutex;
    use pi_ai::types::FetchFunction;

    use super::*;

    const FAKE_OAUTH_TOKEN: &str = "sk-ant-oat01-fixture";

    fn sse(events: &[(&str, Value)]) -> String {
        events
            .iter()
            .map(|(event, data)| format!("event: {event}\ndata: {}\n", pi_js::stringify(data)))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// A `tool_use` response that calls `name`.
    fn tool_use_response(name: &str) -> String {
        let usage = json!({
            "input_tokens": 12,
            "output_tokens": 5,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
        });
        sse(&[
            (
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_test", "usage": usage } }),
            ),
            (
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": { "type": "tool_use", "id": "toolu_test", "name": name, "input": {} },
                }),
            ),
            (
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": { "type": "input_json_delta", "partial_json": "{}" },
                }),
            ),
            (
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            (
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "tool_use" }, "usage": usage }),
            ),
            ("message_stop", json!({ "type": "message_stop" })),
        ])
    }

    /// Streams a request that declares `tool` with a fake OAuth token against the fake server. Returns the tool
    /// name the request sent and the name `toolcall_end` reports.
    async fn round_trip(tool: &str) -> (String, Option<String>) {
        let model = get_builtin_model("anthropic", "claude-sonnet-4-6").expect("claude-sonnet-4-6");
        let context: Context = serde_json::from_value(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": format!("Use the {tool} tool."), "timestamp": 1 }],
            "tools": [{
                "name": tool,
                "description": "A tool",
                "parameters": { "type": "object", "properties": {} },
            }],
        }))
        .unwrap();
        let sent_names: Arc<Mutex<Vec<String>>> = Arc::default();
        let sent = sent_names.clone();
        let fetch: FetchFunction = Arc::new(move |request| {
            let body: Value = serde_json::from_slice(
                request
                    .body()
                    .and_then(|body| body.as_bytes())
                    .expect("a JSON body"),
            )
            .expect("a JSON body");
            let name = body["tools"][0]["name"]
                .as_str()
                .expect("a tool")
                .to_owned();
            sent.lock().push(name.clone());
            let response: reqwest::Response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(tool_use_response(&name))
                .unwrap()
                .into();
            async move { Ok(response) }.boxed()
        });
        let mut options = AnthropicOptions::default();
        options.base.api_key = Some(FAKE_OAUTH_TOKEN.to_owned());
        options.base.fetch = Some(fetch);

        let s = stream_anthropic(&model, &normalize_context(&context), Some(options));
        let mut tool_call_name = None;
        let mut events = s.iter();
        while let Some(event) = events.next().await {
            let event = serde_json::to_value(&event).unwrap();
            if event["type"] == "toolcall_end" {
                let index = event["contentIndex"].as_u64().unwrap() as usize;
                let tool_call = &event["partial"]["content"][index];
                if tool_call["type"] == "toolCall" {
                    tool_call_name = tool_call["name"].as_str().map(str::to_owned);
                }
            }
        }
        let response = s.result().await;
        assert_eq!(
            response.stop_reason,
            StopReason::ToolUse,
            "Error: {:?}",
            response.error_message
        );
        let sent_names = sent_names.lock().clone();
        assert_eq!(sent_names.len(), 1, "one request");
        (sent_names[0].clone(), tool_call_name)
    }

    #[tokio::test]
    async fn sends_todowrite_as_todowrite_and_maps_the_call_back() {
        let (sent, received) = round_trip("todowrite").await;
        assert_eq!(sent, "TodoWrite");
        assert_eq!(received.as_deref(), Some("todowrite"));
    }

    #[tokio::test]
    async fn sends_pi_s_read_tool_as_read_and_maps_the_call_back() {
        let (sent, received) = round_trip("read").await;
        assert_eq!(sent, "Read");
        assert_eq!(received.as_deref(), Some("read"));
    }

    #[tokio::test]
    async fn sends_find_unchanged_rather_than_as_glob() {
        let (sent, received) = round_trip("find").await;
        assert_eq!(sent, "find");
        assert_eq!(received.as_deref(), Some("find"));
    }

    #[tokio::test]
    async fn sends_a_custom_tool_unchanged() {
        let (sent, received) = round_trip("my_custom_tool").await;
        assert_eq!(sent, "my_custom_tool");
        assert_eq!(received.as_deref(), Some("my_custom_tool"));
    }
}
