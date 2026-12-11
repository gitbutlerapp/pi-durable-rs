//! Tool names under a Claude subscription (an OAuth token): sent under Claude Code's names by default, or as they are
//! when the provider or the request sets `claude_code_tool_names` to false. A `fetch` records each request's body.
//!
//! pi-ai reads the process environment (`PI_CACHE_RETENTION`), so the cases hold the target's environment lock
//! (env_lock.rs).

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs_ai::api::anthropic_messages::{
    AnthropicMessagesSettings, AnthropicOptions, stream, stream_anthropic,
};
use pi_durable_rs_ai::providers::anthropic::anthropic_provider;
use pi_durable_rs_ai::types::{
    Context, FetchFunction, JsonObject, Model, ProviderStreamOptions, SimpleStreamOptions,
    StreamOptions, TranscriptContext,
};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn model() -> Model {
    serde_json::from_value(json!({
        "id": "claude-haiku-4-5",
        "name": "Test Claude",
        "api": "anthropic-messages",
        "provider": "anthropic",
        "baseUrl": "https://anthropic.example",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200000,
        "maxTokens": 100,
    }))
    .unwrap()
}

/// A transcript where the model already called `read` once, so the request carries the tool and a past call.
fn transcript() -> TranscriptContext {
    let context: Context = serde_json::from_value(json!({
        "tools": [{
            "name": "read",
            "description": "Read a file",
            "parameters": {
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "required": ["path"],
            },
        }],
        "messages": [
            { "role": "user", "content": "Read a.txt", "timestamp": 1 },
            {
                "role": "assistant",
                "content": [{ "type": "toolCall", "id": "toolu_1", "name": "read", "arguments": { "path": "a.txt" } }],
                "api": "anthropic-messages",
                "provider": "anthropic",
                "model": "claude-haiku-4-5",
                "usage": {
                    "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                    "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
                },
                "stopReason": "toolUse",
                "timestamp": 2,
            },
            {
                "role": "toolResult",
                "toolCallId": "toolu_1",
                "toolName": "read",
                "content": [{ "type": "text", "text": "hello" }],
                "isError": false,
                "timestamp": 3,
            },
        ],
    }))
    .unwrap();
    normalize_context(&context)
}

fn success_response() -> String {
    [
        json!({
            "type": "message_start",
            "message": { "id": "msg_test", "model": "claude-haiku-4-5", "usage": { "input_tokens": 10, "output_tokens": 0 } },
        }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 1 } }),
        json!({ "type": "message_stop" }),
    ]
    .iter()
    .map(|event| {
        format!(
            "event: {}\ndata: {}\n\n",
            event["type"].as_str().unwrap(),
            pi_durable_rs_js::stringify(event)
        )
    })
    .collect()
}

/// Stream options with a subscription (OAuth) token and a `fetch` that records each request body.
fn oauth_request() -> (Arc<Mutex<Vec<Value>>>, StreamOptions) {
    let payloads: Arc<Mutex<Vec<Value>>> = Arc::default();
    let recorded = payloads.clone();
    let fetch: FetchFunction = Arc::new(move |request: reqwest::Request| {
        let body = request.body().and_then(|body| body.as_bytes()).unwrap();
        recorded.lock().push(serde_json::from_slice(body).unwrap());
        let response: reqwest::Response = http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(success_response())
            .unwrap()
            .into();
        async move { Ok(response) }.boxed()
    });
    let mut options = StreamOptions::default();
    options.base.api_key = Some("sk-ant-oat-test".to_owned());
    options.base.fetch = Some(fetch);
    options.base.max_retries = Some(0.0);
    (payloads, options)
}

/// The tool names a request sent: its tool list and the tool calls in its history.
fn sent_tool_names(payload: &Value) -> Value {
    let tools: Vec<&Value> = payload["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|tool| &tool["name"])
        .collect();
    let calls: Vec<&Value> = payload["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_use")
        .map(|block| &block["name"])
        .collect();
    json!({ "tools": tools, "calls": calls })
}

async fn stream_simple_with_provider(settings: Option<AnthropicMessagesSettings>) -> Value {
    let (payloads, options) = oauth_request();
    let provider = anthropic_provider(settings);
    let options = SimpleStreamOptions {
        base: options,
        ..SimpleStreamOptions::default()
    };
    (provider.stream_simple)(&model(), &transcript(), Some(options))
        .result()
        .await;
    payloads.lock()[0].clone()
}

/// A `stream` request with `extra` as its provider options, through a provider created with `settings`.
async fn stream_with_provider(
    settings: Option<AnthropicMessagesSettings>,
    extra: JsonObject,
) -> Value {
    let (payloads, options) = oauth_request();
    let provider = anthropic_provider(settings);
    let options = ProviderStreamOptions {
        base: options,
        extra,
    };
    (provider.stream)(&model(), &transcript(), Some(options))
        .result()
        .await;
    payloads.lock()[0].clone()
}

/// Extra provider options that set `claudeCodeToolNames`.
fn claude_code_tool_names(value: bool) -> JsonObject {
    let mut extra = JsonObject::new();
    extra.insert("claudeCodeToolNames".to_owned(), json!(value));
    extra
}

async fn stream_keeping_names() -> Value {
    let (payloads, options) = oauth_request();
    let options = AnthropicOptions {
        base: options,
        claude_code_tool_names: Some(false),
        ..AnthropicOptions::default()
    };
    stream_anthropic(&model(), &transcript(), Some(options))
        .result()
        .await;
    payloads.lock()[0].clone()
}

mod claude_code_tool_names_under_a_claude_subscription {
    use super::*;

    #[tokio::test]
    async fn sends_tools_under_claude_codes_names_by_default() {
        let _env = lock_env_async().await;
        let payload = stream_simple_with_provider(None).await;
        assert_eq!(
            sent_tool_names(&payload),
            json!({ "tools": ["Read"], "calls": ["Read"] })
        );
    }

    #[tokio::test]
    async fn sends_tools_under_their_own_names_from_a_provider_set_not_to_rename_them() {
        let _env = lock_env_async().await;
        let payload = stream_simple_with_provider(Some(AnthropicMessagesSettings {
            claude_code_tool_names: Some(false),
        }))
        .await;
        assert_eq!(
            sent_tool_names(&payload),
            json!({ "tools": ["read"], "calls": ["read"] })
        );
    }

    #[tokio::test]
    async fn sends_tools_under_their_own_names_when_one_request_asks_for_it() {
        let _env = lock_env_async().await;
        let payload = stream_keeping_names().await;
        assert_eq!(
            sent_tool_names(&payload),
            json!({ "tools": ["read"], "calls": ["read"] })
        );
    }

    #[tokio::test]
    async fn sends_tools_under_their_own_names_through_stream_from_a_provider_set_not_to_rename_them()
     {
        let _env = lock_env_async().await;
        let payload = stream_with_provider(
            Some(AnthropicMessagesSettings {
                claude_code_tool_names: Some(false),
            }),
            JsonObject::new(),
        )
        .await;
        assert_eq!(
            sent_tool_names(&payload),
            json!({ "tools": ["read"], "calls": ["read"] })
        );
    }

    #[tokio::test]
    async fn sends_tools_under_claude_codes_names_when_one_request_asks_for_it_from_a_provider_set_not_to()
     {
        let _env = lock_env_async().await;
        let payload = stream_with_provider(
            Some(AnthropicMessagesSettings {
                claude_code_tool_names: Some(false),
            }),
            claude_code_tool_names(true),
        )
        .await;
        assert_eq!(
            sent_tool_names(&payload),
            json!({ "tools": ["Read"], "calls": ["Read"] })
        );
    }

    #[tokio::test]
    async fn reads_whether_to_rename_tools_from_a_request_s_extra_options() {
        let _env = lock_env_async().await;
        let (payloads, options) = oauth_request();
        let options = ProviderStreamOptions {
            base: options,
            extra: claude_code_tool_names(false),
        };
        stream(&model(), &transcript(), Some(options))
            .result()
            .await;
        assert_eq!(
            sent_tool_names(&payloads.lock()[0]),
            json!({ "tools": ["read"], "calls": ["read"] })
        );
    }

    #[tokio::test]
    async fn keeps_the_claude_code_identity_in_the_system_prompt_when_tools_keep_their_names() {
        let _env = lock_env_async().await;
        let payload = stream_keeping_names().await;
        let system = payload["system"].as_array().unwrap();
        assert_eq!(system.len(), 1);
        assert_eq!(
            system[0]["text"],
            "You are Claude Code, Anthropic's official CLI for Claude."
        );
    }
}
