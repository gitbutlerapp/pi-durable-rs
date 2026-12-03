//! Port of packages/ai/test/anthropic-thinking-disable.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getModel` and `streamSimple` from compat.ts are `get_builtin_model` of providers/all.rs and the Anthropic
//!   Messages `stream_simple` on the normalized context, which is what compat.ts calls for these models. For the E2E
//!   case, compat.ts's `withEnvApiKey` is `get_env_api_key`.
//! - `describe.skipIf(!process.env.ANTHROPIC_API_KEY)` is an ignored case until David provides the key.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::stream_simple;
use pi_ai::env_api_keys::get_env_api_key;
use pi_ai::providers::all::get_builtin_model;
use pi_ai::providers::model_schema::ThinkingLevel;
use pi_ai::types::{
    AssistantContent, AssistantMessageEvent, Context, Model, SimpleStreamOptions, StopReason,
};
use pi_ai::utils::transcript::normalize_context;
use regex::Regex;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn make_payload_capture_context() -> Context {
    serde_json::from_value(json!({
        "messages": [{ "role": "user", "content": "Hello", "timestamp": 1 }],
    }))
    .unwrap()
}

fn get_model(provider: &str, id: &str) -> Model {
    get_builtin_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

fn reasoning(level: ThinkingLevel) -> SimpleStreamOptions {
    SimpleStreamOptions {
        reasoning: Some(level),
        ..SimpleStreamOptions::default()
    }
}

async fn capture_payload(model: &Model, options: Option<SimpleStreamOptions>) -> Value {
    let captured: Arc<Mutex<Option<Value>>> = Arc::default();
    let capture = captured.clone();

    let mut payload_capture_model = model.clone();
    payload_capture_model.base_url = "http://127.0.0.1:9".to_owned();

    let mut options = options.unwrap_or_default();
    options.api_key = Some("fake-key".to_owned());
    options.on_payload = Some(Arc::new(move |payload, _model| {
        *capture.lock() = Some(payload);
        Box::pin(async { Err("payload captured".into()) })
    }));
    stream_simple(
        &payload_capture_model,
        &normalize_context(&make_payload_capture_context()),
        Some(options),
    )
    .result()
    .await;

    let payload = captured.lock().take();
    payload.expect("Expected payload to be captured before request failure")
}

/// `RunResult`.
struct RunResult {
    thinking_event_count: usize,
    thinking_char_count: usize,
    text: String,
    content_types: Vec<&'static str>,
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

fn make_e2e_context() -> Context {
    serde_json::from_value(json!({
        "systemPrompt": "You are a precise assistant. Follow the requested output format exactly.",
        "messages": [
            {
                "role": "user",
                "content": "Before replying, carefully solve 36863 * 5279 internally. Then reply with the word pong repeated exactly 40 times, separated by single spaces. Do not add any other text.",
                "timestamp": now(),
            },
        ],
    }))
    .unwrap()
}

fn count_pongs(text: &str) -> usize {
    Regex::new(r"(?i)\bpong\b").unwrap().find_iter(text).count()
}

async fn run_without_reasoning(model: &Model) -> RunResult {
    let mut options = SimpleStreamOptions::default();
    options.base.temperature = Some(0.0);
    options.base.max_tokens = Some(160.0);
    options.base.api_key = get_env_api_key(&model.provider, None);
    let s = stream_simple(
        model,
        &normalize_context(&make_e2e_context()),
        Some(options),
    );

    let mut thinking_event_count = 0;
    let mut thinking_char_count = 0;

    let mut events = s.iter();
    while let Some(event) = events.next().await {
        match event {
            AssistantMessageEvent::ThinkingStart { .. }
            | AssistantMessageEvent::ThinkingEnd { .. } => {
                thinking_event_count += 1;
            }
            AssistantMessageEvent::ThinkingDelta { delta, .. } => {
                thinking_event_count += 1;
                thinking_char_count += pi_js::utf16_len(&delta);
            }
            _ => {}
        }
    }

    let response = s.result().await;
    assert_eq!(
        response.stop_reason,
        StopReason::Stop,
        "{:?}",
        response.error_message
    );

    let text = response
        .content
        .iter()
        .filter_map(|block| match block {
            AssistantContent::Text(text) => Some(text.text.to_string()),
            _ => None,
        })
        .collect::<String>()
        .trim()
        .to_owned();

    RunResult {
        thinking_event_count,
        thinking_char_count,
        text,
        content_types: response
            .content
            .iter()
            .map(|block| match block {
                AssistantContent::Text(_) => "text",
                AssistantContent::Thinking(_) => "thinking",
                AssistantContent::ToolCall(_) => "toolCall",
                AssistantContent::Unknown(_) => "unknown",
            })
            .collect(),
    }
}

mod anthropic_thinking_disable_payload {
    use super::*;

    #[tokio::test]
    async fn sends_thinking_type_disabled_for_budget_based_reasoning_models_when_thinking_is_off() {
        let _env = lock_env_async().await;
        let payload = capture_payload(&get_model("anthropic", "claude-haiku-4-5"), None).await;

        assert_eq!(payload["thinking"], json!({ "type": "disabled" }));
        assert!(payload.get("output_config").is_none());
    }

    #[tokio::test]
    async fn sends_thinking_type_disabled_for_adaptive_reasoning_models_when_thinking_is_off() {
        let _env = lock_env_async().await;
        let payload = capture_payload(&get_model("anthropic", "claude-opus-4-6"), None).await;

        assert_eq!(payload["thinking"], json!({ "type": "disabled" }));
        assert!(payload.get("output_config").is_none());
    }

    #[tokio::test]
    async fn sends_thinking_type_disabled_for_claude_opus_4_8_when_thinking_is_off() {
        let _env = lock_env_async().await;
        let payload = capture_payload(&get_model("anthropic", "claude-opus-4-8"), None).await;

        assert_eq!(payload["thinking"], json!({ "type": "disabled" }));
        assert!(payload.get("output_config").is_none());
    }

    #[tokio::test]
    async fn omits_thinking_type_disabled_for_claude_fable_5_when_thinking_is_off() {
        let _env = lock_env_async().await;
        let payload = capture_payload(&get_model("anthropic", "claude-fable-5"), None).await;

        assert!(payload.get("thinking").is_none());
        assert!(payload.get("output_config").is_none());
    }

    #[tokio::test]
    async fn uses_adaptive_thinking_for_claude_opus_4_8_when_reasoning_is_enabled() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-opus-4-8"),
            Some(reasoning(ThinkingLevel::High)),
        )
        .await;

        assert_eq!(
            payload["thinking"],
            json!({ "type": "adaptive", "display": "summarized" })
        );
        assert_eq!(payload["output_config"], json!({ "effort": "high" }));
    }

    #[tokio::test]
    async fn uses_adaptive_thinking_for_claude_sonnet_5_when_reasoning_is_enabled() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-sonnet-5"),
            Some(reasoning(ThinkingLevel::High)),
        )
        .await;

        assert_eq!(
            payload["thinking"],
            json!({ "type": "adaptive", "display": "summarized" })
        );
        assert_eq!(payload["output_config"], json!({ "effort": "high" }));
    }

    #[tokio::test]
    async fn maps_xhigh_reasoning_to_effort_xhigh_for_claude_opus_4_8() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-opus-4-8"),
            Some(reasoning(ThinkingLevel::Xhigh)),
        )
        .await;

        assert_eq!(
            payload["thinking"],
            json!({ "type": "adaptive", "display": "summarized" })
        );
        assert_eq!(payload["output_config"], json!({ "effort": "xhigh" }));
    }
}

mod anthropic_thinking_disable_e2e {
    use super::*;

    // Upstream: `{ retry: 2, timeout: 30000 }`.
    #[tokio::test]
    #[ignore = "credentials: ANTHROPIC_API_KEY; checks the live API sends no thinking, which no fixture can; the payload cases cover the request"]
    async fn disables_thinking_for_claude_reasoning_models() {
        let _env = lock_env_async().await;
        let result = run_without_reasoning(&get_model("anthropic", "claude-haiku-4-5")).await;

        assert_eq!(result.thinking_event_count, 0);
        assert_eq!(result.thinking_char_count, 0);
        assert!(!result.content_types.contains(&"thinking"));
        assert!(count_pongs(&result.text) >= 35);
    }
}
