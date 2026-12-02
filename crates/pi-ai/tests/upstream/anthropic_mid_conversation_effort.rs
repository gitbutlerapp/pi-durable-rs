//! Port of packages/ai/test/anthropic-mid-conversation-effort.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getModel` and `normalizeContext` from compat.ts are `get_builtin_model` of providers/all.rs and
//!   `normalize_context` of utils/transcript.rs.
//! - `stream` with `AnthropicOptions` is `stream_anthropic`.
//! - `it.each` cases are one test per row, named after the row.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::providers::all::get_builtin_model;
use pi_ai::providers::model_schema::CacheRetention;
use pi_ai::types::{AssistantMessage, Context, FetchFunction, Model, StopReason};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn managed_model_json(provider: &str) -> Value {
    json!({
        "id": "claude-fable-5-1",
        "name": "Claude Fable 5.1",
        "api": "anthropic-messages",
        "provider": provider,
        "baseUrl": "http://127.0.0.1:9",
        "reasoning": true,
        "thinkingLevelMap": { "off": null, "minimal": "low", "low": "low", "medium": "medium", "high": "high", "max": "max" },
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200000,
        "maxTokens": 32000,
        "compat": { "forceAdaptiveThinking": true, "supportsMidConvoEffort": true },
    })
}

fn managed_model() -> Model {
    serde_json::from_value(managed_model_json("anthropic")).unwrap()
}

fn assistant(model: &Model, level: Option<&str>) -> Value {
    let mut message = json!({
        "role": "assistant",
        "content": [
            { "type": "thinking", "thinking": "reasoning", "thinkingSignature": "signature" },
            { "type": "text", "text": "answer" },
        ],
        "api": "anthropic-messages",
        "provider": model.provider,
        "model": model.id,
    });
    if let Some(level) = level {
        message["providerThinkingLevel"] = json!(level);
    }
    let fields = json!({
        "usage": {
            "input": 0,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        },
        "stopReason": "stop",
        "timestamp": 1,
    });
    message
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    message
}

/// `Pick<AnthropicOptions, "effort" | "thinkingEnabled">`.
#[derive(Default)]
struct CaptureOptions {
    effort: Option<&'static str>,
    thinking_enabled: Option<bool>,
}

fn effort(effort: &'static str) -> CaptureOptions {
    CaptureOptions {
        effort: Some(effort),
        ..CaptureOptions::default()
    }
}

struct Captured {
    payload: Value,
    message: AssistantMessage,
}

async fn capture(model: &Model, context: Value, options: CaptureOptions) -> Captured {
    let context: Context = serde_json::from_value(context).unwrap();
    let payload: Arc<Mutex<Option<Value>>> = Arc::default();
    let capture = payload.clone();
    let mut stream_options = AnthropicOptions {
        thinking_enabled: Some(options.thinking_enabled.unwrap_or(true)),
        effort: options.effort.map(str::to_owned),
        ..AnthropicOptions::default()
    };
    stream_options.base.api_key = Some("test-key".to_owned());
    stream_options.base.cache_retention = Some(CacheRetention::None);
    stream_options.base.on_payload = Some(Arc::new(move |value, _model| {
        *capture.lock() = Some(value);
        Box::pin(async { Err("payload captured".into()) })
    }));
    let message = stream_anthropic(model, &normalize_context(&context), Some(stream_options))
        .result()
        .await;
    let payload = payload.lock().take().expect("Expected payload capture");
    Captured { payload, message }
}

fn user(text: &str, timestamp: u64) -> Value {
    json!({ "role": "user", "content": text, "timestamp": timestamp })
}

fn messages(payload: &Value) -> &Vec<Value> {
    payload["messages"].as_array().unwrap()
}

fn effort_messages(payload: &Value) -> Vec<Value> {
    messages(payload)
        .iter()
        .filter(|message| message["role"] == "system")
        .cloned()
        .collect()
}

fn get_model(provider: &str, id: &str) -> Model {
    get_builtin_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

/// `model.compat?.<key>`.
fn compat<'a>(model: &'a Model, key: &str) -> Option<&'a Value> {
    model.compat.as_ref().and_then(|compat| compat.get(key))
}

/// `model.thinkingLevelMap?.off === null`.
fn off_is_null(model: &Model) -> bool {
    model
        .thinking_level_map
        .as_ref()
        .is_some_and(|map| map.off == Some(None))
}

mod anthropic_mid_conversation_effort {
    use super::*;

    #[tokio::test]
    async fn reconstructs_an_exact_historical_marker_prefix_and_appends_the_current_marker() {
        let _env = lock_env_async().await;
        let model = managed_model();
        let first = capture(
            &model,
            json!({ "messages": [user("one", 1)] }),
            effort("low"),
        )
        .await;
        let second = capture(
            &model,
            json!({ "messages": [user("one", 1), assistant(&model, Some("low")), user("two", 2)] }),
            effort("high"),
        )
        .await;

        assert_eq!(
            first.payload["messages"],
            json!([
                { "role": "user", "content": "one" },
                { "role": "system", "content": [], "output_config": { "effort": "low" } },
            ])
        );
        let first_messages = messages(&first.payload);
        assert_eq!(
            &messages(&second.payload)[..first_messages.len()],
            &first_messages[..]
        );
        assert_eq!(
            messages(&second.payload).last(),
            Some(&json!({
                "role": "system",
                "content": [],
                "output_config": { "effort": "high" },
            }))
        );
        assert_eq!(first.payload["output_config"], json!({ "effort": "low" }));
        assert_eq!(second.payload["output_config"], json!({ "effort": "low" }));
        assert_eq!(
            second.payload["thinking"],
            json!({
                "type": "adaptive",
                "display": "summarized",
                "block_binding": { "prefix_mismatch_behavior": "drop_block" },
            })
        );
        assert_eq!(
            first.message.provider_thinking_level.as_deref(),
            Some("low")
        );
    }

    /// `it.each(["low", "medium", "high", "xhigh", "max"])("preserves native effort %s")`.
    async fn preserves_native_effort(level: &'static str) {
        let _env = lock_env_async().await;
        let model = managed_model();
        let Captured { payload, message } = capture(
            &model,
            json!({ "messages": [user("one", 1)] }),
            effort(level),
        )
        .await;
        assert_eq!(
            effort_messages(&payload),
            vec![json!({ "role": "system", "content": [], "output_config": { "effort": level } })]
        );
        assert_eq!(message.provider_thinking_level.as_deref(), Some(level));
    }

    #[tokio::test]
    async fn preserves_native_effort_low() {
        preserves_native_effort("low").await;
    }

    #[tokio::test]
    async fn preserves_native_effort_medium() {
        preserves_native_effort("medium").await;
    }

    #[tokio::test]
    async fn preserves_native_effort_high() {
        preserves_native_effort("high").await;
    }

    #[tokio::test]
    async fn preserves_native_effort_xhigh() {
        preserves_native_effort("xhigh").await;
    }

    #[tokio::test]
    async fn preserves_native_effort_max() {
        preserves_native_effort("max").await;
    }

    #[tokio::test]
    async fn defaults_omitted_effort_to_high_and_still_enables_drop_block() {
        let _env = lock_env_async().await;
        let Captured { payload, message } = capture(
            &managed_model(),
            json!({ "messages": [user("one", 1)] }),
            CaptureOptions::default(),
        )
        .await;
        assert_eq!(
            messages(&payload).last(),
            Some(&json!({
                "role": "system",
                "content": [],
                "output_config": { "effort": "high" },
            }))
        );
        assert_eq!(
            payload["thinking"]["block_binding"]["prefix_mismatch_behavior"],
            "drop_block"
        );
        assert_eq!(message.provider_thinking_level.as_deref(), Some("high"));
    }

    #[tokio::test]
    async fn does_not_invent_markers_for_legacy_or_other_provider_assistants() {
        let _env = lock_env_async().await;
        let model = managed_model();
        let legacy = assistant(&model, None);
        let mut other_provider = assistant(&model, Some("low"));
        other_provider["provider"] = json!("other-provider");
        let Captured { payload, .. } = capture(
            &model,
            json!({
                "messages": [user("one", 1), legacy, user("two", 2), other_provider, user("three", 3)],
            }),
            effort("medium"),
        )
        .await;
        assert_eq!(
            effort_messages(&payload),
            vec![
                json!({ "role": "system", "content": [], "output_config": { "effort": "medium" } })
            ]
        );
    }

    #[tokio::test]
    async fn sends_plain_disabled_thinking_without_effort_when_off_is_supported() {
        let _env = lock_env_async().await;
        let mut model_json = managed_model_json("anthropic");
        model_json["thinkingLevelMap"] = json!({ "minimal": null, "low": "low", "medium": "medium", "high": "high", "max": "max" });
        let model: Model = serde_json::from_value(model_json).unwrap();
        // Anthropic rejects block_binding with disabled thinking, and rejects effort markers
        // that change level (here low, then medium) while thinking is disabled.
        let Captured { payload, message } = capture(
            &model,
            json!({
                "messages": [
                    user("one", 1),
                    assistant(&model, Some("low")),
                    user("two", 2),
                    assistant(&model, Some("medium")),
                    user("three", 3),
                ],
            }),
            CaptureOptions {
                thinking_enabled: Some(false),
                ..CaptureOptions::default()
            },
        )
        .await;
        assert_eq!(payload["thinking"], json!({ "type": "disabled" }));
        assert!(payload.get("output_config").is_none());
        assert_eq!(effort_messages(&payload), Vec::<Value>::new());
        assert_eq!(message.provider_thinking_level, None);
    }

    #[tokio::test]
    async fn keeps_adaptive_thinking_when_off_is_unsupported() {
        let _env = lock_env_async().await;
        let Captured { payload, message } = capture(
            &managed_model(),
            json!({ "messages": [user("one", 1)] }),
            CaptureOptions {
                thinking_enabled: Some(false),
                ..CaptureOptions::default()
            },
        )
        .await;
        assert_eq!(payload["thinking"]["type"], "adaptive");
        assert_eq!(
            effort_messages(&payload),
            vec![json!({ "role": "system", "content": [], "output_config": { "effort": "high" } })]
        );
        assert_eq!(message.provider_thinking_level.as_deref(), Some("high"));
    }

    #[tokio::test]
    async fn leaves_unsupported_models_on_top_level_effort() {
        let _env = lock_env_async().await;
        let mut model = managed_model();
        model.compat = Some(
            json!({ "forceAdaptiveThinking": true })
                .as_object()
                .unwrap()
                .clone(),
        );
        let Captured { payload, message } = capture(
            &model,
            json!({ "messages": [user("one", 1)] }),
            effort("low"),
        )
        .await;
        assert_eq!(
            payload["messages"],
            json!([{ "role": "user", "content": "one" }])
        );
        assert_eq!(payload["output_config"], json!({ "effort": "low" }));
        assert_eq!(
            payload["thinking"],
            json!({ "type": "adaptive", "display": "summarized" })
        );
        assert_eq!(message.provider_thinking_level, None);
    }

    #[tokio::test]
    async fn sends_the_effort_and_binding_beta_headers() {
        let _env = lock_env_async().await;
        let beta_header: Arc<Mutex<Option<String>>> = Arc::default();
        let events = [
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_test",
                    "model": "claude-fable-5-1",
                    "usage": { "input_tokens": 1, "output_tokens": 0 },
                },
            }),
            json!({
                "type": "message_delta",
                "delta": { "stop_reason": "end_turn" },
                "usage": { "input_tokens": 1, "output_tokens": 1 },
            }),
            json!({ "type": "message_stop" }),
        ];
        let body: String = events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {}\n\n",
                    event["type"].as_str().unwrap(),
                    pi_js::stringify(event)
                )
            })
            .collect();
        let seen = beta_header.clone();
        let fetch_impl: FetchFunction = Arc::new(move |request: reqwest::Request| {
            *seen.lock() = request
                .headers()
                .get("anthropic-beta")
                .map(|value| value.to_str().unwrap().to_owned());
            let response: reqwest::Response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(body.clone())
                .unwrap()
                .into();
            async move { Ok(response) }.boxed()
        });
        let mut options = AnthropicOptions::default();
        options.base.api_key = Some("test-key".to_owned());
        options.base.cache_retention = Some(CacheRetention::None);
        options.base.fetch = Some(fetch_impl);
        let context: Context =
            serde_json::from_value(json!({ "messages": [user("one", 1)] })).unwrap();
        let result = stream_anthropic(
            &managed_model(),
            &normalize_context(&context),
            Some(options),
        )
        .result()
        .await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        let beta_header = beta_header.lock().clone().unwrap_or_default();
        assert!(beta_header.contains("mid-conversation-output-config-2026-07-01"));
        assert!(beta_header.contains("thinking-binding-controls-2026-08-01"));
    }

    #[test]
    fn generates_exact_model_and_transport_gates() {
        let direct = get_model("anthropic", "claude-fable-5-1");
        let open_router = get_model("openrouter", "anthropic/claude-fable-5.1");
        let unsupported = get_model("anthropic", "claude-opus-4-8");
        assert_eq!(
            compat(&direct, "supportsMidConvoEffort"),
            Some(&json!(true))
        );
        assert!(off_is_null(&direct));
        assert_eq!(open_router.api, "anthropic-messages");
        assert_eq!(open_router.base_url, "https://openrouter.ai/api");
        assert_eq!(
            compat(&open_router, "supportsMidConvoEffort"),
            Some(&json!(true))
        );
        assert_eq!(compat(&unsupported, "supportsMidConvoEffort"), None);
        // OpenRouter rejects configuration_update on Opus 5 but accepts it on Fable 5.1.
        assert_eq!(
            compat(
                &get_model("openrouter", "anthropic/claude-opus-5"),
                "supportsMidConvoEffort"
            ),
            None
        );
        assert_eq!(
            compat(
                &get_model("anthropic", "claude-opus-5"),
                "allowedFallbackModels"
            ),
            None
        );
    }

    #[test]
    fn supports_off_only_on_managed_models_that_accept_disabled_thinking() {
        for id in ["claude-opus-5", "claude-haiku-5-5"] {
            let model = get_model("anthropic", id);
            assert_eq!(compat(&model, "supportsMidConvoEffort"), Some(&json!(true)));
            assert!(!off_is_null(&model), "{id}");
        }
        for id in [
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "claude-fable-5-1",
            "claude-fable-5-2",
        ] {
            assert!(off_is_null(&get_model("anthropic", id)), "{id}");
        }
    }

    #[test]
    fn gates_fable_5_2_like_fable_5_1_and_keeps_only_fallbacks_that_accept_per_message_effort() {
        let direct = get_model("anthropic", "claude-fable-5-2");
        assert_eq!(
            compat(&direct, "supportsMidConvoEffort"),
            Some(&json!(true))
        );
        assert_eq!(
            compat(&direct, "supportsMidConvoSystemMessages"),
            Some(&json!(true))
        );
        let thinking_level_map =
            serde_json::to_value(direct.thinking_level_map.as_ref().unwrap()).unwrap();
        assert_eq!(thinking_level_map["xhigh"], "xhigh");
        assert_eq!(thinking_level_map["max"], "max");
        // Opus 4.8 cannot take per-message effort, so it is dropped from Fable 5.2's fallbacks.
        let fallbacks: Vec<&Value> = compat(&direct, "allowedFallbackModels")
            .and_then(Value::as_array)
            .unwrap()
            .iter()
            .map(|fallback| &fallback["model"])
            .collect();
        assert_eq!(fallbacks, vec![&json!("claude-opus-5")]);
        assert_eq!(
            compat(
                &get_model("openrouter", "anthropic/claude-fable-5.2"),
                "supportsMidConvoEffort"
            ),
            Some(&json!(true))
        );
    }
}
