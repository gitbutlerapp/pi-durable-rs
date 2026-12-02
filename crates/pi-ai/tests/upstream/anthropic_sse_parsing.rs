//! Port of packages/ai/test/anthropic-sse-parsing.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - There is no Anthropic SDK client to inject (api/anthropic_messages.rs, deviations). `createFakeAnthropicClient`
//!   is a `fetch` that answers every request with the given SSE body, and the options carry an API key, which an
//!   injected client upstream does not need. The fake clients that read `params.stream` and `params.betas` read the
//!   request the port sends instead: `stream` from its JSON body and the betas from its `anthropic-beta` header.
//! - `getModel` from compat.ts is `get_builtin_model` of providers/all.rs.

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::api::transform_messages::transform_messages;
use pi_ai::providers::all::get_builtin_model;
use pi_ai::types::{
    AssistantContent, Context, FetchFunction, Message, Model, OnPayload, OnProviderStreamEvent,
    StopReason, TranscriptContext,
};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

struct SseEvent {
    event: String,
    data: String,
}

fn sse_event(event: &str, data: Value) -> SseEvent {
    SseEvent {
        event: event.to_owned(),
        data: pi_js::stringify(&data),
    }
}

/// The body of `createSseResponse(events)`.
fn create_sse_response(events: &[SseEvent]) -> String {
    events
        .iter()
        .map(|SseEvent { event, data }| format!("event: {event}\ndata: {data}\n"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn sse_response(body: &str) -> reqwest::Response {
    http::Response::builder()
        .status(200)
        .header("content-type", "text/event-stream")
        .body(body.to_owned())
        .unwrap()
        .into()
}

fn minimal_anthropic_events() -> Vec<SseEvent> {
    vec![
        sse_event(
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_test",
                    "usage": {
                        "input_tokens": 12,
                        "output_tokens": 0,
                        "cache_read_input_tokens": 0,
                        "cache_creation_input_tokens": 0,
                    },
                },
            }),
        ),
        sse_event(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": { "type": "text", "text": "" },
            }),
        ),
        sse_event(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": { "type": "text_delta", "text": "Hello" },
            }),
        ),
        sse_event(
            "content_block_stop",
            json!({ "type": "content_block_stop", "index": 0 }),
        ),
        sse_event(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": { "stop_reason": "end_turn" },
                "usage": {
                    "input_tokens": 12,
                    "output_tokens": 5,
                    "cache_read_input_tokens": 0,
                    "cache_creation_input_tokens": 0,
                },
            }),
        ),
        sse_event("message_stop", json!({ "type": "message_stop" })),
    ]
}

/// `createFakeAnthropicClient(response)`: a fetch that answers with `body`.
fn create_fake_anthropic_client(body: String) -> FetchFunction {
    create_inspecting_client(body, |_| {})
}

/// A fake client whose `create` sees the request before it answers with `body`.
fn create_inspecting_client(
    body: String,
    inspect: impl Fn(&reqwest::Request) + Send + Sync + 'static,
) -> FetchFunction {
    Arc::new(move |request| {
        inspect(&request);
        let response = sse_response(&body);
        async move { Ok(response) }.boxed()
    })
}

fn request_json(request: &reqwest::Request) -> Value {
    serde_json::from_slice(request.body().and_then(|body| body.as_bytes()).unwrap()).unwrap()
}

/// `params.betas`: the request's `anthropic-beta` header.
fn request_betas(request: &reqwest::Request) -> Option<Vec<String>> {
    request.headers().get("anthropic-beta").map(|value| {
        value
            .to_str()
            .unwrap()
            .split(',')
            .map(str::to_owned)
            .collect()
    })
}

fn options(fetch: FetchFunction) -> AnthropicOptions {
    let mut options = AnthropicOptions::default();
    options.base.api_key = Some("test-key".to_owned());
    options.base.fetch = Some(fetch);
    options
}

fn get_model(provider: &str, id: &str) -> Model {
    get_builtin_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

fn context_of(value: Value) -> TranscriptContext {
    normalize_context(&serde_json::from_value::<Context>(value).unwrap())
}

fn hello_context() -> TranscriptContext {
    context_of(json!({ "messages": [{ "role": "user", "content": "Hello", "timestamp": 1 }] }))
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

fn to_json<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap()
}

/// `createResponseModelSseResponse(model, contentBlock)`.
fn create_response_model_sse_response(model: &str, content_block: Value) -> String {
    create_sse_response(&[
        sse_event(
            "message_start",
            json!({
                "type": "message_start",
                "message": { "id": "msg_response_model", "model": model, "usage": { "input_tokens": 100, "output_tokens": 0 } },
            }),
        ),
        sse_event(
            "content_block_start",
            json!({ "type": "content_block_start", "index": 0, "content_block": content_block }),
        ),
        sse_event(
            "content_block_stop",
            json!({ "type": "content_block_stop", "index": 0 }),
        ),
        sse_event(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": { "stop_reason": "end_turn" },
                "usage": { "input_tokens": 100, "output_tokens": 20 },
            }),
        ),
        sse_event("message_stop", json!({ "type": "message_stop" })),
    ])
}

fn assert_close(actual: f64, expected: f64, digits: i32) {
    assert!(
        (actual - expected).abs() < 10f64.powi(-digits) / 2.0,
        "{actual} is not close to {expected}"
    );
}

mod anthropic_raw_sse_parsing {
    use super::*;

    #[tokio::test]
    async fn forwards_parsed_provider_stream_events_in_order() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-haiku-4-5");
        let provider_events = Arc::new(Mutex::new(Vec::<Value>::new()));
        let event_models = Arc::new(Mutex::new(Vec::<Model>::new()));
        let mut options = options(create_fake_anthropic_client(create_sse_response(
            &minimal_anthropic_events(),
        )));
        let (events, models) = (provider_events.clone(), event_models.clone());
        let on_event: OnProviderStreamEvent = Arc::new(move |event, event_model| {
            let (events, models) = (events.clone(), models.clone());
            let event_model = event_model.clone();
            async move {
                tokio::task::yield_now().await;
                events.lock().push(event.into_inner());
                models.lock().push(event_model);
                Ok(())
            }
            .boxed()
        });
        options.base.on_provider_stream_event = Some(on_event);
        let result = stream_anthropic(&model, &hello_context(), Some(options))
            .result()
            .await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(
            provider_events
                .lock()
                .iter()
                .map(|event| event["type"].clone())
                .collect::<Vec<_>>(),
            vec![
                "message_start",
                "content_block_start",
                "content_block_delta",
                "content_block_stop",
                "message_delta",
                "message_stop",
            ]
        );
        assert_eq!(*event_models.lock(), vec![model.clone(); 6]);
    }

    // Regression test for #9980.
    #[tokio::test]
    async fn uses_the_total_reported_by_openrouter_s_anthropic_messages_endpoint() {
        let _env = lock_env_async().await;
        let mut events = minimal_anthropic_events();
        let mut delta: Value = serde_json::from_str(&events[4].data).unwrap();
        // These fields were captured from a production OpenRouter stream even though its
        // MessagesDeltaEvent OpenAPI schema and the Anthropic SDK omit them.
        let usage = delta["usage"].as_object_mut().unwrap();
        usage.insert("cost".into(), json!(0.004));
        usage.insert("is_byok".into(), json!(false));
        usage.insert(
            "cost_details".into(),
            json!({ "upstream_inference_cost": 0.003 }),
        );
        events[4].data = pi_js::stringify(&delta);

        let mut model = get_model("openrouter", "anthropic/claude-haiku-4.5");
        model.provider = "openrouter-work".into();
        let result = stream_anthropic(
            &model,
            &hello_context(),
            Some(options(create_fake_anthropic_client(create_sse_response(
                &events,
            )))),
        )
        .result()
        .await;

        assert_eq!(result.usage.cost.total, 0.004);
        assert_eq!(result.usage.cost.total_from_provider, Some(true));
        assert_ne!(
            result.usage.cost.input
                + result.usage.cost.output
                + result.usage.cost.cache_read
                + result.usage.cost.cache_write,
            result.usage.cost.total
        );
    }

    #[tokio::test]
    async fn keeps_signed_thinking_replayable_when_a_proxy_relabels_the_model() {
        let _env = lock_env_async().await;
        // Regression test for earendil-works/pi#9188.
        let model = get_model("anthropic", "claude-opus-5");
        let response_model = "kimi-for-coding";
        let initial_context = hello_context();
        let first = stream_anthropic(
            &model,
            &initial_context,
            Some(options(create_fake_anthropic_client(
                create_response_model_sse_response(
                    response_model,
                    json!({ "type": "thinking", "thinking": "reasoning", "signature": "signature" }),
                ),
            ))),
        )
        .result()
        .await;

        assert_eq!(first.model, model.id);
        assert_eq!(first.response_model.as_deref(), Some(response_model));

        let mut messages = initial_context.messages.clone();
        messages.push(Message::Assistant(first));
        let transformed = transform_messages(&messages, &model, None);
        let replayed_assistant = transformed.iter().find_map(|message| match message {
            Message::Assistant(message) => Some(message),
            _ => None,
        });
        assert_eq!(
            replayed_assistant.map(|message| to_json(&message.content)),
            Some(json!([
                { "type": "thinking", "thinking": "reasoning", "thinkingSignature": "signature" },
            ]))
        );
    }

    #[tokio::test]
    async fn uses_a_returned_fallback_model_for_cost_attribution() {
        let _env = lock_env_async().await;
        let fallback_model = "fallback-model";
        let mut model = to_json(&get_model("anthropic", "claude-opus-5"));
        model["compat"] = json!({
            "allowedFallbackModels": [
                {
                    "provider": "anthropic",
                    "model": fallback_model,
                    "cost": { "input": 3, "output": 5, "cacheRead": 0, "cacheWrite": 0 },
                },
            ],
        });
        let model: Model = serde_json::from_value(model).unwrap();
        let result = stream_anthropic(
            &model,
            &hello_context(),
            Some(options(create_fake_anthropic_client(
                create_response_model_sse_response(
                    fallback_model,
                    json!({ "type": "text", "text": "done" }),
                ),
            ))),
        )
        .result()
        .await;

        assert_eq!(result.model, model.id);
        assert_eq!(result.response_model.as_deref(), Some(fallback_model));
        assert_close(result.usage.cost.input, 0.0003, 10);
        assert_close(result.usage.cost.output, 0.0001, 10);
    }

    #[tokio::test]
    async fn fails_safely_when_anthropic_falls_back_after_output_begins() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-opus-5");
        let response = create_sse_response(&[
            sse_event(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg_fallback",
                        "model": "claude-opus-5",
                        "usage": { "input_tokens": 1, "output_tokens": 0 },
                    },
                }),
            ),
            sse_event(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": { "type": "text", "text": "partial" },
                }),
            ),
            sse_event(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse_event(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 1,
                    "content_block": {
                        "type": "fallback",
                        "from": { "model": "claude-opus-5" },
                        "to": { "model": "claude-opus-4-8" },
                    },
                }),
            ),
        ]);

        let result = stream_anthropic(
            &model,
            &hello_context(),
            Some(options(create_fake_anthropic_client(response))),
        )
        .result()
        .await;

        assert_eq!(result.stop_reason, StopReason::Error);
        assert!(
            result
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains("unsupported mid-output model fallback"),
            "{:?}",
            result.error_message
        );
    }

    #[tokio::test]
    async fn forces_streaming_after_an_onpayload_replacement() {
        let _env = lock_env_async().await;
        let streaming = Arc::new(Mutex::new(None::<Value>));
        let seen = streaming.clone();
        let client = create_inspecting_client(
            create_sse_response(&minimal_anthropic_events()),
            move |request| *seen.lock() = request_json(request).get("stream").cloned(),
        );
        let mut options = options(client);
        let on_payload: OnPayload<Model> = Arc::new(|payload, _model| {
            let mut payload = payload;
            payload["stream"] = json!(false);
            async move { Ok(Some(payload)) }.boxed()
        });
        options.base.on_payload = Some(on_payload);

        stream_anthropic(
            &get_model("anthropic", "claude-fable-5-1"),
            &hello_context(),
            Some(options),
        )
        .result()
        .await;

        assert_eq!(*streaming.lock(), Some(json!(true)));
    }

    #[tokio::test]
    async fn omits_the_interleaved_thinking_beta_when_thinking_is_disabled() {
        let _env = lock_env_async().await;
        let beta_features = Arc::new(Mutex::new(None::<Vec<String>>));
        let seen = beta_features.clone();
        let client = create_inspecting_client(
            create_sse_response(&minimal_anthropic_events()),
            move |request| *seen.lock() = request_betas(request),
        );
        let mut options = options(client);
        options.thinking_enabled = Some(false);

        stream_anthropic(
            &get_model("openrouter", "anthropic/claude-haiku-4.5"),
            &hello_context(),
            Some(options),
        )
        .result()
        .await;

        assert!(
            !beta_features
                .lock()
                .clone()
                .unwrap_or_default()
                .contains(&"interleaved-thinking-2025-05-14".to_owned())
        );
    }

    #[tokio::test]
    async fn passes_managed_beta_features_to_injected_clients() {
        let _env = lock_env_async().await;
        let beta_features = Arc::new(Mutex::new(None::<Vec<String>>));
        let seen = beta_features.clone();
        let client = create_inspecting_client(
            create_sse_response(&minimal_anthropic_events()),
            move |request| *seen.lock() = request_betas(request),
        );

        let result = stream_anthropic(
            &get_model("anthropic", "claude-fable-5-1"),
            &hello_context(),
            Some(options(client)),
        )
        .result()
        .await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        let betas = beta_features.lock().clone().unwrap_or_default();
        assert!(
            betas.contains(&"mid-conversation-output-config-2026-07-01".to_owned()),
            "{betas:?}"
        );
        assert!(
            betas.contains(&"thinking-binding-controls-2026-08-01".to_owned()),
            "{betas:?}"
        );
    }

    #[tokio::test]
    async fn uses_the_serving_model_input_transformations_from_the_final_stream_event() {
        let _env = lock_env_async().await;
        let mut events = minimal_anthropic_events();
        events[0].data = pi_js::stringify(&json!({
            "type": "message_start",
            "message": {
                "id": "msg_transformations",
                "model": "claude-fable-5-1",
                "usage": { "input_tokens": 12, "output_tokens": 0 },
                "input_transformations": [
                    { "type": "thinking_dropped", "path": "messages.1.content.0", "reason": "prefix_binding_mismatch" },
                ],
            },
        }));
        let mut delta: Value = serde_json::from_str(&events[4].data).unwrap();
        delta["input_transformations"] = json!([
            { "type": "thinking_dropped", "path": "messages.3.content.0", "reason": "model_binding_mismatch" },
        ]);
        events[4].data = pi_js::stringify(&delta);

        let result = stream_anthropic(
            &get_model("anthropic", "claude-fable-5-1"),
            &hello_context(),
            Some(options(create_fake_anthropic_client(create_sse_response(
                &events,
            )))),
        )
        .result()
        .await;

        let diagnostics = result.diagnostics.expect("diagnostics");
        assert_eq!(diagnostics.len(), 1);
        // `timestamp: expect.any(Number)`.
        assert!(diagnostics[0].timestamp.is_finite());
        let mut diagnostic = to_json(&diagnostics[0]);
        diagnostic.as_object_mut().unwrap().remove("timestamp");
        assert_eq!(
            diagnostic,
            json!({
                "type": "anthropic_input_transformations",
                "details": {
                    "transformations": [
                        {
                            "type": "thinking_dropped",
                            "path": "messages.3.content.0",
                            "reason": "model_binding_mismatch",
                        },
                    ],
                },
            })
        );
    }

    #[tokio::test]
    async fn repairs_malformed_sse_json_and_malformed_streamed_tool_json() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-haiku-4-5");
        let context = context_of(json!({
            "messages": [{ "role": "user", "content": "Use the edit tool.", "timestamp": now() }],
            "tools": [
                {
                    "name": "edit",
                    "description": "Edit a file.",
                    "parameters": {
                        "type": "object",
                        "properties": { "path": { "type": "string" }, "text": { "type": "string" } },
                        "required": ["path", "text"],
                    },
                },
            ],
        }));

        // String.raw, with a literal tab between col1 and col2.
        let malformed_tool_json_delta = concat!(
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"A\H\",\"text\":\"col1"#,
            "\t",
            r#"col2\"}"}}"#
        );

        let response = create_sse_response(&[
            sse_event(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg_test",
                        "usage": {
                            "input_tokens": 12,
                            "output_tokens": 0,
                            "cache_read_input_tokens": 0,
                            "cache_creation_input_tokens": 0,
                        },
                    },
                }),
            ),
            sse_event(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_test",
                        "name": "edit",
                        "input": {},
                    },
                }),
            ),
            SseEvent {
                event: "content_block_delta".to_owned(),
                data: malformed_tool_json_delta.to_owned(),
            },
            sse_event(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse_event(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "tool_use" },
                    "usage": {
                        "input_tokens": 12,
                        "output_tokens": 5,
                        "cache_read_input_tokens": 0,
                        "cache_creation_input_tokens": 0,
                    },
                }),
            ),
            sse_event("message_stop", json!({ "type": "message_stop" })),
        ]);

        let stream = stream_anthropic(
            &model,
            &context,
            Some(options(create_fake_anthropic_client(response))),
        );
        let result = stream.result().await;

        assert_eq!(result.stop_reason, StopReason::ToolUse);
        assert_eq!(result.error_message, None);

        let tool_call = result.content.iter().find_map(|block| match block {
            AssistantContent::ToolCall(tool_call) => Some(tool_call),
            _ => None,
        });
        let tool_call = tool_call.expect("a tool call");
        assert_eq!(
            tool_call.arguments.to_value(),
            json!({ "path": "A\\H", "text": "col1\tcol2" })
        );
    }

    #[tokio::test]
    async fn preserves_content_from_content_block_start_events() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-haiku-4-5");
        let context = context_of(json!({
            "messages": [{ "role": "user", "content": "Say hello.", "timestamp": now() }],
        }));
        let response = create_sse_response(&[
            sse_event(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg_initial_content",
                        "usage": {
                            "input_tokens": 12,
                            "output_tokens": 0,
                            "cache_read_input_tokens": 0,
                            "cache_creation_input_tokens": 0,
                        },
                    },
                }),
            ),
            sse_event(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": { "type": "text", "text": "Initial text" },
                }),
            ),
            sse_event(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": { "type": "text_delta", "text": " plus delta" },
                }),
            ),
            sse_event(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse_event(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 1,
                    "content_block": {
                        "type": "thinking",
                        "thinking": "Initial thinking",
                        "signature": "initial signature",
                    },
                }),
            ),
            sse_event(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 1,
                    "delta": { "type": "thinking_delta", "thinking": " plus delta" },
                }),
            ),
            sse_event(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 1,
                    "delta": { "type": "signature_delta", "signature": " plus delta" },
                }),
            ),
            sse_event(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 1 }),
            ),
            sse_event(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "end_turn" },
                    "usage": {
                        "input_tokens": 12,
                        "output_tokens": 5,
                        "cache_read_input_tokens": 0,
                        "cache_creation_input_tokens": 0,
                    },
                }),
            ),
            sse_event("message_stop", json!({ "type": "message_stop" })),
        ]);

        let stream = stream_anthropic(
            &model,
            &context,
            Some(options(create_fake_anthropic_client(response))),
        );
        let result = stream.result().await;

        assert_eq!(
            to_json(&result.content),
            json!([
                { "type": "text", "text": "Initial text plus delta" },
                {
                    "type": "thinking",
                    "thinking": "Initial thinking plus delta",
                    "thinkingSignature": "initial signature plus delta",
                },
            ])
        );
    }

    #[tokio::test]
    async fn preserves_refusal_stop_details_from_message_delta() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-fable-5");
        let context = context_of(json!({
            "messages": [{ "role": "user", "content": "blocked request", "timestamp": now() }],
        }));
        let explanation = "This request triggered restrictions on violative cyber content and was blocked under Anthropic's Usage Policy. To learn more, provide feedback, or request an exemption based on how you use Claude, visit our help center: https://support.claude.com/en/articles/14604842-real-time-cyber-safeguards-on-claude.";
        let response = create_sse_response(&[
            sse_event(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg_01XFUDYJgAACzvnptvVoYEL",
                        "usage": {
                            "input_tokens": 412,
                            "output_tokens": 0,
                            "cache_read_input_tokens": 0,
                            "cache_creation_input_tokens": 0,
                        },
                    },
                }),
            ),
            sse_event(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": {
                        "stop_reason": "refusal",
                        "stop_details": {
                            "type": "refusal",
                            "category": "cyber",
                            "explanation": explanation,
                        },
                    },
                    "usage": {
                        "input_tokens": 412,
                        "output_tokens": 0,
                        "cache_read_input_tokens": 0,
                        "cache_creation_input_tokens": 0,
                    },
                }),
            ),
            sse_event("message_stop", json!({ "type": "message_stop" })),
        ]);

        let stream = stream_anthropic(
            &model,
            &context,
            Some(options(create_fake_anthropic_client(response))),
        );
        let result = stream.result().await;

        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(result.raw_stop_reason.as_deref(), Some("refusal"));
        assert_eq!(result.error_message.as_deref(), Some(explanation));
    }

    #[tokio::test]
    async fn preserves_sensitive_stop_reasons_with_a_descriptive_error_message() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-haiku-4-5");
        let context = context_of(json!({
            "messages": [{ "role": "user", "content": "blocked request", "timestamp": now() }],
        }));
        let response = create_sse_response(&[
            sse_event(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg_sensitive",
                        "usage": {
                            "input_tokens": 12,
                            "output_tokens": 0,
                            "cache_read_input_tokens": 0,
                            "cache_creation_input_tokens": 0,
                        },
                    },
                }),
            ),
            sse_event(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "sensitive" },
                    "usage": {
                        "input_tokens": 12,
                        "output_tokens": 0,
                        "cache_read_input_tokens": 0,
                        "cache_creation_input_tokens": 0,
                    },
                }),
            ),
            sse_event("message_stop", json!({ "type": "message_stop" })),
        ]);

        let stream = stream_anthropic(
            &model,
            &context,
            Some(options(create_fake_anthropic_client(response))),
        );
        let result = stream.result().await;

        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(result.raw_stop_reason.as_deref(), Some("sensitive"));
        assert_eq!(
            result.error_message.as_deref(),
            Some("Provider stopped with: sensitive")
        );
    }

    #[tokio::test]
    async fn treats_message_delta_without_usage_as_a_no_op_for_usage_accumulation() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-haiku-4-5");
        let context = context_of(json!({
            "messages": [{ "role": "user", "content": "Say hello.", "timestamp": now() }],
        }));
        let events: Vec<SseEvent> = minimal_anthropic_events()
            .into_iter()
            .map(|event| {
                if event.event == "message_delta" {
                    sse_event(
                        "message_delta",
                        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" } }),
                    )
                } else {
                    event
                }
            })
            .collect();
        let response = create_sse_response(&events);

        let stream = stream_anthropic(
            &model,
            &context,
            Some(options(create_fake_anthropic_client(response))),
        );
        let result = stream.result().await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(result.error_message, None);
        assert_eq!(
            to_json(&result.content),
            json!([{ "type": "text", "text": "Hello" }])
        );
        assert_eq!(result.usage.input, 12.0);
        assert_eq!(result.usage.total_tokens, 12.0);
    }

    #[tokio::test]
    async fn ignores_unknown_sse_events_after_message_stop() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-haiku-4-5");
        let context = context_of(json!({
            "messages": [{ "role": "user", "content": "Say hello.", "timestamp": now() }],
        }));
        let mut events = minimal_anthropic_events();
        events.push(SseEvent {
            event: "done".to_owned(),
            data: "[DONE]".to_owned(),
        });
        events.push(SseEvent {
            event: "proxy.stats".to_owned(),
            data: "not json".to_owned(),
        });
        let response = create_sse_response(&events);

        let stream = stream_anthropic(
            &model,
            &context,
            Some(options(create_fake_anthropic_client(response))),
        );
        let result = stream.result().await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(result.error_message, None);
        assert_eq!(
            to_json(&result.content),
            json!([{ "type": "text", "text": "Hello" }])
        );
    }
}
