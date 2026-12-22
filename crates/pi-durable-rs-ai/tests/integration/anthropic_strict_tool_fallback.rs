//! Rust runs the tests of this target in parallel in one process, so each case cleans only the sessions it used. The
//! cases hold the environment lock (env_lock.rs), which the cases that clean every session also hold.
//!
//! Table cases are one test per row, named after the row.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs_ai::api::anthropic_messages::{
    AnthropicApiError, AnthropicOptions, stream_anthropic,
};
use pi_durable_rs_ai::providers::model_schema::CacheRetention;
use pi_durable_rs_ai::session_resources::cleanup_session_resources;
use pi_durable_rs_ai::types::{
    AssistantMessage, Context, FetchFunction, Model, OnPayload, OnResponse, ProviderError,
    StopReason, Tool, TranscriptContext,
};
use pi_durable_rs_ai::utils::retry::is_retryable_assistant_error;
use pi_durable_rs_ai::utils::transcript::normalize_context;
use pi_durable_rs_js::abort::AbortController;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

const TEST_TIMEOUT: Duration = Duration::from_secs(120);

const GRAMMAR_ERROR: &str = "The compiled grammar is too large, which would cause performance issues. Simplify your tool schemas or reduce the number of strict tools.";

fn model_json() -> Value {
    json!({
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
        "compat": { "supportsStrictTools": true },
    })
}

fn model() -> Model {
    serde_json::from_value(model_json()).unwrap()
}

fn tool_json(name: &str, strict: Option<&str>) -> Value {
    let mut tool = json!({
        "name": name,
        "description": "Look up a value",
        "parameters": {
            "type": "object",
            "properties": { "value": { "type": "string" }, "optional": { "type": "number" } },
            "required": ["value"],
        },
    });
    if let Some(strict) = strict {
        tool["constrainedSampling"] = json!({ "type": "json_schema", "strict": strict });
    }
    tool
}

fn tool(name: &str, strict: Option<&str>) -> Tool {
    serde_json::from_value(tool_json(name, strict)).unwrap()
}

fn context(tools: Vec<Tool>) -> TranscriptContext {
    normalize_context(&Context {
        tools: Some(tools),
        messages: vec![
            serde_json::from_value(json!({ "role": "user", "content": "Hello", "timestamp": 1 }))
                .unwrap(),
        ],
        ..Context::default()
    })
}

fn error_response(message: &str, status: u16, r#type: &str) -> reqwest::Response {
    http::Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(pi_durable_rs_js::stringify(
            &json!({ "type": "error", "error": { "type": r#type, "message": message } }),
        ))
        .unwrap()
        .into()
}

fn grammar_error_response() -> reqwest::Response {
    error_response(GRAMMAR_ERROR, 400, "invalid_request_error")
}

fn event_stream_response(body: String) -> reqwest::Response {
    http::Response::builder()
        .header("content-type", "text/event-stream")
        .body(body)
        .unwrap()
        .into()
}

fn success_response() -> reqwest::Response {
    stopped_response("end_turn")
}

fn stopped_response(stop_reason: &str) -> reqwest::Response {
    let events = [
        json!({
            "type": "message_start",
            "message": { "id": "msg_test", "model": "claude-haiku-4-5", "usage": { "input_tokens": 10, "output_tokens": 0 } },
        }),
        json!({ "type": "message_delta", "delta": { "stop_reason": stop_reason }, "usage": { "output_tokens": 1 } }),
        json!({ "type": "message_stop" }),
    ];
    event_stream_response(
        events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {}\n\n",
                    event["type"].as_str().unwrap(),
                    pi_durable_rs_js::stringify(event)
                )
            })
            .collect(),
    )
}

struct Harness {
    payloads: Arc<Mutex<Vec<Value>>>,
    options: AnthropicOptions,
}

impl Harness {
    fn payloads(&self) -> Vec<Value> {
        self.payloads.lock().clone()
    }

    fn options_with(&self, configure: impl FnOnce(&mut AnthropicOptions)) -> AnthropicOptions {
        let mut options = self.options.clone();
        configure(&mut options);
        options
    }
}

fn harness(
    respond: impl Fn(&Value, usize) -> reqwest::Response + Send + Sync + 'static,
) -> Harness {
    let payloads = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fetch_payloads = payloads.clone();
    let fetch: FetchFunction = Arc::new(move |request: reqwest::Request| {
        let payload: Value =
            serde_json::from_slice(request.body().and_then(|body| body.as_bytes()).unwrap())
                .unwrap();
        let attempt = {
            let mut payloads = fetch_payloads.lock();
            payloads.push(payload.clone());
            payloads.len()
        };
        let response = respond(&payload, attempt);
        async move { Ok(response) }.boxed()
    });
    let mut options = AnthropicOptions::default();
    options.base.api_key = Some("test-key".to_owned());
    options.base.fetch = Some(fetch);
    options.base.max_retries = Some(0.0);
    Harness { payloads, options }
}

/// Cleans up the sessions a case used when it drops.
struct AfterEach(&'static [&'static str]);

impl Drop for AfterEach {
    fn drop(&mut self) {
        for session_id in self.0 {
            let _ = cleanup_session_resources(Some(session_id));
        }
    }
}

async fn stream_result(
    model: &Model,
    context: &TranscriptContext,
    options: AnthropicOptions,
) -> AssistantMessage {
    tokio::time::timeout(
        TEST_TIMEOUT,
        stream_anthropic(model, context, Some(options)).result(),
    )
    .await
    .expect("the stream ended in time")
}

fn tools_of(payload: &Value) -> &Vec<Value> {
    payload["tools"].as_array().expect("tools")
}

/// The `strict` field of each tool in the payload, `None` where it is missing.
fn stricts(payload: &Value) -> Vec<Option<bool>> {
    tools_of(payload)
        .iter()
        .map(|definition| definition.get("strict").and_then(Value::as_bool))
        .collect()
}

/// Objects match on the expected keys, arrays element by element with the same length, and everything else by
/// equality.
fn matches_object(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => expected.iter().all(|(key, value)| {
            actual
                .get(key)
                .is_some_and(|actual| matches_object(actual, value))
        }),
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches_object(actual, expected))
        }
        _ => actual == expected,
    }
}

#[track_caller]
fn assert_match_object(actual: &Value, expected: Value) {
    assert!(
        matches_object(actual, &expected),
        "{actual:#} does not match {expected:#}"
    );
}

#[track_caller]
fn assert_error_contains(result: &AssistantMessage, needle: &str) {
    assert!(
        result
            .error_message
            .as_deref()
            .unwrap_or_default()
            .contains(needle),
        "{:?} does not contain {needle:?}",
        result.error_message
    );
}

// Regression tests for https://github.com/earendil-works/pi/issues/10409.
mod anthropic_preferred_strict_tool_fallback {
    use super::*;

    async fn retries_with_original_non_strict_schemas_and_preserves_required_tools(
        message: &'static str,
        reason: &'static str,
    ) {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let preferred = tool("preferred", Some("prefer"));
        let required = tool("required", Some("require"));
        let ordinary = tool("ordinary", None);
        let transcript = context(vec![preferred, required, ordinary]);
        let original = pi_durable_rs_js::stringify(&serde_json::to_value(&transcript).unwrap());
        // Use the real HTTP error parsing, not a synthetic thrown Error.
        let h = harness(move |_payload, attempt| {
            if attempt == 1 {
                error_response(message, 400, "invalid_request_error")
            } else {
                success_response()
            }
        });
        let on_payload_calls = Arc::new(AtomicUsize::new(0));
        let calls = on_payload_calls.clone();
        let on_payload: OnPayload<Model> = Arc::new(move |payload, _model| {
            calls.fetch_add(1, Ordering::SeqCst);
            let mut payload = payload;
            payload["inference_geo"] = json!("us");
            payload["stream"] = json!(false);
            async move { Ok(Some(payload)) }.boxed()
        });
        let statuses = Arc::new(Mutex::new(Vec::<f64>::new()));
        let seen = statuses.clone();
        let on_response: OnResponse<Model> = Arc::new(move |response, _model| {
            seen.lock().push(response.status);
            async { Ok(()) }.boxed()
        });
        let options = h.options_with(|options| {
            options.base.on_payload = Some(on_payload);
            options.base.on_response = Some(on_response);
            options.base.cache_retention = Some(CacheRetention::Long);
        });
        let stream = stream_anthropic(&model(), &transcript, Some(options));
        let mut events = Vec::new();
        let mut iter = stream.iter();
        while let Some(event) = iter.next().await {
            events.push(serde_json::to_value(&event).unwrap()["type"].clone());
        }
        let result = stream.result().await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(events, vec!["start", "done"]);
        let payloads = h.payloads();
        assert_eq!(payloads.len(), 2);
        assert_eq!(on_payload_calls.load(Ordering::SeqCst), 2);
        // The rejected request and the fallback each report their response (#12376).
        assert_eq!(*statuses.lock(), vec![400.0, 200.0]);
        let first = tools_of(&payloads[0]);
        let second = tools_of(&payloads[1]);
        assert_match_object(
            &first[0],
            json!({
                "strict": true,
                "input_schema": {
                    "required": ["value", "optional"],
                    "properties": { "optional": { "anyOf": [{ "type": "number" }, { "type": "null" }] } },
                },
            }),
        );
        assert!(second[0].get("strict").is_none());
        assert_eq!(
            second[0]["input_schema"],
            json!({
                "type": "object",
                "properties": { "value": { "type": "string" }, "optional": { "type": "number" } },
                "required": ["value"],
            })
        );
        assert_eq!(second[1], first[1]);
        assert_eq!(second[1]["strict"], json!(true));
        assert_eq!(second[2], first[2]);
        assert_eq!(
            second[2]["cache_control"],
            json!({ "type": "ephemeral", "ttl": "1h" })
        );
        assert_eq!(
            payloads
                .iter()
                .map(|payload| payload["stream"].clone())
                .collect::<Vec<_>>(),
            vec![json!(true), json!(true)]
        );
        assert_match_object(&payloads[1], json!({ "inference_geo": "us" }));
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&transcript).unwrap()),
            original
        );
        let first_diagnostic = result
            .diagnostics
            .as_deref()
            .and_then(|diagnostics| diagnostics.first())
            .map(|diagnostic| serde_json::to_value(diagnostic).unwrap())
            .unwrap_or(Value::Null);
        assert_match_object(
            &first_diagnostic,
            json!({
                "type": "anthropic_strict_tools_fallback",
                "details": { "reason": reason },
            }),
        );
    }

    #[tokio::test]
    async fn retries_the_compiled_grammar_error_with_original_non_strict_schemas_and_preserves_required_tools()
     {
        retries_with_original_non_strict_schemas_and_preserves_required_tools(
            GRAMMAR_ERROR,
            "strict_tool_limits_exceeded",
        )
        .await;
    }

    // Observed from the live API: 32 strict tools, then 20 tools with 24 optional fields each.
    #[tokio::test]
    async fn retries_the_too_many_strict_tools_error_with_original_non_strict_schemas_and_preserves_required_tools()
     {
        retries_with_original_non_strict_schemas_and_preserves_required_tools(
            "Too many strict tools (32). The maximum number of strict tools supported is 20. Try reducing the number of tools marked as strict.",
            "strict_tool_limits_exceeded",
        )
        .await;
    }

    #[tokio::test]
    async fn retries_the_too_many_union_parameters_error_with_original_non_strict_schemas_and_preserves_required_tools()
     {
        retries_with_original_non_strict_schemas_and_preserves_required_tools(
            "Schemas contains too many parameters with union types (480 parameters with type arrays or anyOf). This causes exponential compilation cost. Reduce the number of nullable or union-typed parameters (limit: 16 parameters with unions).",
            "strict_tool_limits_exceeded",
        )
        .await;
    }

    // Observed from the live API on Claude Opus 5.6 and Sonnet 5.6, which reject keywords outside JSON Schema.
    #[tokio::test]
    async fn retries_the_unsupported_keyword_error_with_original_non_strict_schemas_and_preserves_required_tools()
     {
        retries_with_original_non_strict_schemas_and_preserves_required_tools(
            "tools.create_ticket.input_schema: property 'x-order' at '#/properties/title' is not supported, because it is not a JSON Schema keyword. Remove it. Text for the model can go in 'description'.",
            "strict_tool_schema_unsupported",
        )
        .await;
    }

    #[tokio::test]
    async fn downgrades_inline_additions_and_same_name_redefinitions_without_downgrading_require() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let mut transcript = context(vec![tool("lookup", Some("require"))]);
        transcript.messages.push(
            serde_json::from_value(json!({
                "role": "system", "content": "", "toolsAdded": [tool_json("lookup", Some("prefer"))], "timestamp": 2,
            }))
            .unwrap(),
        );
        transcript.messages.push(
            serde_json::from_value(json!({
                "role": "system", "content": "", "toolsAdded": [tool_json("lookup", Some("require"))], "timestamp": 3,
            }))
            .unwrap(),
        );
        let h = harness(|_payload, attempt| {
            if attempt == 1 {
                grammar_error_response()
            } else {
                success_response()
            }
        });
        let mut native_model = model_json();
        native_model["compat"] = json!({
            "supportsStrictTools": true,
            "supportsMidConvoSystemMessages": true,
            "supportsMidConvoToolChanges": true,
        });
        let result = stream_result(
            &serde_json::from_value(native_model).unwrap(),
            &transcript,
            h.options_with(|options| options.base.api_key = Some("sk-ant-oat-test".to_owned())),
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Stop);
        let payloads = h.payloads();
        assert_eq!(payloads.len(), 2);
        assert_eq!(payloads[1]["tools"], payloads[0]["tools"]);
        let additions: Vec<Vec<Value>> = payloads
            .iter()
            .map(|payload| {
                payload["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .flat_map(|message| match message["content"].as_array() {
                        Some(content) => content
                            .iter()
                            .filter(|block| {
                                block["type"] == "tool_addition"
                                    && block["tool"]["type"] == "tool_definition"
                            })
                            .map(|block| block["tool"]["definition"].clone())
                            .collect(),
                        None => Vec::new(),
                    })
                    .collect()
            })
            .collect();
        let strict_of = |definitions: &Vec<Value>| -> Vec<Option<bool>> {
            definitions
                .iter()
                .map(|definition| definition.get("strict").and_then(Value::as_bool))
                .collect()
        };
        assert_eq!(strict_of(&additions[0]), vec![Some(true), Some(true)]);
        assert_eq!(strict_of(&additions[1]), vec![None, Some(true)]);
        assert_eq!(
            additions[1][0]["input_schema"]["required"],
            json!(["value"])
        );
        assert_eq!(additions[1][1], additions[0][1]);
    }

    async fn does_not_retry_a_tool_set(tools: Vec<Tool>) {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let h = harness(|_, _| grammar_error_response());
        let result = stream_result(&model(), &context(tools), h.options.clone()).await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_error_contains(&result, GRAMMAR_ERROR);
        assert_eq!(h.payloads().len(), 1);
    }

    #[tokio::test]
    async fn does_not_retry_a_required_tool_set() {
        does_not_retry_a_tool_set(vec![tool("lookup", Some("require"))]).await;
    }

    #[tokio::test]
    async fn does_not_retry_a_ordinary_tool_set() {
        does_not_retry_a_tool_set(vec![tool("lookup", None)]).await;
    }

    #[tokio::test]
    async fn does_not_retry_a_locally_unsupported_prefer_tool_set() {
        let mut unsupported = tool_json("lookup", Some("prefer"));
        unsupported["parameters"] = json!({
            "type": "object",
            "properties": { "value": { "minimum": 1, "type": "number" } },
            "required": ["value"],
        });
        does_not_retry_a_tool_set(vec![serde_json::from_value(unsupported).unwrap()]).await;
    }

    async fn does_not_downgrade_on(message: &'static str, status: u16, r#type: &'static str) {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let h = harness(move |_, _| error_response(message, status, r#type));
        let result = stream_result(
            &model(),
            &context(vec![tool("lookup", Some("prefer"))]),
            h.options.clone(),
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(h.payloads().len(), 1);
    }

    #[tokio::test]
    async fn does_not_downgrade_on_unrelated_400() {
        does_not_downgrade_on("Invalid tool schema", 400, "invalid_request_error").await;
    }

    #[tokio::test]
    async fn does_not_downgrade_on_wrong_error_type() {
        does_not_downgrade_on(GRAMMAR_ERROR, 400, "authentication_error").await;
    }

    #[tokio::test]
    async fn does_not_downgrade_on_wrong_http_status() {
        does_not_downgrade_on(GRAMMAR_ERROR, 500, "invalid_request_error").await;
    }

    #[tokio::test]
    async fn surfaces_a_second_rejection_rather_than_retrying_again() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let h = harness(|_payload, attempt| {
            error_response(
                if attempt == 1 {
                    GRAMMAR_ERROR
                } else {
                    "Required grammar is still too large"
                },
                400,
                "invalid_request_error",
            )
        });
        let result = stream_result(
            &model(),
            &context(vec![
                tool("lookup", Some("prefer")),
                tool("required", Some("require")),
            ]),
            h.options.clone(),
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_error_contains(&result, "Required grammar is still too large");
        let payloads = h.payloads();
        assert_eq!(payloads.len(), 2);
        assert_eq!(tools_of(&payloads[1])[1]["strict"], json!(true));
    }

    #[tokio::test]
    async fn does_not_downgrade_a_hook_exception_even_if_it_looks_like_the_provider_rejection() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let h = harness(|_, _| success_response());
        let on_payload: OnPayload<Model> = Arc::new(move |_payload, _model| {
            let error = AnthropicApiError::generate(
                400.0,
                Some(
                    json!({ "error": { "type": "invalid_request_error", "message": GRAMMAR_ERROR } }),
                ),
                Some(GRAMMAR_ERROR.to_owned()),
                http::HeaderMap::new(),
            );
            async move { Err(Box::new(error) as ProviderError) }.boxed()
        });
        let result = stream_result(
            &model(),
            &context(vec![tool("lookup", Some("prefer"))]),
            h.options_with(|options| options.base.on_payload = Some(on_payload)),
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(h.payloads().len(), 0);
        assert!(result.diagnostics.is_none());
    }

    #[tokio::test]
    async fn honors_cancellation_before_the_fallback_attempt() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let controller = AbortController::new();
        let abort = controller.clone();
        let h = harness(move |_, _| {
            abort.abort(None);
            grammar_error_response()
        });
        let result = stream_result(
            &model(),
            &context(vec![tool("lookup", Some("prefer"))]),
            h.options_with(|options| options.base.signal = Some(controller.signal().clone())),
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Aborted);
        assert_eq!(h.payloads().len(), 1);
    }

    #[tokio::test]
    async fn does_not_retry_an_sse_error_after_response_headers() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let h = harness(|_, _| {
            event_stream_response(format!(
                "event: error\ndata: {}\n\n",
                pi_durable_rs_js::stringify(&json!({
                    "type": "error",
                    "error": { "type": "invalid_request_error", "message": GRAMMAR_ERROR },
                }))
            ))
        });
        let result = stream_result(
            &model(),
            &context(vec![tool("lookup", Some("prefer"))]),
            h.options.clone(),
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(h.payloads().len(), 1);
    }

    #[tokio::test]
    async fn does_not_disable_strict_sampling_on_later_requests_without_a_session() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&[]);
        let h = harness(|_payload, attempt| {
            if attempt == 1 {
                grammar_error_response()
            } else {
                success_response()
            }
        });
        let transcript = context(vec![tool("lookup", Some("prefer"))]);
        stream_result(&model(), &transcript, h.options.clone()).await;
        stream_result(&model(), &transcript, h.options.clone()).await;
        assert_eq!(
            h.payloads()
                .iter()
                .map(|payload| stricts(payload)[0])
                .collect::<Vec<_>>(),
            vec![Some(true), None, Some(true)]
        );
    }

    // Regression tests for https://github.com/earendil-works/pi/issues/11626.
    #[tokio::test]
    async fn sends_preferred_tools_non_strict_right_away_on_later_requests_of_a_rejected_session() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&["rejected", "other"]);
        let h = harness(|_payload, attempt| {
            if attempt == 1 {
                grammar_error_response()
            } else {
                success_response()
            }
        });
        let transcript = context(vec![
            tool("lookup", Some("prefer")),
            tool("required", Some("require")),
        ]);
        let session =
            |id: &str| h.options_with(|options| options.base.session_id = Some(id.to_owned()));
        let first = stream_result(&model(), &transcript, session("rejected")).await;
        let second = stream_result(&model(), &transcript, session("rejected")).await;
        stream_result(&model(), &transcript, session("other")).await;

        assert_eq!(
            first
                .diagnostics
                .as_deref()
                .and_then(|diagnostics| diagnostics.first())
                .map(|diagnostic| diagnostic.r#type.as_str()),
            Some("anthropic_strict_tools_fallback")
        );
        assert_eq!(second.stop_reason, StopReason::Stop);
        assert!(second.diagnostics.is_none());
        assert_eq!(
            h.payloads().iter().map(stricts).collect::<Vec<_>>(),
            vec![
                vec![Some(true), Some(true)],
                vec![None, Some(true)],
                vec![None, Some(true)],
                vec![Some(true), Some(true)],
            ]
        );
    }

    #[tokio::test]
    async fn tries_strict_sampling_again_after_the_session_s_resources_are_cleaned_up() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&["cleaned"]);
        let h = harness(|_payload, attempt| {
            if attempt == 1 {
                grammar_error_response()
            } else {
                success_response()
            }
        });
        let transcript = context(vec![tool("lookup", Some("prefer"))]);
        let options =
            h.options_with(|options| options.base.session_id = Some("cleaned".to_owned()));
        stream_result(&model(), &transcript, options.clone()).await;
        cleanup_session_resources(Some("cleaned")).unwrap();
        stream_result(&model(), &transcript, options).await;
        assert_eq!(
            h.payloads()
                .iter()
                .map(|payload| stricts(payload)[0])
                .collect::<Vec<_>>(),
            vec![Some(true), None, Some(true)]
        );
    }

    #[tokio::test]
    async fn surfaces_a_rejection_of_a_remembered_session_s_required_tools_without_retrying() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&["required"]);
        let h = harness(|_payload, attempt| {
            if attempt == 2 {
                success_response()
            } else {
                grammar_error_response()
            }
        });
        let transcript = context(vec![
            tool("lookup", Some("prefer")),
            tool("required", Some("require")),
        ]);
        let options =
            h.options_with(|options| options.base.session_id = Some("required".to_owned()));
        stream_result(&model(), &transcript, options.clone()).await;
        let result = stream_result(&model(), &transcript, options).await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_error_contains(&result, GRAMMAR_ERROR);
        assert_eq!(h.payloads().len(), 3);
    }
}

// Claude 5.6 and later stop with `schema_enforcement_failed` when their output cannot match a strict schema.
mod anthropic_schema_enforcement_failed {
    use super::*;

    #[tokio::test]
    async fn fails_retryably_and_sends_the_session_s_preferred_strict_tools_non_strict_on_the_next_request()
     {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&["failed"]);
        let h = harness(|_payload, attempt| {
            if attempt == 1 {
                stopped_response("schema_enforcement_failed")
            } else {
                success_response()
            }
        });
        let transcript = context(vec![
            tool("lookup", Some("prefer")),
            tool("required", Some("require")),
        ]);
        let options = h.options_with(|options| options.base.session_id = Some("failed".to_owned()));
        let failed = stream_result(&model(), &transcript, options.clone()).await;
        let retried = stream_result(&model(), &transcript, options).await;

        assert_eq!(failed.stop_reason, StopReason::Error);
        assert_eq!(
            failed.raw_stop_reason.as_deref(),
            Some("schema_enforcement_failed")
        );
        assert_error_contains(&failed, "schema_enforcement_failed");
        assert!(is_retryable_assistant_error(&failed));
        assert_match_object(
            &serde_json::to_value(&failed.diagnostics).unwrap(),
            json!([{
                "type": "anthropic_strict_tools_fallback",
                "details": { "reason": "schema_enforcement_failed" },
            }]),
        );
        assert_eq!(retried.stop_reason, StopReason::Stop);
        assert_eq!(
            h.payloads().iter().map(stricts).collect::<Vec<_>>(),
            vec![vec![Some(true), Some(true)], vec![None, Some(true)]]
        );
    }

    #[tokio::test]
    async fn keeps_required_strict_tools_strict_when_no_preferred_tool_can_be_downgraded() {
        let _env = lock_env_async().await;
        let _after_each = AfterEach(&["required"]);
        let h = harness(|_payload, attempt| {
            if attempt == 1 {
                stopped_response("schema_enforcement_failed")
            } else {
                success_response()
            }
        });
        let transcript = context(vec![tool("required", Some("require"))]);
        let options =
            h.options_with(|options| options.base.session_id = Some("required".to_owned()));
        let failed = stream_result(&model(), &transcript, options.clone()).await;
        stream_result(&model(), &transcript, options).await;

        assert_eq!(failed.stop_reason, StopReason::Error);
        assert!(is_retryable_assistant_error(&failed));
        assert!(failed.diagnostics.is_none());
        assert_eq!(
            h.payloads().iter().map(stricts).collect::<Vec<_>>(),
            vec![vec![Some(true)], vec![Some(true)]]
        );
    }
}
