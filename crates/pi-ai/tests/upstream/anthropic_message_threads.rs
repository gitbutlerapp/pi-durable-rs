//! Port of packages/ai/test/anthropic-message-threads.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `afterEach(() => cleanupSessionResources())` cleans every session; Rust runs the tests of this target in parallel
//!   in one process, so each harness cleans only its own session when it drops. The cases hold the environment lock
//!   (env_lock.rs), which the cases that clean every session also hold.
//! - `TurnInput.options` is a function that changes the harness's options, as upstream's spread overrides them.
//! - `it.each` cases are one test per row, named after the row.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::providers::model_schema::CacheRetention;
use pi_ai::session_resources::cleanup_session_resources;
use pi_ai::types::{
    AssistantContent, AssistantMessage, Context, FetchFunction, Message, Model, OnPayload,
    OnProviderStreamEvent, ProviderHeaders, StopReason, Tool,
};
use pi_ai::utils::transcript::normalize_context;
use pi_js::abort::AbortController;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

const THREADS_BETA: &str = "message-threads-2026-08-12";
const GRAMMAR_ERROR: &str = "The compiled grammar is too large, which would cause performance issues. Simplify your tool schemas or reduce the number of strict tools.";

#[derive(Clone, Debug)]
struct CapturedRequest {
    body: Value,
    betas: Vec<String>,
}

impl CapturedRequest {
    fn thread(&self) -> Option<&Value> {
        self.body.get("thread")
    }

    fn thread_type(&self) -> Option<&str> {
        self.thread().and_then(|thread| thread["type"].as_str())
    }

    fn messages(&self) -> &Vec<Value> {
        self.body["messages"].as_array().expect("messages")
    }
}

#[derive(Clone, Default)]
struct ToolCallSpec {
    id: &'static str,
    name: &'static str,
    input: Value,
}

#[derive(Clone, Copy, PartialEq)]
enum End {
    ErrorEvent,
    NoMessageStop,
}

#[derive(Clone, Default)]
struct ReplySpec {
    id: Option<String>,
    model: Option<String>,
    text: Option<String>,
    thinking: Option<String>,
    tool_calls: Option<Vec<ToolCallSpec>>,
    stop_reason: Option<String>,
    /// Event to emit instead of finishing normally.
    end: Option<End>,
}

fn sse_text(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {}\n\n",
                event["type"].as_str().unwrap(),
                pi_js::stringify(event)
            )
        })
        .collect()
}

fn sse(events: &[Value]) -> reqwest::Response {
    event_stream_response(sse_text(events))
}

fn event_stream_response(body: String) -> reqwest::Response {
    http::Response::builder()
        .header("content-type", "text/event-stream")
        .body(body)
        .unwrap()
        .into()
}

fn reply(request: &CapturedRequest, spec: ReplySpec) -> reqwest::Response {
    let mut events = vec![json!({
        "type": "message_start",
        "message": {
            "id": spec.id.clone().unwrap_or_else(|| "msg_x".to_owned()),
            "model": spec.model.clone().map(Value::String).unwrap_or_else(|| request.body["model"].clone()),
            "usage": { "input_tokens": 10, "output_tokens": 0 },
        },
    })];
    let mut index = 0;
    if let Some(thinking) = &spec.thinking {
        events.extend([
            json!({ "type": "content_block_start", "index": index, "content_block": { "type": "thinking", "thinking": "", "signature": "" } }),
            json!({ "type": "content_block_delta", "index": index, "delta": { "type": "thinking_delta", "thinking": thinking } }),
            json!({ "type": "content_block_delta", "index": index, "delta": { "type": "signature_delta", "signature": "sig" } }),
            json!({ "type": "content_block_stop", "index": index }),
        ]);
        index += 1;
    }
    events.extend([
        json!({ "type": "content_block_start", "index": index, "content_block": { "type": "text", "text": "" } }),
        json!({ "type": "content_block_delta", "index": index, "delta": { "type": "text_delta", "text": spec.text.clone().unwrap_or_else(|| "answer".to_owned()) } }),
        json!({ "type": "content_block_stop", "index": index }),
    ]);
    index += 1;
    for call in spec.tool_calls.iter().flatten() {
        events.extend([
            json!({
                "type": "content_block_start",
                "index": index,
                "content_block": { "type": "tool_use", "id": call.id, "name": call.name, "input": {} },
            }),
            json!({
                "type": "content_block_delta",
                "index": index,
                "delta": { "type": "input_json_delta", "partial_json": pi_js::stringify(&call.input) },
            }),
            json!({ "type": "content_block_stop", "index": index }),
        ]);
        index += 1;
    }
    if spec.end == Some(End::ErrorEvent) {
        return event_stream_response(format!(
            "{}event: error\ndata: {}\n\n",
            sse_text(&events),
            pi_js::stringify(
                &json!({ "type": "error", "error": { "type": "overloaded_error", "message": "Overloaded" } })
            )
        ));
    }
    let stop_reason = spec.stop_reason.clone().unwrap_or_else(|| {
        if spec.tool_calls.is_some() {
            "tool_use".to_owned()
        } else {
            "end_turn".to_owned()
        }
    });
    events.push(json!({ "type": "message_delta", "delta": { "stop_reason": stop_reason }, "usage": { "output_tokens": 1 } }));
    if spec.end != Some(End::NoMessageStop) {
        events.push(json!({ "type": "message_stop" }));
    }
    sse(&events)
}

fn error_response(
    status: u16,
    message: &str,
    error_code: Option<&str>,
    headers: &[(&str, &str)],
) -> reqwest::Response {
    let r#type = match status {
        404 => "not_found_error",
        429 => "rate_limit_error",
        _ => "invalid_request_error",
    };
    let mut error = json!({ "type": r#type, "message": message });
    if let Some(error_code) = error_code {
        error["details"] = json!({ "error_code": error_code });
    }
    let mut response = http::Response::builder()
        .status(status)
        .header("content-type", "application/json");
    for (name, value) in headers {
        response = response.header(*name, *value);
    }
    response
        .body(pi_js::stringify(
            &json!({ "type": "error", "error": error }),
        ))
        .unwrap()
        .into()
}

type Responder = Box<dyn Fn(&CapturedRequest) -> reqwest::Response + Send + Sync>;

fn responder(
    respond: impl Fn(&CapturedRequest) -> reqwest::Response + Send + Sync + 'static,
) -> Responder {
    Box::new(respond)
}

static SESSION_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// The fields Anthropic requires to stay the same within a thread (observed live).
fn fingerprint(CapturedRequest { body, betas }: &CapturedRequest) -> String {
    let field = |key: &str| body.get(key).cloned().unwrap_or(Value::Null);
    pi_js::stringify(&json!([
        field("model"),
        field("thinking"),
        field("output_config"),
        field("tool_choice"),
        body.get("fallbacks").is_some(),
        betas,
    ]))
}

/// Fake Anthropic endpoint: records request bodies and beta lists, and answers from a queue or with a
/// plain reply. Like the real server, it rejects a `continue` whose fixed fields differ from the thread's.
struct Harness {
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    queue: Arc<Mutex<VecDeque<Responder>>>,
    fetch: FetchFunction,
    session_id: String,
}

impl Harness {
    fn options(&self) -> AnthropicOptions {
        let mut options = AnthropicOptions::default();
        options.base.api_key = Some("test-key".to_owned());
        options.base.fetch = Some(self.fetch.clone());
        options.base.session_id = Some(self.session_id.clone());
        options.base.max_retries = Some(0.0);
        options
    }

    fn requests(&self) -> Vec<CapturedRequest> {
        self.requests.lock().clone()
    }

    fn request(&self, index: usize) -> CapturedRequest {
        self.requests.lock()[index].clone()
    }

    fn push(&self, respond: Responder) {
        self.queue.lock().push_back(respond);
    }
}

/// `afterEach(() => cleanupSessionResources())`, for this harness's session.
impl Drop for Harness {
    fn drop(&mut self) {
        let _ = cleanup_session_resources(Some(&self.session_id));
    }
}

fn harness() -> Harness {
    let requests = Arc::new(Mutex::new(Vec::<CapturedRequest>::new()));
    let queue = Arc::new(Mutex::new(VecDeque::<Responder>::new()));
    let thread_fingerprints = Arc::new(Mutex::new(HashMap::<String, String>::new()));
    let session_id = format!(
        "thread-test-{}",
        SESSION_COUNTER.fetch_add(1, Ordering::SeqCst) + 1
    );
    let (fetch_requests, fetch_queue) = (requests.clone(), queue.clone());
    let fetch: FetchFunction = Arc::new(move |request: reqwest::Request| {
        let body: Value =
            serde_json::from_slice(request.body().and_then(|body| body.as_bytes()).unwrap())
                .unwrap();
        let beta = request
            .headers()
            .get("anthropic-beta")
            .map(|value| value.to_str().unwrap().to_owned());
        let request = CapturedRequest {
            body,
            betas: beta
                .filter(|beta| !beta.is_empty())
                .map(|beta| beta.split(',').map(str::to_owned).collect())
                .unwrap_or_default(),
        };
        let count = {
            let mut requests = fetch_requests.lock();
            requests.push(request.clone());
            requests.len()
        };
        let next = fetch_queue.lock().pop_front();
        let response = match next {
            Some(next) => next(&request),
            None => {
                let id = format!("msg_{count}");
                let previous = request.body["thread"]["previous_message_id"].as_str();
                let expected = match previous {
                    None => Some(fingerprint(&request)),
                    Some(previous) => thread_fingerprints.lock().get(previous).cloned(),
                };
                if expected.as_deref() != Some(fingerprint(&request).as_str()) {
                    error_response(
                        400,
                        "fixed field changed",
                        Some("thread_fingerprint_mismatch"),
                        &[],
                    )
                } else {
                    if request.thread().is_some() {
                        thread_fingerprints
                            .lock()
                            .insert(id.clone(), expected.unwrap());
                    }
                    reply(
                        &request,
                        ReplySpec {
                            id: Some(id),
                            ..ReplySpec::default()
                        },
                    )
                }
            }
        };
        async move { Ok(response) }.boxed()
    });
    Harness {
        requests,
        queue,
        fetch,
        session_id,
    }
}

fn base_model() -> Model {
    serde_json::from_value(base_model_json()).unwrap()
}

fn base_model_json() -> Value {
    json!({
        "id": "claude-test",
        "name": "Test Claude",
        "api": "anthropic-messages",
        "provider": "anthropic",
        "baseUrl": "https://api.anthropic.com",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200000,
        "maxTokens": 100,
    })
}

/// `{ ...baseModel, ...fields }`.
fn model_with(fields: Value) -> Model {
    let mut model = base_model_json();
    for (key, value) in fields.as_object().unwrap() {
        model[key] = value.clone();
    }
    serde_json::from_value(model).unwrap()
}

fn tool_json(name: &str) -> Value {
    json!({
        "name": name,
        "description": format!("Tool {name}"),
        "parameters": {
            "type": "object",
            "properties": { "value": { "type": "string" } },
            "required": ["value"],
        },
    })
}

fn tool(name: &str) -> Tool {
    serde_json::from_value(tool_json(name)).unwrap()
}

fn user(text: &str) -> Message {
    serde_json::from_value(json!({ "role": "user", "content": text, "timestamp": 1 })).unwrap()
}

fn tool_result(id: &str, name: &str) -> Message {
    serde_json::from_value(json!({
        "role": "toolResult",
        "toolCallId": id,
        "toolName": name,
        "content": [{ "type": "text", "text": "result" }],
        "isError": false,
        "timestamp": 1,
    }))
    .unwrap()
}

type Configure = Arc<dyn Fn(&mut AnthropicOptions) + Send + Sync>;

#[derive(Clone, Default)]
struct TurnInput {
    model: Option<Model>,
    system_prompt: Option<String>,
    tools: Option<Vec<Tool>>,
    options: Option<Configure>,
}

fn with_options(configure: impl Fn(&mut AnthropicOptions) + Send + Sync + 'static) -> TurnInput {
    TurnInput {
        options: Some(Arc::new(configure)),
        ..TurnInput::default()
    }
}

async fn turn(h: &Harness, messages: &[Message], input: TurnInput) -> AssistantMessage {
    let context = normalize_context(&Context {
        system_prompt: Some(
            input
                .system_prompt
                .unwrap_or_else(|| "You are a test assistant.".to_owned()),
        ),
        tools: Some(input.tools.unwrap_or_else(|| vec![tool("lookup")])),
        messages: messages.to_vec(),
    });
    let mut options = h.options();
    if let Some(configure) = &input.options {
        configure(&mut options);
    }
    stream_anthropic(
        &input.model.unwrap_or_else(base_model),
        &context,
        Some(options),
    )
    .result()
    .await
}

/// Runs one turn and appends the reply to the conversation.
async fn say(h: &Harness, messages: &mut Vec<Message>, input: TurnInput) -> AssistantMessage {
    let result = turn(h, messages, input).await;
    messages.push(Message::Assistant(result.clone()));
    result
}

fn thread_of(request: Option<&CapturedRequest>) -> Option<Value> {
    request.and_then(|request| request.thread().cloned())
}

/// `expect(actual).toMatchObject(expected)`: objects match on the expected keys, arrays element by element with the
/// same length, and everything else by equality.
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

fn to_json<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap()
}

/// A counting `vi.fn()` for `onPayload`.
fn counting_on_payload(calls: &Arc<AtomicUsize>) -> OnPayload<Model> {
    let calls = calls.clone();
    Arc::new(move |_payload, _model| {
        calls.fetch_add(1, Ordering::SeqCst);
        async { Ok(None) }.boxed()
    })
}

mod anthropic_message_threads {
    use super::*;

    #[tokio::test]
    async fn creates_a_thread_then_continues_it_with_only_the_new_messages() {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        messages.push(user("second"));
        let result = say(&h, &mut messages, TurnInput::default()).await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        let (create, next) = (h.request(0), h.request(1));
        assert_eq!(create.thread(), Some(&json!({ "type": "create" })));
        assert!(create.body.get("system").is_some());
        assert!(create.body.get("tools").is_some());
        assert_eq!(
            next.thread(),
            Some(&json!({ "type": "continue", "previous_message_id": "msg_1" }))
        );
        assert!(next.body.get("system").is_none());
        assert!(next.body.get("tools").is_none());
        // The first user message had string content turned into a cached block on request 1,
        // and plain string content on request 2; the cache marker moved to the new message.
        assert_eq!(
            create.messages()[0]["content"],
            json!([{ "type": "text", "text": "first", "cache_control": { "type": "ephemeral" } }])
        );
        assert_eq!(
            next.body["messages"],
            json!([
                { "role": "user", "content": [{ "type": "text", "text": "second", "cache_control": { "type": "ephemeral" } }] },
            ])
        );
        assert!(create.betas.contains(&THREADS_BETA.to_owned()));
        assert_eq!(next.betas, create.betas);
    }

    #[tokio::test]
    async fn continues_after_a_reply_that_ends_in_tool_calls_without_placeholder_results_in_the_prefix()
     {
        let _env = lock_env_async().await;
        let h = harness();
        h.push(responder(|request| {
            reply(
                request,
                ReplySpec {
                    id: Some("msg_tool".to_owned()),
                    tool_calls: Some(vec![ToolCallSpec {
                        id: "toolu_1",
                        name: "lookup",
                        input: json!({ "value": "x" }),
                    }]),
                    ..ReplySpec::default()
                },
            )
        }));
        let mut messages = vec![user("look it up")];
        let first = say(&h, &mut messages, TurnInput::default()).await;
        assert_eq!(first.stop_reason, StopReason::ToolUse);
        messages.push(tool_result("toolu_1", "lookup"));
        say(&h, &mut messages, TurnInput::default()).await;

        let next = h.request(1);
        assert_eq!(
            next.thread(),
            Some(&json!({ "type": "continue", "previous_message_id": "msg_tool" }))
        );
        assert_eq!(next.messages().len(), 1);
        assert_match_object(
            &next.messages()[0],
            json!({
                "role": "user",
                "content": [{ "type": "tool_result", "tool_use_id": "toolu_1" }],
            }),
        );
    }

    #[tokio::test]
    async fn continues_when_the_effort_level_changes_between_turns() {
        let _env = lock_env_async().await;
        let model = model_with(json!({
            "reasoning": true,
            "compat": { "forceAdaptiveThinking": true, "supportsMidConvoEffort": true },
        }));
        let h = harness();
        h.push(responder(|request| {
            reply(
                request,
                ReplySpec {
                    id: Some("msg_a".to_owned()),
                    thinking: Some("thought".to_owned()),
                    ..ReplySpec::default()
                },
            )
        }));
        let effort = |level: &'static str| {
            let mut input = with_options(move |options| {
                options.thinking_enabled = Some(true);
                options.effort = Some(level.to_owned());
            });
            input.model = Some(model.clone());
            input
        };
        let mut messages = vec![user("first")];
        say(&h, &mut messages, effort("high")).await;
        messages.push(user("second"));
        say(&h, &mut messages, effort("low")).await;

        let effort_or_role = |request: &CapturedRequest| -> Vec<Value> {
            request
                .messages()
                .iter()
                .map(|message| {
                    message
                        .get("output_config")
                        .and_then(|config| config.get("effort"))
                        .cloned()
                        .unwrap_or_else(|| message["role"].clone())
                })
                .collect()
        };
        assert_eq!(effort_or_role(&h.request(0)), vec!["user", "high"]);
        let next = h.request(1);
        assert_eq!(
            next.thread(),
            Some(&json!({ "type": "continue", "previous_message_id": "msg_a" }))
        );
        assert_eq!(effort_or_role(&next), vec!["user", "low"]);
    }

    #[tokio::test]
    async fn continues_when_a_system_message_with_a_native_tool_change_follows_the_reply() {
        let _env = lock_env_async().await;
        let model = model_with(json!({
            "compat": { "supportsMidConvoSystemMessages": true, "supportsMidConvoToolChanges": true },
        }));
        let input = || TurnInput {
            model: Some(model.clone()),
            ..TurnInput::default()
        };
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, input()).await;
        messages.push(
            serde_json::from_value(json!({
                "role": "system", "content": "Update", "toolsAdded": [tool_json("other")], "timestamp": 2,
            }))
            .unwrap(),
        );
        messages.push(user("second"));
        say(&h, &mut messages, input()).await;

        let next = h.request(1);
        assert_eq!(next.thread_type(), Some("continue"));
        assert_eq!(
            next.messages()
                .iter()
                .map(|message| message["role"].clone())
                .collect::<Vec<_>>(),
            vec!["user", "system"]
        );
        assert!(pi_js::stringify(&next.messages()[1]["content"]).contains("tool_addition"));
    }

    /// `it.each(...)("creates a new thread when the %s changes")`.
    async fn creates_a_new_thread_when_the_changes(before: TurnInput, after: TurnInput) {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, before).await;
        messages.push(user("second"));
        say(&h, &mut messages, after).await;
        assert_eq!(
            thread_of(h.requests().get(1)),
            Some(json!({ "type": "create" }))
        );
        assert_eq!(h.request(1).messages().len(), 3);
    }

    #[tokio::test]
    async fn creates_a_new_thread_when_the_system_prompt_changes() {
        creates_a_new_thread_when_the_changes(
            TurnInput::default(),
            TurnInput {
                system_prompt: Some("Different prompt.".to_owned()),
                ..TurnInput::default()
            },
        )
        .await;
    }

    #[tokio::test]
    async fn creates_a_new_thread_when_the_tools_changes() {
        creates_a_new_thread_when_the_changes(
            TurnInput::default(),
            TurnInput {
                tools: Some(vec![tool("lookup"), tool("other")]),
                ..TurnInput::default()
            },
        )
        .await;
    }

    #[tokio::test]
    async fn creates_a_new_thread_when_the_model_changes() {
        creates_a_new_thread_when_the_changes(
            TurnInput::default(),
            TurnInput {
                model: Some(model_with(json!({ "id": "claude-other" }))),
                ..TurnInput::default()
            },
        )
        .await;
    }

    #[tokio::test]
    async fn creates_a_new_thread_when_the_tool_choice_changes() {
        creates_a_new_thread_when_the_changes(
            TurnInput::default(),
            with_options(|options| options.tool_choice = Some(json!("any"))),
        )
        .await;
    }

    #[tokio::test]
    async fn creates_a_new_thread_when_the_cache_retention_changes() {
        creates_a_new_thread_when_the_changes(
            TurnInput::default(),
            with_options(|options| options.base.cache_retention = Some(CacheRetention::Long)),
        )
        .await;
    }

    #[tokio::test]
    async fn creates_a_new_thread_when_the_thinking_level_changes() {
        let thinking = |budget: f64| TurnInput {
            model: Some(model_with(json!({ "reasoning": true }))),
            ..with_options(move |options| {
                options.thinking_enabled = Some(true);
                options.thinking_budget_tokens = Some(budget);
            })
        };
        creates_a_new_thread_when_the_changes(thinking(1024.0), thinking(2048.0)).await;
    }

    #[tokio::test]
    async fn creates_a_new_thread_when_the_request_has_no_messages_beyond_the_stored_prefix() {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        turn(&h, &messages, TurnInput::default()).await;
        assert_eq!(
            thread_of(h.requests().get(1)),
            Some(json!({ "type": "create" }))
        );
    }

    /// `it.each(...)("starts a new thread with the full request after %s")`.
    async fn starts_a_new_thread_with_the_full_request_after(
        error_code: &'static str,
        status: u16,
    ) {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        messages.push(user("second"));
        h.push(responder(move |_| {
            error_response(status, "thread rejected", Some(error_code), &[])
        }));
        let on_payload_calls = Arc::new(AtomicUsize::new(0));
        let on_payload = counting_on_payload(&on_payload_calls);
        let result = say(
            &h,
            &mut messages,
            with_options(move |options| options.base.on_payload = Some(on_payload.clone())),
        )
        .await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(on_payload_calls.load(Ordering::SeqCst), 1);
        let requests = h.requests();
        assert_eq!(requests.len(), 3);
        let (rejected, resend) = (&requests[1], &requests[2]);
        assert_eq!(rejected.thread_type(), Some("continue"));
        assert_eq!(resend.thread(), Some(&json!({ "type": "create" })));
        assert_eq!(resend.messages().len(), 3);
        assert!(resend.body.get("system").is_some());
        assert_eq!(resend.betas, rejected.betas);
        let diagnostics = result.diagnostics.as_deref().unwrap_or_default();
        assert_eq!(diagnostics.len(), 1);
        assert_match_object(
            &to_json(&diagnostics[0]),
            json!({
                "type": "anthropic_thread_fallback",
                "details": { "reason": error_code },
            }),
        );

        messages.push(user("third"));
        say(&h, &mut messages, TurnInput::default()).await;
        assert_eq!(
            thread_of(h.requests().get(3)),
            Some(json!({ "type": "continue", "previous_message_id": "msg_3" }))
        );
    }

    #[tokio::test]
    async fn starts_a_new_thread_with_the_full_request_after_thread_not_found() {
        starts_a_new_thread_with_the_full_request_after("thread_not_found", 404).await;
    }

    #[tokio::test]
    async fn starts_a_new_thread_with_the_full_request_after_thread_already_continued() {
        starts_a_new_thread_with_the_full_request_after("thread_already_continued", 400).await;
    }

    #[tokio::test]
    async fn starts_a_new_thread_with_the_full_request_after_thread_continue_in_flight() {
        starts_a_new_thread_with_the_full_request_after("thread_continue_in_flight", 400).await;
    }

    #[tokio::test]
    async fn starts_a_new_thread_with_the_full_request_after_thread_fingerprint_mismatch() {
        starts_a_new_thread_with_the_full_request_after("thread_fingerprint_mismatch", 400).await;
    }

    /// `it.each(...)("turns threads off for the session after %s on continue")`.
    async fn turns_threads_off_for_the_session_after_on_continue(
        error_code: Option<&'static str>,
        message: &'static str,
    ) {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        messages.push(user("second"));
        h.push(responder(move |_| {
            error_response(400, message, error_code, &[])
        }));
        let result = say(&h, &mut messages, TurnInput::default()).await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        let first_diagnostic = result
            .diagnostics
            .as_deref()
            .and_then(|diagnostics| diagnostics.first())
            .map(to_json)
            .unwrap_or(Value::Null);
        assert_match_object(
            &first_diagnostic,
            json!({
                "type": "anthropic_thread_fallback",
                "details": { "reason": error_code.unwrap_or("400") },
            }),
        );
        messages.push(user("third"));
        say(&h, &mut messages, TurnInput::default()).await;
        let later = h.request(3);
        assert!(later.body.get("thread").is_none());
        // The resend was accepted with the threads beta, so the beta list stays the same.
        assert_eq!(later.betas, h.request(0).betas);
    }

    #[tokio::test]
    async fn turns_threads_off_for_the_session_after_thread_unsupported_request_on_continue() {
        turns_threads_off_for_the_session_after_on_continue(
            Some("thread_unsupported_request"),
            "rejected",
        )
        .await;
    }

    #[tokio::test]
    async fn turns_threads_off_for_the_session_after_a_400_without_error_code_about_the_thread_field_on_continue()
     {
        turns_threads_off_for_the_session_after_on_continue(
            None,
            "thread: Extra inputs are not permitted",
        )
        .await;
    }

    #[tokio::test]
    async fn shows_the_error_when_the_resend_fails_too_and_keeps_threads_on() {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        messages.push(user("second"));
        h.push(responder(|_| {
            error_response(400, "thread: Extra inputs are not permitted", None, &[])
        }));
        h.push(responder(|_| {
            error_response(400, "Real problem", None, &[])
        }));
        let failed = turn(&h, &messages, TurnInput::default()).await;
        assert_eq!(failed.stop_reason, StopReason::Error);
        assert!(
            failed
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains("Real problem"),
            "{:?}",
            failed.error_message
        );
        assert_eq!(h.requests().len(), 3);

        turn(&h, &messages, TurnInput::default()).await;
        assert_eq!(
            thread_of(h.requests().get(3)),
            Some(json!({ "type": "create" }))
        );
    }

    /// `it.each(...)("passes a %s that is not about the thread on without resending")`.
    async fn passes_a_that_is_not_about_the_thread_on_without_resending(
        status: u16,
        message: &'static str,
    ) {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        messages.push(user("second"));
        h.push(responder(move |_| {
            error_response(status, message, None, &[])
        }));
        let failed = turn(&h, &messages, TurnInput::default()).await;
        assert_eq!(failed.stop_reason, StopReason::Error);
        assert!(
            failed
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains(message),
            "{:?}",
            failed.error_message
        );
        assert_eq!(h.requests().len(), 2);
        assert!(failed.diagnostics.is_none());

        // Threads stay on: after a fix such as compaction, the next request starts a new thread.
        turn(&h, &messages, TurnInput::default()).await;
        assert_eq!(
            thread_of(h.requests().get(2)),
            Some(json!({ "type": "create" }))
        );
    }

    #[tokio::test]
    async fn passes_a_400_that_is_not_about_the_thread_on_without_resending() {
        passes_a_that_is_not_about_the_thread_on_without_resending(
            400,
            "prompt is too long: 250000 tokens > 200000 maximum",
        )
        .await;
    }

    #[tokio::test]
    async fn passes_a_404_that_is_not_about_the_thread_on_without_resending() {
        passes_a_that_is_not_about_the_thread_on_without_resending(404, "model: claude-test").await;
    }

    #[tokio::test]
    async fn leaves_strict_tool_rejections_to_the_strict_tool_fallback() {
        let _env = lock_env_async().await;
        let model = model_with(json!({ "compat": { "supportsStrictTools": true } }));
        let mut strict_tool = tool_json("lookup");
        strict_tool["constrainedSampling"] = json!({ "type": "json_schema", "strict": "prefer" });
        let strict_tool: Tool = serde_json::from_value(strict_tool).unwrap();
        let h = harness();
        h.push(responder(|_| error_response(400, GRAMMAR_ERROR, None, &[])));
        let result = turn(
            &h,
            &[user("first")],
            TurnInput {
                model: Some(model),
                tools: Some(vec![strict_tool]),
                ..TurnInput::default()
            },
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Stop);
        let requests = h.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests
                .iter()
                .map(CapturedRequest::thread_type)
                .collect::<Vec<_>>(),
            vec![Some("create"), Some("create")]
        );
        assert_eq!(
            result.diagnostics.as_ref().map(|diagnostics| diagnostics
                .iter()
                .map(|diagnostic| diagnostic.r#type.clone())
                .collect::<Vec<_>>()),
            Some(vec!["anthropic_strict_tools_fallback".to_owned()])
        );
    }

    #[tokio::test]
    async fn starts_a_new_thread_when_a_retried_continue_finds_the_thread_in_flight() {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        messages.push(user("second"));
        h.push(responder(|_| {
            error_response(503, "overloaded", None, &[("retry-after-ms", "0")])
        }));
        h.push(responder(|_| {
            error_response(400, "in flight", Some("thread_continue_in_flight"), &[])
        }));
        let result = say(
            &h,
            &mut messages,
            with_options(|options| options.base.max_retries = Some(1.0)),
        )
        .await;
        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(
            h.requests()
                .iter()
                .map(CapturedRequest::thread_type)
                .collect::<Vec<_>>(),
            vec![
                Some("create"),
                Some("continue"),
                Some("continue"),
                Some("create")
            ]
        );
    }

    /// `it.each(...)("fails once, then turns threads off, with an explicit anthropic-beta header %s")`.
    async fn fails_once_then_turns_threads_off_with_an_explicit_anthropic_beta_header(
        header: Option<&'static str>,
    ) {
        let _env = lock_env_async().await;
        let h = harness();
        let requests = h.requests.clone();
        let respond = move |request: &CapturedRequest| {
            if request.thread().is_some() && !request.betas.contains(&THREADS_BETA.to_owned()) {
                error_response(400, "thread: Extra inputs are not permitted", None, &[])
            } else {
                reply(
                    request,
                    ReplySpec {
                        id: Some(format!("msg_{}", requests.lock().len())),
                        ..ReplySpec::default()
                    },
                )
            }
        };
        let respond = Arc::new(respond);
        for _ in 0..3 {
            let respond = respond.clone();
            h.push(responder(move |request| respond(request)));
        }
        let input = || {
            with_options(move |options| {
                let mut headers = ProviderHeaders::new();
                headers.insert("anthropic-beta".to_owned(), header.map(str::to_owned));
                options.base.headers = Some(headers);
            })
        };
        let mut messages = vec![user("first")];
        let result = say(&h, &mut messages, input()).await;
        assert_eq!(result.stop_reason, StopReason::Stop);
        messages.push(user("second"));
        say(&h, &mut messages, input()).await;
        assert_eq!(
            h.requests()
                .iter()
                .map(CapturedRequest::thread_type)
                .collect::<Vec<_>>(),
            vec![Some("create"), None, None]
        );
    }

    #[tokio::test]
    async fn fails_once_then_turns_threads_off_with_an_explicit_anthropic_beta_header_without_the_threads_beta()
     {
        fails_once_then_turns_threads_off_with_an_explicit_anthropic_beta_header(Some(
            "fine-grained-tool-streaming-2025-05-14",
        ))
        .await;
    }

    #[tokio::test]
    async fn fails_once_then_turns_threads_off_with_an_explicit_anthropic_beta_header_set_to_null()
    {
        fails_once_then_turns_threads_off_with_an_explicit_anthropic_beta_header(None).await;
    }

    /// `it.each(...)("does not record %s")`; `None` is `"abort"`.
    async fn does_not_record(spec: Option<ReplySpec>) {
        let _env = lock_env_async().await;
        let h = harness();
        let controller = AbortController::new();
        let abort = spec.is_none();
        if let Some(spec) = spec {
            h.push(responder(move |request| {
                reply(
                    request,
                    ReplySpec {
                        id: Some("msg_bad".to_owned()),
                        ..spec.clone()
                    },
                )
            }));
        }
        let mut messages = vec![user("first")];
        let input = if abort {
            let signal = controller.signal().clone();
            let on_abort = controller.clone();
            let on_event: OnProviderStreamEvent = Arc::new(move |event, _model| {
                if event["type"] == "message_start" {
                    on_abort.abort(None);
                }
                async { Ok(()) }.boxed()
            });
            with_options(move |options| {
                options.base.signal = Some(signal.clone());
                options.base.on_provider_stream_event = Some(on_event.clone());
            })
        } else {
            TurnInput::default()
        };
        let first = turn(&h, &messages, input).await;
        messages.push(Message::Assistant(first));
        messages.push(user("second"));
        turn(&h, &messages, TurnInput::default()).await;
        assert_eq!(
            thread_of(h.requests().get(1)),
            Some(json!({ "type": "create" }))
        );
    }

    #[tokio::test]
    async fn does_not_record_an_aborted_reply() {
        does_not_record(None).await;
    }

    #[tokio::test]
    async fn does_not_record_a_stream_error() {
        does_not_record(Some(ReplySpec {
            end: Some(End::ErrorEvent),
            ..ReplySpec::default()
        }))
        .await;
    }

    #[tokio::test]
    async fn does_not_record_a_stream_that_ends_early() {
        does_not_record(Some(ReplySpec {
            end: Some(End::NoMessageStop),
            ..ReplySpec::default()
        }))
        .await;
    }

    #[tokio::test]
    async fn does_not_record_a_refusal() {
        does_not_record(Some(ReplySpec {
            stop_reason: Some("refusal".to_owned()),
            ..ReplySpec::default()
        }))
        .await;
    }

    #[tokio::test]
    async fn does_not_record_a_fallback_model_reply() {
        does_not_record(Some(ReplySpec {
            model: Some("claude-fallback".to_owned()),
            ..ReplySpec::default()
        }))
        .await;
    }

    #[tokio::test]
    async fn does_not_use_threads_with_cacheretention_none() {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(
            &h,
            &mut messages,
            with_options(|options| options.base.cache_retention = Some(CacheRetention::None)),
        )
        .await;
        assert!(h.request(0).body.get("thread").is_none());
        assert!(!h.request(0).betas.contains(&THREADS_BETA.to_owned()));
    }

    // #11987
    #[tokio::test]
    async fn uses_threads_for_any_provider_on_api_anthropic_com_not_for_other_endpoints() {
        let _env = lock_env_async().await;
        let alias = harness();
        let alias_model = model_with(json!({ "provider": "anthropic-1-api" }));
        let alias_input = || TurnInput {
            model: Some(alias_model.clone()),
            ..TurnInput::default()
        };
        let mut alias_messages = vec![user("first")];
        say(&alias, &mut alias_messages, alias_input()).await;
        alias_messages.push(user("second"));
        say(&alias, &mut alias_messages, alias_input()).await;
        assert_eq!(
            thread_of(alias.requests().first()),
            Some(json!({ "type": "create" }))
        );
        assert_eq!(
            thread_of(alias.requests().get(1)),
            Some(json!({ "type": "continue", "previous_message_id": "msg_1" }))
        );

        let gateway = harness();
        say(
            &gateway,
            &mut vec![user("first")],
            TurnInput {
                model: Some(model_with(
                    json!({ "baseUrl": "https://gateway.example.com" }),
                )),
                ..TurnInput::default()
            },
        )
        .await;
        assert!(gateway.request(0).body.get("thread").is_none());
        assert!(!gateway.request(0).betas.contains(&THREADS_BETA.to_owned()));
    }

    #[tokio::test]
    async fn matches_claude_code_tool_names_across_turns_with_oauth() {
        let _env = lock_env_async().await;
        let h = harness();
        h.push(responder(|request| {
            reply(
                request,
                ReplySpec {
                    id: Some("msg_oauth".to_owned()),
                    tool_calls: Some(vec![ToolCallSpec {
                        id: "toolu_1",
                        name: "Read",
                        input: json!({ "value": "x" }),
                    }]),
                    ..ReplySpec::default()
                },
            )
        }));
        let input = || TurnInput {
            tools: Some(vec![tool("read")]),
            ..with_options(|options| options.base.api_key = Some("sk-ant-oat-test".to_owned()))
        };
        let mut messages = vec![user("read it")];
        let first = say(&h, &mut messages, input()).await;
        let tool_call = first
            .content
            .iter()
            .find(|block| matches!(block, AssistantContent::ToolCall(_)))
            .map(to_json)
            .unwrap_or(Value::Null);
        assert_match_object(&tool_call, json!({ "name": "read" }));
        messages.push(tool_result("toolu_1", "read"));
        say(&h, &mut messages, input()).await;
        assert_eq!(
            thread_of(h.requests().get(1)),
            Some(json!({ "type": "continue", "previous_message_id": "msg_oauth" }))
        );
    }

    #[tokio::test]
    async fn sends_cache_warming_replays_without_a_thread_and_keeps_the_conversation_s_thread() {
        let _env = lock_env_async().await;
        let h = harness();
        let mut messages = vec![user("first")];
        say(&h, &mut messages, TurnInput::default()).await;
        turn(
            &h,
            &messages[..1],
            with_options(|options| {
                options.base.max_tokens = Some(1.0);
                options.base.disable_continuation = Some(true);
            }),
        )
        .await;
        messages.push(user("second"));
        say(&h, &mut messages, TurnInput::default()).await;

        let (real, warm, next) = (h.request(0), h.request(1), h.request(2));
        assert!(warm.body.get("thread").is_none());
        assert_eq!(warm.body["max_tokens"], json!(1));
        assert_eq!(warm.body["messages"], real.body["messages"]);
        assert_eq!(warm.betas, real.betas);
        assert_eq!(
            next.thread(),
            Some(&json!({ "type": "continue", "previous_message_id": "msg_1" }))
        );
    }
}
