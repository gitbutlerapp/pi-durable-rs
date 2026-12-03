//! Port of packages/ai/test/streaming-tool-arguments.test.ts at upstream 0b251093e.
//!
//! #9265: every provider re-parsed the accumulated tool-call arguments on each delta and kept the raw text on the
//! content block, where it reached partial messages, Durable commits and transcripts.
//!
//! Deviations:
//! - `describe.each(PATHS)` is one module per path with its three cases, each calling the shared case function with
//!   its [`Path`]. The OpenAI Completions, Mistral Conversations and pi-messages APIs come in phase 7, so their cases
//!   are ported and ignored; [`Path::stream`] is the only code that changes once those APIs exist.
//! - A content block is a Rust struct, so stream state could only reach a partial through the keys its JSON holds:
//!   `expectNoStreamState` checks the keys each block serializes to.
//! - `allocatedBytes()` of upstream's test/memory-helpers.ts, which has no task, is the counting allocator of
//!   streaming_json.rs (`allocated_bytes_async`), which counts the bytes this thread allocates. `#[tokio::test]` runs
//!   the provider's tasks on the same thread.
//! - `WeakRef` and `collectGarbage()` are `Weak` and dropping the stream, its events and their partials, then letting
//!   the runtime finish the provider's task. The stream's `WeakRef` is the `Weak` of the final message's arguments,
//!   which the stream keeps as its result: a stream that is not released keeps them alive.

use std::sync::{Arc, LazyLock, Weak};

use pi_ai::api::openai_responses_shared::process_responses_stream;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxTokenSize, FauxToolCallOptions, RegisterFauxProviderOptions,
    faux_assistant_message, faux_provider, faux_tool_call,
};
use pi_ai::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    Context, FetchFunction, Model, ProviderRequestOptions, ProviderStreamOptions,
    SimpleStreamOptions, StopReason, StreamOptions, TranscriptContext,
};
use pi_ai::utils::streaming_json::{SharedJson, SharedObject};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

static CONTENT: LazyLock<String> = LazyLock::new(|| {
    (0..20_000)
        .map(|line| format!("const line{line} = \"value {line}\"; // \\ done\n"))
        .collect()
});

/// `write` arguments with `size` characters of file content, and their JSON text.
fn write_call(size: usize) -> (Value, String) {
    let args = json!({ "path": "/src/file.ts", "content": &CONTENT[..size] });
    let text = pi_js::stringify(&args);
    (args, text)
}

fn deltas_of(text: &str, size: usize) -> Vec<String> {
    // The text is ASCII, so byte offsets are UTF-16 offsets.
    text.as_bytes()
        .chunks(size)
        .map(|chunk| String::from_utf8(chunk.to_vec()).unwrap())
        .collect()
}

type Events = Box<dyn Iterator<Item = String> + Send>;

/// A fetch whose response streams `events` as server-sent events, produced lazily.
fn sse_fetch(events: impl Fn() -> Events + Send + Sync + 'static) -> FetchFunction {
    Arc::new(move |_request| {
        let mut iterator = events();
        let chunks = std::iter::from_fn(move || {
            let mut chunk = String::new();
            for _ in 0..16 {
                match iterator.next() {
                    Some(next) => chunk.push_str(&next),
                    None => break,
                }
            }
            (!chunk.is_empty()).then(|| Ok::<_, std::io::Error>(bytes::Bytes::from(chunk)))
        });
        let body = reqwest::Body::wrap_stream(futures::stream::iter(chunks));
        let response = http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(body)
            .unwrap();
        Box::pin(async move { Ok(reqwest::Response::from(response)) })
    })
}

fn sse(data: &Value, event: Option<&str>) -> String {
    let event = event.map_or(String::new(), |event| format!("event: {event}\n"));
    format!("{event}data: {}\n\n", pi_js::stringify(data))
}

fn base_model(fields: Value) -> Model {
    let mut model = json!({
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200_000,
        "maxTokens": 64_000,
    });
    for (key, value) in fields.as_object().unwrap() {
        model[key] = value.clone();
    }
    serde_json::from_value(model).unwrap()
}

fn context() -> TranscriptContext {
    normalize_context(
        &serde_json::from_value::<Context>(
            json!({ "messages": [{ "role": "user", "content": "write", "timestamp": 0 }] }),
        )
        .unwrap(),
    )
}

fn anthropic_events(deltas: Vec<String>) -> Events {
    let start = [
        sse(
            &json!({
                "type": "message_start",
                "message": { "id": "msg_1", "model": "claude-test", "usage": { "input_tokens": 1, "output_tokens": 1 } },
            }),
            Some("message_start"),
        ),
        sse(
            &json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": { "type": "tool_use", "id": "toolu_1", "name": "write", "input": {} },
            }),
            Some("content_block_start"),
        ),
    ];
    let deltas = deltas.into_iter().map(|delta| {
        sse(
            &json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "input_json_delta", "partial_json": delta } }),
            Some("content_block_delta"),
        )
    });
    let end = [
        sse(
            &json!({ "type": "content_block_stop", "index": 0 }),
            Some("content_block_stop"),
        ),
        sse(
            &json!({ "type": "message_delta", "delta": { "stop_reason": "tool_use" }, "usage": { "output_tokens": 10 } }),
            Some("message_delta"),
        ),
        sse(&json!({ "type": "message_stop" }), Some("message_stop")),
    ];
    Box::new(start.into_iter().chain(deltas).chain(end))
}

fn responses_events(deltas: Vec<String>, text: String) -> impl Iterator<Item = Value> {
    let item = json!({
        "type": "function_call",
        "id": "fc_1",
        "call_id": "call_1",
        "name": "write",
        "arguments": "",
        "status": "in_progress",
    });
    let mut done_item = item.clone();
    done_item["arguments"] = json!(text);
    done_item["status"] = json!("completed");
    let start = std::iter::once(
        json!({ "type": "response.output_item.added", "output_index": 0, "sequence_number": 0, "item": item }),
    );
    let deltas = deltas.into_iter().map(|delta| {
        json!({
            "type": "response.function_call_arguments.delta",
            "output_index": 0,
            "item_id": "fc_1",
            "sequence_number": 0,
            "delta": delta,
        })
    });
    let end = [
        json!({
            "type": "response.function_call_arguments.done",
            "output_index": 0,
            "item_id": "fc_1",
            "sequence_number": 0,
            "arguments": text,
        }),
        json!({ "type": "response.output_item.done", "output_index": 0, "sequence_number": 0, "item": done_item }),
        json!({
            "type": "response.completed",
            "sequence_number": 0,
            "response": {
                "id": "resp_1",
                "status": "completed",
                "output": [],
                "usage": { "input_tokens": 1, "output_tokens": 1, "total_tokens": 2 },
            },
        }),
    ];
    start.chain(deltas).chain(end)
}

#[derive(Clone, Copy, Debug)]
enum Path {
    AnthropicMessages,
    OpenAICompletions,
    OpenAIResponses,
    MistralConversations,
    PiMessages,
    Faux,
}

impl Path {
    /// Stream one `write` call whose argument text arrives as `deltas`.
    fn stream(self, deltas: Vec<String>, args: &Value, text: &str) -> AssistantMessageEventStream {
        match self {
            Path::AnthropicMessages => pi_ai::api::anthropic_messages::stream(
                &base_model(json!({
                    "id": "claude-test",
                    "name": "c",
                    "api": "anthropic-messages",
                    "provider": "anthropic",
                    "baseUrl": "https://api.anthropic.com",
                })),
                &context(),
                Some(stream_options(
                    "sk-ant-test",
                    sse_fetch(move || anthropic_events(deltas.clone())),
                )),
            ),
            Path::OpenAIResponses => {
                let mut output: AssistantMessage = serde_json::from_value(json!({
                    "role": "assistant",
                    "content": [],
                    "api": "openai-responses",
                    "provider": "openai",
                    "model": "gpt-test",
                    "usage": {
                        "input": 0,
                        "output": 0,
                        "cacheRead": 0,
                        "cacheWrite": 0,
                        "totalTokens": 0,
                        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
                    },
                    "stopReason": "pending",
                    "timestamp": 0,
                }))
                .unwrap();
                let events = AssistantMessageEventStream::new();
                let model = base_model(json!({
                    "id": "gpt-test",
                    "name": "g",
                    "api": "openai-responses",
                    "provider": "openai",
                    "baseUrl": "https://api.openai.com/v1",
                }));
                let text = text.to_owned();
                let task_events = events.clone();
                tokio::spawn(async move {
                    task_events.push(AssistantMessageEvent::Start {
                        partial: output.clone(),
                    });
                    process_responses_stream(
                        futures::stream::iter(responses_events(deltas, text).map(Ok)),
                        &mut output,
                        &task_events,
                        &model,
                        None,
                    )
                    .await
                    .unwrap();
                    task_events.push(AssistantMessageEvent::Done {
                        reason: StopReason::ToolUse,
                        message: output,
                    });
                    task_events.end(None);
                });
                events
            }
            Path::Faux => {
                let faux = faux_provider(RegisterFauxProviderOptions {
                    token_size: Some(FauxTokenSize {
                        min: Some(8.0),
                        max: Some(8.0),
                    }),
                    ..RegisterFauxProviderOptions::default()
                });
                faux.set_responses(vec![
                    faux_assistant_message(
                        faux_tool_call(
                            "write",
                            args.as_object().unwrap().clone(),
                            FauxToolCallOptions {
                                id: Some("call_1".to_owned()),
                            },
                        ),
                        FauxAssistantMessageOptions {
                            stop_reason: Some(StopReason::ToolUse),
                            ..FauxAssistantMessageOptions::default()
                        },
                    )
                    .into(),
                ]);
                (faux.provider.stream_simple)(
                    faux.get_model(),
                    &context(),
                    Some(SimpleStreamOptions::default()),
                )
            }
            Path::OpenAICompletions => panic!("the openai-completions API comes in phase 7"),
            Path::MistralConversations => {
                panic!("the mistral-conversations API comes in phase 7")
            }
            Path::PiMessages => panic!("the pi-messages API comes in phase 7"),
        }
    }
}

fn stream_options(api_key: &str, fetch: FetchFunction) -> ProviderStreamOptions {
    ProviderStreamOptions {
        base: StreamOptions {
            base: ProviderRequestOptions {
                api_key: Some(api_key.to_owned()),
                fetch: Some(fetch),
                ..ProviderRequestOptions::default()
            },
            ..StreamOptions::default()
        },
        ..ProviderStreamOptions::default()
    }
}

/// Own keys a content block may carry; anything else is stream state leaking into partial messages.
fn block_keys(block_type: &str) -> &'static [&'static str] {
    match block_type {
        "text" => &["type", "text", "textSignature"],
        "thinking" => &["type", "thinking", "thinkingSignature", "redacted"],
        "toolCall" => &[
            "type",
            "id",
            "name",
            "arguments",
            "argumentsError",
            "thoughtSignature",
            "namespace",
        ],
        _ => &[],
    }
}

fn expect_no_stream_state(message: &AssistantMessage, label: &str) {
    for block in &message.content {
        let block = serde_json::to_value(block).unwrap();
        let block_type = block["type"].as_str().unwrap_or_default().to_owned();
        for key in block.as_object().unwrap().keys() {
            assert!(
                block_keys(&block_type).contains(&key.as_str()),
                "{label}: {block_type}.{key}"
            );
        }
    }
}

fn partial_of(event: &AssistantMessageEvent) -> &AssistantMessage {
    match event {
        AssistantMessageEvent::Done { message, .. } => message,
        AssistantMessageEvent::Error { error, .. } => error,
        AssistantMessageEvent::Start { partial }
        | AssistantMessageEvent::TextStart { partial, .. }
        | AssistantMessageEvent::TextDelta { partial, .. }
        | AssistantMessageEvent::TextEnd { partial, .. }
        | AssistantMessageEvent::ThinkingStart { partial, .. }
        | AssistantMessageEvent::ThinkingDelta { partial, .. }
        | AssistantMessageEvent::ThinkingEnd { partial, .. }
        | AssistantMessageEvent::ToolcallStart { partial, .. }
        | AssistantMessageEvent::ToolcallDelta { partial, .. }
        | AssistantMessageEvent::ToolcallEnd { partial, .. } => partial,
    }
}

fn event_type(event: &AssistantMessageEvent) -> String {
    serde_json::to_value(event).unwrap()["type"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn consume(
    events: AssistantMessageEventStream,
    mut on_event: impl FnMut(&AssistantMessageEvent),
) -> AssistantMessage {
    let mut iterator = events.iter();
    while let Some(event) = iterator.next().await {
        on_event(&event);
    }
    events.result().await
}

/// The `content` member of a tool call's arguments, as shared text.
fn shown_content(arguments: &SharedObject) -> Option<String> {
    match arguments.get("content") {
        Some(SharedJson::String(text)) => Some(text.with_str(str::to_owned)),
        _ => None,
    }
}

async fn shows_growing_partial_arguments(path: Path) {
    let (args, text) = write_call(5_000);
    let mut shown: isize = -1;
    let mut partials = 0;
    let expected_content = args["content"].as_str().unwrap().to_owned();
    let message = consume(path.stream(deltas_of(&text, 24), &args, &text), |event| {
        let partial = partial_of(event);
        expect_no_stream_state(partial, &event_type(event));
        let AssistantMessageEvent::ToolcallDelta { content_index, .. } = event else {
            return;
        };
        let Some(AssistantContent::ToolCall(call)) = partial.content.get(*content_index) else {
            return;
        };
        let Some(shown_content) = shown_content(&call.arguments) else {
            return;
        };
        partials += 1;
        assert!(expected_content.starts_with(&shown_content));
        assert!(shown_content.len() as isize >= shown);
        shown = shown_content.len() as isize;
    })
    .await;
    assert_eq!(message.stop_reason, StopReason::ToolUse);
    assert!(partials > 100, "{partials} partials");
    let content = serde_json::to_value(&message.content).unwrap();
    assert!(content[0]["id"].is_string());
    let mut content = content;
    content[0]["id"] = json!("<any>");
    assert_eq!(
        content,
        json!([{ "type": "toolCall", "id": "<any>", "name": "write", "arguments": args }])
    );
}

async fn allocates_linearly_in_the_argument_text(path: Path) {
    async fn run(path: Path, size: usize) -> usize {
        crate::streaming_json::allocated_bytes_async(async {
            let (args, text) = write_call(size);
            consume(path.stream(deltas_of(&text, 32), &args, &text), |_| {}).await
        })
        .await
    }
    let small = run(path, 25_000).await;
    let large = run(path, 250_000).await;
    // Ten times the text: linear growth is about 10x, re-parsing the accumulated text about 100x.
    assert!(
        (large as f64) / (small as f64) < 25.0,
        "small {small}, large {large}"
    );
    assert!(
        (large as f64) / (write_call(250_000).1.len() as f64) < 5_000.0,
        "large {large}"
    );
}

/// `collectGarbage()`: lets the runtime run the provider's task to its end, which drops what it holds.
async fn collect_garbage() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

async fn releases_the_stream_its_partial_messages_and_argument_snapshots(path: Path) {
    let mut references: Vec<Weak<SharedObject>> = Vec::new();
    {
        let (args, text) = write_call(2_000);
        let events = path.stream(deltas_of(&text, 16), &args, &text);
        let message = consume(events, |event| {
            let AssistantMessageEvent::ToolcallDelta {
                content_index,
                partial,
                ..
            } = event
            else {
                return;
            };
            if let Some(AssistantContent::ToolCall(call)) = partial.content.get(*content_index) {
                references.push(Arc::downgrade(call.arguments.shared()));
            }
        })
        .await;
        // The stream's result.
        if let Some(AssistantContent::ToolCall(call)) = message.content.first() {
            references.push(Arc::downgrade(call.arguments.shared()));
        }
    }
    collect_garbage().await;
    assert!(references.len() > 1);
    assert_eq!(
        references
            .iter()
            .filter(|reference| reference.upgrade().is_some())
            .count(),
        0
    );
}

mod anthropic_messages_tool_call_argument_streaming {
    use super::*;

    #[tokio::test]
    async fn shows_growing_partial_arguments_keeps_stream_state_off_every_partial_and_finishes_with_the_exact_arguments()
     {
        shows_growing_partial_arguments(Path::AnthropicMessages).await;
    }

    #[tokio::test]
    async fn allocates_linearly_in_the_argument_text() {
        super::allocates_linearly_in_the_argument_text(Path::AnthropicMessages).await;
    }

    #[tokio::test]
    async fn releases_the_stream_its_partial_messages_and_argument_snapshots_once_the_caller_drops_them()
     {
        releases_the_stream_its_partial_messages_and_argument_snapshots(Path::AnthropicMessages)
            .await;
    }
}

mod openai_completions_tool_call_argument_streaming {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the anthropic and openai-codex rows run"]
    async fn shows_growing_partial_arguments_keeps_stream_state_off_every_partial_and_finishes_with_the_exact_arguments()
     {
        shows_growing_partial_arguments(Path::OpenAICompletions).await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the anthropic and openai-codex rows run"]
    async fn allocates_linearly_in_the_argument_text() {
        super::allocates_linearly_in_the_argument_text(Path::OpenAICompletions).await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the anthropic and openai-codex rows run"]
    async fn releases_the_stream_its_partial_messages_and_argument_snapshots_once_the_caller_drops_them()
     {
        releases_the_stream_its_partial_messages_and_argument_snapshots(Path::OpenAICompletions)
            .await;
    }
}

mod openai_responses_tool_call_argument_streaming {
    use super::*;

    #[tokio::test]
    async fn shows_growing_partial_arguments_keeps_stream_state_off_every_partial_and_finishes_with_the_exact_arguments()
     {
        shows_growing_partial_arguments(Path::OpenAIResponses).await;
    }

    #[tokio::test]
    async fn allocates_linearly_in_the_argument_text() {
        super::allocates_linearly_in_the_argument_text(Path::OpenAIResponses).await;
    }

    #[tokio::test]
    async fn releases_the_stream_its_partial_messages_and_argument_snapshots_once_the_caller_drops_them()
     {
        releases_the_stream_its_partial_messages_and_argument_snapshots(Path::OpenAIResponses)
            .await;
    }
}

mod mistral_conversations_tool_call_argument_streaming {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: mistral-conversations; port with a provider task: api/mistral-conversations.ts, 904 lines; the anthropic and openai-codex rows run"]
    async fn shows_growing_partial_arguments_keeps_stream_state_off_every_partial_and_finishes_with_the_exact_arguments()
     {
        shows_growing_partial_arguments(Path::MistralConversations).await;
    }

    #[tokio::test]
    #[ignore = "phase 7: mistral-conversations; port with a provider task: api/mistral-conversations.ts, 904 lines; the anthropic and openai-codex rows run"]
    async fn allocates_linearly_in_the_argument_text() {
        super::allocates_linearly_in_the_argument_text(Path::MistralConversations).await;
    }

    #[tokio::test]
    #[ignore = "phase 7: mistral-conversations; port with a provider task: api/mistral-conversations.ts, 904 lines; the anthropic and openai-codex rows run"]
    async fn releases_the_stream_its_partial_messages_and_argument_snapshots_once_the_caller_drops_them()
     {
        releases_the_stream_its_partial_messages_and_argument_snapshots(Path::MistralConversations)
            .await;
    }
}

mod pi_messages_tool_call_argument_streaming {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: pi-messages; port with a provider task: api/pi-messages.ts, 445 lines; the anthropic and openai-codex rows run"]
    async fn shows_growing_partial_arguments_keeps_stream_state_off_every_partial_and_finishes_with_the_exact_arguments()
     {
        shows_growing_partial_arguments(Path::PiMessages).await;
    }

    #[tokio::test]
    #[ignore = "phase 7: pi-messages; port with a provider task: api/pi-messages.ts, 445 lines; the anthropic and openai-codex rows run"]
    async fn allocates_linearly_in_the_argument_text() {
        super::allocates_linearly_in_the_argument_text(Path::PiMessages).await;
    }

    #[tokio::test]
    #[ignore = "phase 7: pi-messages; port with a provider task: api/pi-messages.ts, 445 lines; the anthropic and openai-codex rows run"]
    async fn releases_the_stream_its_partial_messages_and_argument_snapshots_once_the_caller_drops_them()
     {
        releases_the_stream_its_partial_messages_and_argument_snapshots(Path::PiMessages).await;
    }
}

mod faux_tool_call_argument_streaming {
    use super::*;

    #[tokio::test]
    async fn shows_growing_partial_arguments_keeps_stream_state_off_every_partial_and_finishes_with_the_exact_arguments()
     {
        shows_growing_partial_arguments(Path::Faux).await;
    }

    #[tokio::test]
    async fn allocates_linearly_in_the_argument_text() {
        super::allocates_linearly_in_the_argument_text(Path::Faux).await;
    }

    #[tokio::test]
    async fn releases_the_stream_its_partial_messages_and_argument_snapshots_once_the_caller_drops_them()
     {
        releases_the_stream_its_partial_messages_and_argument_snapshots(Path::Faux).await;
    }
}

mod tool_call_stream_state_on_errors {
    use super::*;

    #[tokio::test]
    async fn leaves_no_stream_state_on_the_error_message_of_a_stream_cut_off_mid_call() {
        let (_, text) = write_call(2_000);
        let cut: Vec<String> = deltas_of(&text, 16).into_iter().take(20).collect();
        let message = consume(
            pi_ai::api::anthropic_messages::stream(
                &base_model(json!({
                    "id": "claude-test",
                    "name": "c",
                    "api": "anthropic-messages",
                    "provider": "anthropic",
                    "baseUrl": "https://api.anthropic.com",
                })),
                &context(),
                Some(stream_options(
                    "sk-ant-test",
                    sse_fetch(move || {
                        let mut events: Vec<String> = anthropic_events(cut.clone()).collect();
                        // Drop the block stop and the message end, as a dropped connection does.
                        events.truncate(events.len() - 3);
                        Box::new(events.into_iter())
                    }),
                )),
            ),
            |_| {},
        )
        .await;
        assert_eq!(message.stop_reason, StopReason::Error);
        expect_no_stream_state(&message, "error");
        // toMatchObject({ type: "toolCall", arguments: { path: "/src/file.ts" } })
        let block = serde_json::to_value(&message.content[0]).unwrap();
        assert_eq!(block["type"], "toolCall");
        assert_eq!(block["arguments"]["path"], "/src/file.ts");
    }
}
