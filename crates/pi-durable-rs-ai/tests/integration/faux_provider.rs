//! The `compat` module below is the global API these tests use: an api registry, the registration of a faux
//! provider in it, and the dispatch on `model.api`. A registration unregisters when dropped.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use pi_durable_rs_ai::{
    AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, CacheRetention, Context,
    FauxCore, JsonObject, Message, Model, ProviderRequestOptions, ProviderStreamOptions,
    StreamFunction, StreamOptions, TranscriptContext, UserMessage, UserMessageContent,
    create_faux_core, normalize_context,
};
use serde_json::Value;

mod compat {
    use super::*;

    /// The stream function of each api and the source that registered it.
    type ApiProviderRegistry =
        Mutex<HashMap<String, (StreamFunction<ProviderStreamOptions>, String)>>;

    static API_PROVIDER_REGISTRY: LazyLock<ApiProviderRegistry> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub struct FauxProviderRegistration {
        core: FauxCore,
        source_id: String,
    }

    impl Deref for FauxProviderRegistration {
        type Target = FauxCore;

        fn deref(&self) -> &FauxCore {
            &self.core
        }
    }

    impl FauxProviderRegistration {
        pub fn unregister(&self) {
            API_PROVIDER_REGISTRY
                .lock()
                .retain(|_, (_, source_id)| *source_id != self.source_id);
        }
    }

    impl Drop for FauxProviderRegistration {
        fn drop(&mut self) {
            self.unregister();
        }
    }

    pub fn register_faux_provider(
        options: pi_durable_rs_ai::RegisterFauxProviderOptions,
    ) -> FauxProviderRegistration {
        let core = create_faux_core(options);
        let source_id = format!("faux-provider-{}", next_source_number());
        API_PROVIDER_REGISTRY.lock().insert(
            core.api.clone(),
            (Arc::clone(&core.stream), source_id.clone()),
        );
        FauxProviderRegistration { core, source_id }
    }

    /// A counter keeps the source names distinct.
    fn next_source_number() -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// `stream()`: a stream from the provider registered for `model.api`, or the error it throws.
    pub fn stream(
        model: &Model,
        context: &Context,
        options: Option<ProviderStreamOptions>,
    ) -> Result<AssistantMessageEventStream, String> {
        let transcript: TranscriptContext = normalize_context(context);
        let provider = API_PROVIDER_REGISTRY
            .lock()
            .get(&model.api)
            .map(|(stream, _)| Arc::clone(stream))
            .ok_or_else(|| format!("No API provider registered for api: {}", model.api))?;
        Ok(provider(model, &transcript, options))
    }

    pub async fn complete(
        model: &Model,
        context: &Context,
        options: Option<ProviderStreamOptions>,
    ) -> Result<AssistantMessage, String> {
        let s = stream(model, context, options)?;
        Ok(s.result().await)
    }
}

use compat::{complete, register_faux_provider, stream};

async fn collect_events(stream_result: AssistantMessageEventStream) -> Vec<AssistantMessageEvent> {
    let mut events = Vec::new();
    let mut iterator = stream_result.iter();
    while let Some(event) = iterator.next().await {
        events.push(event);
    }
    events
}

/// `event.type`.
fn event_type(event: &AssistantMessageEvent) -> String {
    serde_json::to_value(event).unwrap()["type"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// `Date.now()`.
fn date_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

fn user(content: &str, timestamp: f64) -> Message {
    Message::User(UserMessage {
        content: UserMessageContent::Text(content.to_owned()),
        timestamp,
        ..UserMessage::default()
    })
}

fn hi() -> Context {
    Context {
        messages: vec![user("hi", date_now())],
        ..Context::default()
    }
}

fn object(value: Value) -> JsonObject {
    match value {
        Value::Object(object) => object,
        _ => panic!("not an object"),
    }
}

fn json<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap()
}

/// `{ sessionId, cacheRetention }`.
fn cache_options(
    session_id: Option<&str>,
    cache_retention: CacheRetention,
) -> ProviderStreamOptions {
    ProviderStreamOptions {
        base: StreamOptions {
            session_id: session_id.map(str::to_owned),
            cache_retention: Some(cache_retention),
            ..StreamOptions::default()
        },
        ..ProviderStreamOptions::default()
    }
}

mod faux_provider {
    use super::*;
    use pi_durable_rs_ai::{
        FauxAssistantMessageOptions, FauxModelDefinition, FauxResponseStep, FauxTokenSize,
        FauxToolCallOptions, RegisterFauxProviderOptions, StopReason, TextOrImageContent, Tool,
        ToolResultMessage, faux_assistant_message, faux_text, faux_thinking, faux_tool_call,
    };
    use pi_durable_rs_js::abort::AbortController;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    fn message(text: &str) -> FauxResponseStep {
        faux_assistant_message(text, FauxAssistantMessageOptions::default()).into()
    }

    fn content(message: &AssistantMessage) -> Value {
        json(&message.content)
    }

    #[tokio::test]
    async fn registers_a_custom_provider_and_estimates_usage() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("hello world")]);

        let context = Context {
            system_prompt: Some("Be concise.".to_owned()),
            messages: vec![user("hi there", date_now())],
            ..Context::default()
        };

        let response = complete(registration.get_model(), &context, None)
            .await
            .unwrap();
        assert_eq!(
            content(&response),
            json!([{ "type": "text", "text": "hello world" }])
        );
        assert!(response.usage.input > 0.0);
        assert!(response.usage.output > 0.0);
        assert_eq!(
            response.usage.total_tokens,
            response.usage.input + response.usage.output
        );
        assert_eq!(registration.state.lock().call_count, 1);
    }

    #[tokio::test]
    async fn supports_helper_blocks_for_text_thinking_and_tool_calls() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![
            faux_assistant_message(
                vec![
                    faux_thinking("think").into(),
                    faux_tool_call(
                        "echo",
                        object(json!({ "text": "hi" })),
                        FauxToolCallOptions::default(),
                    )
                    .into(),
                    faux_text("done").into(),
                ],
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..FauxAssistantMessageOptions::default()
                },
            )
            .into(),
        ]);

        let response = complete(registration.get_model(), &hi(), None)
            .await
            .unwrap();

        let mut actual = content(&response);
        // `id: expect.any(String)`.
        assert!(actual[1]["id"].is_string());
        actual[1]["id"] = json!("<any>");
        assert_eq!(
            actual,
            json!([
                { "type": "thinking", "thinking": "think" },
                { "type": "toolCall", "id": "<any>", "name": "echo", "arguments": { "text": "hi" } },
                { "type": "text", "text": "done" },
            ])
        );
        assert_eq!(response.stop_reason, StopReason::ToolUse);
    }

    #[test]
    fn carries_a_model_definition_s_rank_and_label() {
        let registration = register_faux_provider(RegisterFauxProviderOptions {
            models: Some(vec![
                FauxModelDefinition::new("plain"),
                FauxModelDefinition {
                    rank: Some(2.0),
                    label: Some("hf cache".to_owned()),
                    ..FauxModelDefinition::new("ranked")
                },
            ]),
            ..RegisterFauxProviderOptions::default()
        });
        let ranks: Vec<(Option<f64>, Option<&str>)> = registration
            .models
            .iter()
            .map(|model| (model.rank, model.label.as_deref()))
            .collect();
        assert_eq!(ranks, [(None, None), (Some(2.0), Some("hf cache"))]);
        let serialized = serde_json::to_value(&registration.models[1]).unwrap();
        assert_eq!(serialized["rank"], 2.0);
        assert_eq!(serialized["label"], "hf cache");
        assert!(
            serde_json::to_value(&registration.models[0])
                .unwrap()
                .get("rank")
                .is_none()
        );
    }

    #[tokio::test]
    async fn supports_multiple_models_with_per_model_reasoning_and_model_aware_factories() {
        let registration = register_faux_provider(RegisterFauxProviderOptions {
            models: Some(vec![
                FauxModelDefinition {
                    name: Some("Faux Fast".to_owned()),
                    reasoning: Some(false),
                    ..FauxModelDefinition::new("faux-fast")
                },
                FauxModelDefinition {
                    name: Some("Faux Thinker".to_owned()),
                    reasoning: Some(true),
                    ..FauxModelDefinition::new("faux-thinker")
                },
            ]),
            ..RegisterFauxProviderOptions::default()
        });
        let factory = || {
            FauxResponseStep::factory(|_context, _options, _state, model| {
                Ok(faux_assistant_message(
                    format!("{}:{}", model.id, model.reasoning),
                    FauxAssistantMessageOptions::default(),
                ))
            })
        };
        registration.set_responses(vec![factory(), factory()]);

        assert_eq!(
            registration
                .models
                .iter()
                .map(|model| model.id.as_str())
                .collect::<Vec<_>>(),
            vec!["faux-fast", "faux-thinker"]
        );
        assert!(std::ptr::eq(
            registration.get_model(),
            &registration.models[0]
        ));
        assert_eq!(
            registration
                .get_model_by_id("faux-fast")
                .map(|model| model.reasoning),
            Some(false)
        );
        assert_eq!(
            registration
                .get_model_by_id("faux-thinker")
                .map(|model| model.reasoning),
            Some(true)
        );

        let fast = complete(
            registration.get_model_by_id("faux-fast").unwrap(),
            &hi(),
            None,
        )
        .await
        .unwrap();
        let thinker = complete(
            registration.get_model_by_id("faux-thinker").unwrap(),
            &hi(),
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            content(&fast),
            json!([{ "type": "text", "text": "faux-fast:false" }])
        );
        assert_eq!(
            content(&thinker),
            json!([{ "type": "text", "text": "faux-thinker:true" }])
        );
    }

    #[tokio::test]
    async fn rewrites_api_provider_and_model_on_returned_messages() {
        let registration = register_faux_provider(RegisterFauxProviderOptions {
            api: Some("faux:test".to_owned()),
            provider: Some("faux-provider".to_owned()),
            models: Some(vec![FauxModelDefinition::new("faux-model")]),
            ..RegisterFauxProviderOptions::default()
        });
        registration.set_responses(vec![message("hello")]);

        let response = complete(registration.get_model(), &hi(), None)
            .await
            .unwrap();

        assert_eq!(response.api, "faux:test");
        assert_eq!(response.provider, "faux-provider");
        assert_eq!(response.model, "faux-model");
    }

    #[tokio::test]
    async fn consumes_queued_responses_in_order_and_errors_when_exhausted() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("first"), message("second")]);

        let context = hi();

        let first = complete(registration.get_model(), &context, None)
            .await
            .unwrap();
        let second = complete(registration.get_model(), &context, None)
            .await
            .unwrap();
        let exhausted = complete(registration.get_model(), &context, None)
            .await
            .unwrap();

        assert_eq!(
            content(&first),
            json!([{ "type": "text", "text": "first" }])
        );
        assert_eq!(
            content(&second),
            json!([{ "type": "text", "text": "second" }])
        );
        assert_eq!(exhausted.stop_reason, StopReason::Error);
        assert_eq!(
            exhausted.error_message.as_deref(),
            Some("No more faux responses queued")
        );
        assert_eq!(registration.get_pending_response_count(), 0);
        assert_eq!(registration.state.lock().call_count, 3);
    }

    #[tokio::test]
    async fn can_replace_and_append_queued_responses() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("first")]);

        let context = hi();
        let text = |text: &str| json!([{ "type": "text", "text": text }]);

        assert_eq!(
            content(
                &complete(registration.get_model(), &context, None)
                    .await
                    .unwrap()
            ),
            text("first")
        );
        assert_eq!(registration.get_pending_response_count(), 0);

        registration.set_responses(vec![message("second")]);
        assert_eq!(registration.get_pending_response_count(), 1);
        assert_eq!(
            content(
                &complete(registration.get_model(), &context, None)
                    .await
                    .unwrap()
            ),
            text("second")
        );

        registration.append_responses(vec![message("third"), message("fourth")]);
        assert_eq!(registration.get_pending_response_count(), 2);
        assert_eq!(
            content(
                &complete(registration.get_model(), &context, None)
                    .await
                    .unwrap()
            ),
            text("third")
        );
        assert_eq!(
            content(
                &complete(registration.get_model(), &context, None)
                    .await
                    .unwrap()
            ),
            text("fourth")
        );
        assert_eq!(registration.get_pending_response_count(), 0);
    }

    #[tokio::test]
    async fn supports_async_response_factories() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![FauxResponseStep::async_factory(
            |context, _options, state, _model| {
                let text = format!("{}:{}", context.messages.len(), state.call_count);
                async move {
                    Ok(faux_assistant_message(
                        text,
                        FauxAssistantMessageOptions::default(),
                    ))
                }
            },
        )]);

        let response = complete(registration.get_model(), &hi(), None)
            .await
            .unwrap();

        assert_eq!(
            content(&response),
            json!([{ "type": "text", "text": "1:1" }])
        );
    }

    #[tokio::test]
    async fn emits_an_error_when_a_response_factory_throws() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![FauxResponseStep::factory(
            |_context, _options, _state, _model| Err("boom".into()),
        )]);

        let events = collect_events(stream(registration.get_model(), &hi(), None).unwrap()).await;

        assert_eq!(events.len(), 1);
        assert_eq!(event_type(&events[0]), "error");
        if let AssistantMessageEvent::Error { error, .. } = &events[0] {
            assert_eq!(error.stop_reason, StopReason::Error);
            assert_eq!(error.error_message.as_deref(), Some("boom"));
        }
    }

    #[tokio::test]
    async fn rejects_a_queued_response_without_a_terminal_stop_reason() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![
            faux_assistant_message(
                "partial",
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::Pending),
                    ..FauxAssistantMessageOptions::default()
                },
            )
            .into(),
        ]);

        let events = collect_events(stream(registration.get_model(), &hi(), None).unwrap()).await;

        assert!(!events.iter().any(|event| event_type(event) == "done"));
        let terminal = events.last();
        assert_eq!(terminal.map(event_type).as_deref(), Some("error"));
        if let Some(AssistantMessageEvent::Error { error, .. }) = terminal {
            assert_eq!(error.stop_reason, StopReason::Error);
            assert_eq!(
                error.error_message.as_deref(),
                Some("Faux response ended without a stop reason")
            );
        }
    }

    #[tokio::test]
    async fn estimates_prompt_and_output_tokens_from_serialized_context() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("done")]);

        // `Type.Object({ text: Type.String() })` as TypeBox serializes it.
        let tool = Tool {
            name: "echo".to_owned(),
            description: "Echo back text".to_owned(),
            parameters: json!({
                "type": "object",
                "required": ["text"],
                "properties": { "text": { "type": "string" } },
            }),
            ..Tool::default()
        };
        let context = Context {
            system_prompt: Some("sys".to_owned()),
            messages: vec![
                Message::User(UserMessage {
                    content: UserMessageContent::Blocks(vec![
                        TextOrImageContent::Text(faux_text("hello")),
                        TextOrImageContent::Image(pi_durable_rs_ai::ImageContent::new(
                            "abcd",
                            "image/png",
                        )),
                    ]),
                    timestamp: 1.0,
                    ..UserMessage::default()
                }),
                Message::Assistant(faux_assistant_message(
                    "prior",
                    FauxAssistantMessageOptions::default(),
                )),
                Message::ToolResult(ToolResultMessage {
                    tool_call_id: "tool-1".to_owned(),
                    tool_name: "echo".to_owned(),
                    content: vec![TextOrImageContent::Text(faux_text("tool out"))],
                    is_error: false,
                    timestamp: 2.0,
                    ..ToolResultMessage::default()
                }),
            ],
            tools: Some(vec![tool.clone()]),
        };

        let response = complete(registration.get_model(), &context, None)
            .await
            .unwrap();
        let prompt_text = [
            "system:sys".to_owned(),
            "user:hello\n[image:image/png:4]".to_owned(),
            "assistant:prior".to_owned(),
            "toolResult:echo\ntool out".to_owned(),
            format!(
                "tools:{}",
                pi_durable_rs_js::to_string(&vec![tool]).unwrap()
            ),
        ]
        .join("\n\n");
        let expected_prompt_tokens =
            (pi_durable_rs_js::utf16_len(&prompt_text) as f64 / 4.0).ceil();
        let expected_output_tokens = ("done".len() as f64 / 4.0).ceil();

        assert_eq!(response.usage.input, expected_prompt_tokens);
        assert_eq!(response.usage.output, expected_output_tokens);
        assert_eq!(response.usage.cache_read, 0.0);
        assert_eq!(response.usage.cache_write, 0.0);
        assert_eq!(
            response.usage.total_tokens,
            expected_prompt_tokens + expected_output_tokens
        );
    }

    #[tokio::test]
    async fn does_not_share_cache_across_sessions_or_requests_without_sessionid() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("first"), message("second"), message("third")]);

        let mut context = Context {
            messages: vec![user("hello", date_now())],
            ..Context::default()
        };

        let first = complete(
            registration.get_model(),
            &context,
            Some(cache_options(Some("session-1"), CacheRetention::Short)),
        )
        .await
        .unwrap();
        assert!(first.usage.cache_write > 0.0);
        context.messages.push(Message::Assistant(first));
        context.messages.push(user("follow up", date_now() + 1.0));

        let second = complete(
            registration.get_model(),
            &context,
            Some(cache_options(Some("session-2"), CacheRetention::Short)),
        )
        .await
        .unwrap();
        assert_eq!(second.usage.cache_read, 0.0);
        assert!(second.usage.cache_write > 0.0);

        let third = complete(registration.get_model(), &context, None)
            .await
            .unwrap();
        assert_eq!(third.usage.cache_read, 0.0);
        assert_eq!(third.usage.cache_write, 0.0);
    }

    #[tokio::test]
    async fn simulates_prompt_caching_per_sessionid() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("first"), message("second")]);

        let mut context = Context {
            system_prompt: Some("Be concise.".to_owned()),
            messages: vec![user("hello", date_now())],
            ..Context::default()
        };

        let first = complete(
            registration.get_model(),
            &context,
            Some(cache_options(Some("session-1"), CacheRetention::Short)),
        )
        .await
        .unwrap();
        assert_eq!(first.usage.cache_read, 0.0);
        assert!(first.usage.cache_write > 0.0);

        context.messages.push(Message::Assistant(first));
        context.messages.push(user("follow up", date_now() + 1.0));

        let second = complete(
            registration.get_model(),
            &context,
            Some(cache_options(Some("session-1"), CacheRetention::Short)),
        )
        .await
        .unwrap();
        assert!(second.usage.cache_read > 0.0);
        assert!(second.usage.input + second.usage.cache_read > second.usage.input);
    }

    #[tokio::test]
    async fn counts_cached_characters_up_to_the_first_difference_in_the_joined_prompt() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("a"), message("b"), message("c")]);
        let options = || Some(cache_options(Some("session-1"), CacheRetention::Short));
        let user = |content: &str| user(content, 1.0);
        let messages = |messages: Vec<Message>| Context {
            messages,
            ..Context::default()
        };
        // `toMatchObject({ input, cacheRead, cacheWrite })`.
        let usage = |message: &AssistantMessage| {
            (
                message.usage.input,
                message.usage.cache_read,
                message.usage.cache_write,
            )
        };

        // Prompt texts: "user:hello world" (16 characters), then 16 + 2 + "user:next" (9) = 27.
        let first = complete(
            registration.get_model(),
            &messages(vec![user("hello world")]),
            options(),
        )
        .await
        .unwrap();
        assert_eq!(usage(&first), (0.0, 0.0, 4.0));
        let extended = complete(
            registration.get_model(),
            &messages(vec![user("hello world"), user("next")]),
            options(),
        )
        .await
        .unwrap();
        assert_eq!(usage(&extended), (0.0, 4.0, 3.0));

        // The first message now differs after "user:hello w" (12 characters): "user:hello wide" + 2 + 9 = 26.
        let edited = complete(
            registration.get_model(),
            &messages(vec![user("hello wide"), user("next")]),
            options(),
        )
        .await
        .unwrap();
        assert_eq!(usage(&edited), (0.0, 3.0, 4.0));
    }

    #[tokio::test]
    async fn does_not_simulate_caching_when_cacheretention_is_none() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("first"), message("second")]);

        let mut context = Context {
            messages: vec![user("hello", date_now())],
            ..Context::default()
        };

        complete(
            registration.get_model(),
            &context,
            Some(cache_options(Some("session-1"), CacheRetention::None)),
        )
        .await
        .unwrap();
        context
            .messages
            .push(Message::Assistant(faux_assistant_message(
                "first",
                FauxAssistantMessageOptions::default(),
            )));
        context.messages.push(user("follow up", date_now() + 1.0));
        let second = complete(
            registration.get_model(),
            &context,
            Some(cache_options(Some("session-1"), CacheRetention::None)),
        )
        .await
        .unwrap();
        assert_eq!(second.usage.cache_read, 0.0);
        assert_eq!(second.usage.cache_write, 0.0);
    }

    #[tokio::test]
    async fn streams_thinking_text_and_partial_tool_call_deltas() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![
            faux_assistant_message(
                vec![
                    faux_thinking("thinking text").into(),
                    faux_text("answer text").into(),
                    faux_tool_call(
                        "echo",
                        object(json!({ "text": "hi", "count": 12 })),
                        FauxToolCallOptions {
                            id: Some("tool-1".to_owned()),
                        },
                    )
                    .into(),
                ],
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..FauxAssistantMessageOptions::default()
                },
            )
            .into(),
        ]);

        let mut events: Vec<String> = Vec::new();
        let mut tool_call_deltas: Vec<String> = Vec::new();
        let s = stream(registration.get_model(), &hi(), None).unwrap();
        let mut iterator = s.iter();
        while let Some(event) = iterator.next().await {
            events.push(event_type(&event));
            if let AssistantMessageEvent::ToolcallDelta { delta, .. } = event {
                tool_call_deltas.push(delta);
            }
        }

        for expected in [
            "thinking_start",
            "thinking_delta",
            "text_start",
            "text_delta",
            "toolcall_start",
            "toolcall_delta",
            "toolcall_end",
        ] {
            assert!(events.iter().any(|event| event == expected), "{expected}");
        }
        assert!(tool_call_deltas.len() > 1);
        assert_eq!(
            serde_json::from_str::<Value>(&tool_call_deltas.join("")).unwrap(),
            json!({ "text": "hi", "count": 12 })
        );
    }

    #[tokio::test]
    async fn streams_an_exact_event_order_for_fixed_size_chunks() {
        let registration = register_faux_provider(RegisterFauxProviderOptions {
            token_size: Some(FauxTokenSize {
                min: Some(1.0),
                max: Some(1.0),
            }),
            ..RegisterFauxProviderOptions::default()
        });
        registration.set_responses(vec![
            faux_assistant_message(
                vec![
                    faux_thinking("go").into(),
                    faux_text("ok").into(),
                    faux_tool_call(
                        "echo",
                        JsonObject::new(),
                        FauxToolCallOptions {
                            id: Some("tool-1".to_owned()),
                        },
                    )
                    .into(),
                ],
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..FauxAssistantMessageOptions::default()
                },
            )
            .into(),
        ]);

        let events = collect_events(stream(registration.get_model(), &hi(), None).unwrap()).await;

        let first = json(&events[0]);
        assert_eq!(first["type"], "start");
        assert_eq!(first["partial"]["stopReason"], "pending");
        assert_eq!(
            events.iter().map(event_type).collect::<Vec<_>>(),
            vec![
                "start",
                "thinking_start",
                "thinking_delta",
                "thinking_end",
                "text_start",
                "text_delta",
                "text_end",
                "toolcall_start",
                "toolcall_delta",
                "toolcall_end",
                "done",
            ]
        );
    }

    #[tokio::test]
    async fn streams_multiple_tool_calls_in_one_message() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        let call = |text: &str, id: &str| {
            faux_tool_call(
                "echo",
                object(json!({ "text": text })),
                FauxToolCallOptions {
                    id: Some(id.to_owned()),
                },
            )
            .into()
        };
        registration.set_responses(vec![
            faux_assistant_message(
                vec![call("one", "tool-1"), call("two", "tool-2")],
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..FauxAssistantMessageOptions::default()
                },
            )
            .into(),
        ]);

        let events = collect_events(stream(registration.get_model(), &hi(), None).unwrap()).await;

        assert_eq!(
            events
                .iter()
                .filter(|event| event_type(event) == "toolcall_start")
                .count(),
            2
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event_type(event) == "toolcall_end")
                .count(),
            2
        );
    }

    /// The test body of the two explicit terminal message cases.
    async fn streams_an_explicit_terminal_message(stop_reason: StopReason, error_message: &str) {
        let registration = register_faux_provider(RegisterFauxProviderOptions {
            token_size: Some(FauxTokenSize {
                min: Some(2.0),
                max: Some(2.0),
            }),
            ..RegisterFauxProviderOptions::default()
        });
        registration.set_responses(vec![
            AssistantMessage {
                stop_reason,
                error_message: Some(error_message.to_owned()),
                ..faux_assistant_message("partial", FauxAssistantMessageOptions::default())
            }
            .into(),
        ]);

        let events = collect_events(stream(registration.get_model(), &hi(), None).unwrap()).await;

        assert_eq!(
            events.iter().map(event_type).collect::<Vec<_>>(),
            vec!["start", "text_start", "text_delta", "text_end", "error"]
        );
        let terminal = &events[events.len() - 1];
        assert_eq!(event_type(terminal), "error");
        if let AssistantMessageEvent::Error { reason, error } = terminal {
            assert_eq!(*reason, stop_reason);
            assert_eq!(error.stop_reason, stop_reason);
            assert_eq!(error.error_message.as_deref(), Some(error_message));
        }
    }

    #[tokio::test]
    async fn streams_an_explicit_assistant_error_message_as_a_terminal_error() {
        streams_an_explicit_terminal_message(StopReason::Error, "upstream failed").await;
    }

    #[tokio::test]
    async fn streams_an_explicit_assistant_aborted_message_as_a_terminal_error() {
        streams_an_explicit_terminal_message(StopReason::Aborted, "Request was aborted").await;
    }

    fn paced(tokens_per_second: f64) -> RegisterFauxProviderOptions {
        RegisterFauxProviderOptions {
            tokens_per_second: Some(tokens_per_second),
            token_size: Some(FauxTokenSize {
                min: Some(3.0),
                max: Some(3.0),
            }),
            ..RegisterFauxProviderOptions::default()
        }
    }

    fn with_signal(controller: &AbortController) -> Option<ProviderStreamOptions> {
        Some(ProviderStreamOptions {
            base: StreamOptions {
                base: ProviderRequestOptions {
                    signal: Some(controller.signal().clone()),
                    ..ProviderRequestOptions::default()
                },
                ..StreamOptions::default()
            },
            ..ProviderStreamOptions::default()
        })
    }

    #[tokio::test]
    async fn supports_aborting_before_the_first_chunk() {
        let registration = register_faux_provider(paced(50.0));
        registration.set_responses(vec![message("abcdefghijklmnopqrstuvwxyz")]);

        let controller = AbortController::new();
        controller.abort(None);
        let events = collect_events(
            stream(registration.get_model(), &hi(), with_signal(&controller)).unwrap(),
        )
        .await;

        assert_eq!(events.len(), 1);
        assert_eq!(event_type(&events[0]), "error");
        if let AssistantMessageEvent::Error { reason, error } = &events[0] {
            assert_eq!(*reason, StopReason::Aborted);
            assert_eq!(error.stop_reason, StopReason::Aborted);
        }
    }

    /// Streams `response` paced at 100 tokens per second and aborts on the first event of type `delta_type`. Returns
    /// the event types and how many `delta_type` events came.
    async fn abort_on_first(response: FauxResponseStep, delta_type: &str) -> (Vec<String>, usize) {
        let registration = register_faux_provider(paced(100.0));
        registration.set_responses(vec![response]);

        let controller = AbortController::new();
        let mut events: Vec<String> = Vec::new();
        let mut delta_count = 0;
        let s = stream(registration.get_model(), &hi(), with_signal(&controller)).unwrap();
        let mut iterator = s.iter();
        while let Some(event) = iterator.next().await {
            let r#type = event_type(&event);
            if r#type == delta_type {
                delta_count += 1;
                controller.abort(None);
            }
            events.push(r#type);
        }
        (events, delta_count)
    }

    fn contains(events: &[String], r#type: &str) -> bool {
        events.iter().any(|event| event == r#type)
    }

    #[tokio::test]
    async fn supports_aborting_mid_text_stream_when_paced() {
        let (events, text_delta_count) =
            abort_on_first(message("abcdefghijklmnopqrstuvwxyz"), "text_delta").await;

        assert_eq!(text_delta_count, 1);
        assert!(contains(&events, "text_start"));
        assert!(contains(&events, "text_delta"));
        assert!(contains(&events, "error"));
        assert!(!contains(&events, "text_end"));
    }

    #[tokio::test]
    async fn supports_aborting_mid_thinking_stream_when_paced() {
        let response = AssistantMessage {
            content: vec![faux_thinking("abcdefghijklmnopqrstuvwxyz").into()],
            ..faux_assistant_message("ignored", FauxAssistantMessageOptions::default())
        };
        let (events, thinking_delta_count) =
            abort_on_first(response.into(), "thinking_delta").await;

        assert_eq!(thinking_delta_count, 1);
        assert!(contains(&events, "thinking_start"));
        assert!(contains(&events, "thinking_delta"));
        assert!(contains(&events, "error"));
        assert!(!contains(&events, "thinking_end"));
    }

    #[tokio::test]
    async fn supports_aborting_mid_toolcall_stream_when_paced() {
        let response = AssistantMessage {
            content: vec![
                faux_tool_call(
                    "echo",
                    object(json!({ "text": "abcdefghijklmnopqrstuvwxyz", "count": 123456789 })),
                    FauxToolCallOptions {
                        id: Some("tool-1".to_owned()),
                    },
                )
                .into(),
            ],
            stop_reason: StopReason::ToolUse,
            ..faux_assistant_message("done", FauxAssistantMessageOptions::default())
        };
        let (events, tool_call_delta_count) =
            abort_on_first(response.into(), "toolcall_delta").await;

        assert_eq!(tool_call_delta_count, 1);
        assert!(contains(&events, "toolcall_start"));
        assert!(contains(&events, "toolcall_delta"));
        assert!(contains(&events, "error"));
        assert!(!contains(&events, "toolcall_end"));
    }

    #[tokio::test]
    async fn unregisters_the_provider() {
        let registration = register_faux_provider(RegisterFauxProviderOptions::default());
        registration.set_responses(vec![message("hello")]);
        registration.unregister();

        assert_eq!(
            complete(registration.get_model(), &hi(), None).await.err(),
            Some(format!(
                "No API provider registered for api: {}",
                registration.api
            ))
        );
    }
}
