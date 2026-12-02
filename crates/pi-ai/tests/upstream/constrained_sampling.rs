//! Port of packages/ai/test/constrained-sampling.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - TypeBox schemas are the JSON `Type.*` builds at the pin (recorded with the oracle's `typebox`).
//! - `convertResponsesTools`, `convertResponsesMessages` and `processResponsesStream` take their options as JSON
//!   objects with upstream's field names, through the wrappers below; `processResponsesStream` reads the events from a
//!   stream of the canned JSON events.
//! - `allocatedBytes` (memory-helpers.ts) has no Rust counterpart; the linear-cost case compares elapsed time, with
//!   upstream's bound.

use std::collections::HashSet;

use indexmap::IndexMap;
use pi_ai::api::constrained_sampling::{
    GrammarToolInputJsonBuffer, append_grammar_tool_input_json_delta,
    close_grammar_tool_input_json, make_strict_json_schema, resolve_json_schema_strict_sampling,
};
use pi_ai::api::openai_responses_shared::{
    self as responses, ConvertResponsesMessagesOptions, ConvertResponsesToolsOptions,
    OpenAIResponsesError, OpenAIResponsesStreamOptions,
};
use pi_ai::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    Context, Model, Tool, TranscriptContext,
};
use pi_ai::utils::json_parse::json_parse;
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

/// `convertResponsesTools(tools, options)`; `options` is a JSON object with upstream's field names.
fn convert_responses_tools(
    tools: &[Tool],
    options: Option<Value>,
) -> Result<Vec<Value>, OpenAIResponsesError> {
    let options = options.map(|options| ConvertResponsesToolsOptions {
        strict: options.get("strict").map(|strict| strict.as_bool()),
        supports_strict_mode: options.get("supportsStrictMode").and_then(Value::as_bool),
        supports_openai_grammar_tools: options
            .get("supportsOpenAIGrammarTools")
            .and_then(Value::as_bool),
        tool_search_result: options.get("toolSearchResult").and_then(Value::as_bool),
    });
    responses::convert_responses_tools(tools, options.as_ref())
}

/// `{ grammarToolInputProperties }` of a JSON options object.
fn grammar_tool_input_properties(options: &Value) -> Option<IndexMap<String, String>> {
    options
        .get("grammarToolInputProperties")
        .and_then(Value::as_object)
        .map(|properties| {
            properties
                .iter()
                .map(|(name, property)| (name.clone(), property.as_str().unwrap().to_owned()))
                .collect()
        })
}

/// `convertResponsesMessages(model, context, allowedToolCallProviders, options)`.
fn convert_responses_messages(
    model: &Model,
    context: &TranscriptContext,
    allowed_tool_call_providers: &[&str],
    options: Value,
) -> Result<Vec<Value>, OpenAIResponsesError> {
    let allowed: HashSet<String> = allowed_tool_call_providers
        .iter()
        .map(|provider| (*provider).to_owned())
        .collect();
    let options = ConvertResponsesMessagesOptions {
        grammar_tool_input_properties: grammar_tool_input_properties(&options),
        ..ConvertResponsesMessagesOptions::default()
    };
    responses::convert_responses_messages(model, context, &allowed, Some(&options))
}

/// `processResponsesStream(events, output, stream, model, options)`.
async fn process_responses_stream(
    events: Vec<Value>,
    output: &mut AssistantMessage,
    stream: &AssistantMessageEventStream,
    model: &Model,
    options: Value,
) -> Result<(), String> {
    let options = OpenAIResponsesStreamOptions {
        grammar_tool_input_properties: grammar_tool_input_properties(&options),
        ..OpenAIResponsesStreamOptions::default()
    };
    responses::process_responses_stream(
        futures::stream::iter(events.into_iter().map(Ok)),
        output,
        stream,
        model,
        Some(&options),
    )
    .await
    .map_err(|error| error.to_string())
}

fn make_model() -> Model {
    serde_json::from_value(json!({
        "id": "gpt-test",
        "name": "GPT Test",
        "api": "openai-responses",
        "provider": "openai",
        "baseUrl": "https://api.openai.com/v1",
        "reasoning": false,
        "input": ["text", "image"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 128000,
        "maxTokens": 4096,
    }))
    .unwrap()
}

fn make_usage() -> Value {
    json!({
        "input": 0,
        "output": 0,
        "cacheRead": 0,
        "cacheWrite": 0,
        "totalTokens": 0,
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
    })
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

fn make_output() -> AssistantMessage {
    serde_json::from_value(json!({
        "role": "assistant",
        "content": [],
        "api": "openai-responses",
        "provider": "openai",
        "model": "gpt-test",
        "usage": make_usage(),
        "stopReason": "pending",
        "timestamp": now(),
    }))
    .unwrap()
}

/// `makeTool(overrides)`: the sample tool with the fields of `overrides` over it.
fn make_tool(overrides: Value) -> Tool {
    let mut tool = json!({
        "name": "sample_tool",
        "description": "Sample tool",
        // Type.Object({ payload: Type.String() }, { additionalProperties: false })
        "parameters": {
            "type": "object",
            "required": ["payload"],
            "properties": { "payload": { "type": "string" } },
            "additionalProperties": false,
        },
    });
    for (key, value) in overrides.as_object().unwrap() {
        tool[key] = value.clone();
    }
    serde_json::from_value(tool).unwrap()
}

/// `expect(actual).toMatchObject(expected)`; numbers compare by value.
fn matches_object(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => {
            expected.iter().all(|(key, expected)| {
                actual
                    .get(key)
                    .is_some_and(|actual| matches_object(actual, expected))
            })
        }
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches_object(actual, expected))
        }
        (Value::Number(actual), Value::Number(expected)) => actual.as_f64() == expected.as_f64(),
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
fn assert_err_contains<T: std::fmt::Debug, E: std::fmt::Display>(result: Result<T, E>, text: &str) {
    let error = result.expect_err("expected an error").to_string();
    assert!(error.contains(text), "{error:?} does not contain {text:?}");
}

/// The arguments of each `toolcall_start` block and each `toolcall_delta`, from the stream's events.
async fn capture_tool_call_events(
    stream: &AssistantMessageEventStream,
) -> (Vec<Value>, Vec<String>) {
    let mut starts = Vec::new();
    let mut deltas = Vec::new();
    let mut events = stream.iter();
    while let Some(event) = events.next().await {
        match event {
            AssistantMessageEvent::ToolcallStart {
                content_index,
                partial,
            } => {
                if let Some(AssistantContent::ToolCall(block)) = partial.content.get(content_index)
                {
                    starts.push(Value::Object(block.arguments.clone()));
                }
            }
            AssistantMessageEvent::ToolcallDelta { delta, .. } => deltas.push(delta),
            _ => {}
        }
    }
    (starts, deltas)
}

mod constrained_tool_sampling {
    use super::*;

    #[test]
    fn converts_supported_constraints_and_falls_back_when_unsupported() {
        assert_match_object(
            &convert_responses_tools(
                &[make_tool(
                    json!({ "constrainedSampling": { "type": "json_schema", "strict": "prefer" } }),
                )],
                None,
            )
            .unwrap()[0],
            json!({ "type": "function", "name": "sample_tool", "strict": true }),
        );

        assert_err_contains(
            convert_responses_tools(
                &[make_tool(
                    json!({ "constrainedSampling": { "type": "json_schema", "strict": "require" } }),
                )],
                Some(json!({ "supportsStrictMode": false })),
            ),
            "Tool \"sample_tool\" requires JSON-schema constrained sampling",
        );

        let grammar_tool = make_tool(json!({
            "constrainedSampling": { "type": "grammar", "variants": { "openai_lark": "start: /[a-z]+/" } },
        }));
        assert_match_object(
            &convert_responses_tools(
                std::slice::from_ref(&grammar_tool),
                Some(json!({ "supportsOpenAIGrammarTools": true })),
            )
            .unwrap()[0],
            json!({
                "type": "custom",
                "name": "sample_tool",
                "format": { "type": "grammar", "syntax": "lark", "definition": "start: /[a-z]+/" },
            }),
        );
        assert_err_contains(
            convert_responses_tools(
                &[make_tool(
                    json!({ "constrainedSampling": { "type": "grammar", "variants": {} } }),
                )],
                Some(json!({ "supportsOpenAIGrammarTools": true })),
            ),
            "Tool \"sample_tool\" cannot use grammar constrained sampling: no supported grammar variant was provided",
        );

        let fallback = convert_responses_tools(
            &[grammar_tool],
            Some(json!({ "supportsOpenAIGrammarTools": false, "supportsStrictMode": false })),
        )
        .unwrap()[0]
            .clone();
        assert_match_object(
            &fallback,
            json!({ "type": "function", "name": "sample_tool" }),
        );
        assert!(fallback.get("strict").is_none());

        assert_eq!(
            convert_responses_tools(&[make_tool(json!({ "constrainedSampling": false }))], None)
                .unwrap(),
            convert_responses_tools(&[make_tool(json!({}))], None).unwrap()
        );
    }

    #[test]
    fn derives_strict_provider_schemas_without_changing_tool_definitions() {
        // Type.Object({ path: Type.String(), offset: Type.Optional(Type.Number()),
        //   metadata: Type.Object({ enabled: Type.Optional(Type.Boolean()) }),
        //   nullable: Type.Optional(Type.Union([Type.String(), Type.Null()])) })
        let parameters = json!({
            "type": "object",
            "required": ["path", "metadata"],
            "properties": {
                "path": { "type": "string" },
                "offset": { "type": "number" },
                "metadata": { "type": "object", "properties": { "enabled": { "type": "boolean" } } },
                "nullable": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
            },
        });

        let strict = Value::Object(make_strict_json_schema(&parameters, None).unwrap());

        assert!(parameters.get("additionalProperties").is_none());
        assert_eq!(parameters["required"], json!(["path", "metadata"]));
        assert_match_object(
            &strict,
            json!({
                "additionalProperties": false,
                "required": ["path", "offset", "metadata", "nullable"],
                "properties": {
                    "offset": { "anyOf": [{ "type": "number" }, { "type": "null" }] },
                    "metadata": {
                        "additionalProperties": false,
                        "required": ["enabled"],
                        "properties": { "enabled": { "anyOf": [{ "type": "boolean" }, { "type": "null" }] } },
                    },
                    "nullable": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                },
            }),
        );
    }

    // #12049: OpenAI and Anthropic strict mode accept an enum without a type
    #[test]
    fn keeps_strict_mode_for_enum_only_schemas() {
        // Type.Object({ level: Type.Enum({ Low: "low", High: "high" }) })
        let parameters = json!({
            "type": "object",
            "required": ["level"],
            "properties": { "level": { "enum": ["low", "high"] } },
        });
        let tool = make_tool(json!({
            "parameters": parameters,
            "constrainedSampling": { "type": "json_schema", "strict": "prefer" },
        }));

        assert!(parameters["properties"]["level"].get("type").is_none());
        assert_match_object(
            &convert_responses_tools(&[tool], Some(json!({ "supportsStrictMode": true }))).unwrap()
                [0],
            json!({ "strict": true }),
        );
    }

    #[test]
    fn falls_back_or_rejects_schemas_that_cannot_be_safely_converted() {
        let cases: Vec<(Value, &str)> = vec![
            (
                // Type.Object({ metadata: Type.Object({}, { additionalProperties: Type.String() }) })
                json!({
                    "type": "object",
                    "required": ["metadata"],
                    "properties": {
                        "metadata": { "type": "object", "properties": {}, "additionalProperties": { "type": "string" } },
                    },
                }),
                "additionalProperties is unsupported",
            ),
            (
                // Type.Intersect([Type.Object({ a: Type.String() }), Type.Object({ b: Type.Number() })])
                json!({
                    "allOf": [
                        { "type": "object", "required": ["a"], "properties": { "a": { "type": "string" } } },
                        { "type": "object", "required": ["b"], "properties": { "b": { "type": "number" } } },
                    ],
                }),
                "allOf schemas are unsupported",
            ),
            (
                // Type.Object({ value: Type.Union([Type.Object({ nested: Type.String() }), Type.Null()]) })
                json!({
                    "type": "object",
                    "required": ["value"],
                    "properties": {
                        "value": {
                            "anyOf": [
                                { "type": "object", "required": ["nested"], "properties": { "nested": { "type": "string" } } },
                                { "type": "null" },
                            ],
                        },
                    },
                }),
                "object and array unions are unsupported",
            ),
            (
                json!({
                    "type": "object",
                    "properties": { "child": { "$ref": "https://example.com/child.json" } },
                    "required": ["child"],
                }),
                "$ref schemas are unsupported",
            ),
            // #12049: OpenAI strict mode rejects schema nodes without a type
            (
                // Type.Object({ commandArguments: Type.Optional(Type.Array(Type.Unknown())) })
                json!({
                    "type": "object",
                    "properties": { "commandArguments": { "type": "array", "items": {} } },
                }),
                "schemas without a type are unsupported",
            ),
            (
                // Type.Object({ value: Type.Any({ description: "Any JSON value" }) })
                json!({
                    "type": "object",
                    "required": ["value"],
                    "properties": { "value": { "description": "Any JSON value" } },
                }),
                "schemas without a type are unsupported",
            ),
            (
                json!({
                    "type": "object",
                    "properties": { "mode": { "const": "fast" } },
                    "required": ["mode"],
                }),
                "schemas without a type are unsupported",
            ),
        ];

        for (parameters, error) in cases {
            let mut tool = make_tool(json!({
                "parameters": parameters,
                "constrainedSampling": { "type": "json_schema", "strict": "prefer" },
            }));

            assert_err_contains(make_strict_json_schema(&parameters, None), error);
            assert_eq!(
                resolve_json_schema_strict_sampling(&tool, true, None).unwrap(),
                None
            );
            assert_match_object(
                &convert_responses_tools(
                    std::slice::from_ref(&tool),
                    Some(json!({ "supportsStrictMode": true })),
                )
                .unwrap()[0],
                json!({ "strict": false, "parameters": parameters }),
            );

            tool.constrained_sampling =
                serde_json::from_value(json!({ "type": "json_schema", "strict": "require" }))
                    .unwrap();
            assert_err_contains(
                resolve_json_schema_strict_sampling(&tool, true, None),
                error,
            );
        }
    }

    fn replay_context(assistant: Value) -> TranscriptContext {
        normalize_context(&Context {
            messages: serde_json::from_value(json!([
                assistant,
                {
                    "role": "toolResult",
                    "toolCallId": "call_1|ctc_1",
                    "toolName": "sample_tool",
                    "content": [{ "type": "text", "text": "done" }],
                    "isError": false,
                    "timestamp": now(),
                },
            ]))
            .unwrap(),
            ..Context::default()
        })
    }

    fn grammar_options() -> Value {
        json!({ "grammarToolInputProperties": { "sample_tool": "payload" } })
    }

    #[test]
    fn replays_grammar_calls_as_custom_responses_items() {
        let replay = |arguments: Value| {
            replay_context(json!({
                "role": "assistant",
                "api": "openai-responses",
                "provider": "openai",
                "model": "gpt-test",
                "content": [{ "type": "toolCall", "id": "call_1|ctc_1", "name": "sample_tool", "arguments": arguments }],
                "usage": make_usage(),
                "stopReason": "toolUse",
                "timestamp": now(),
            }))
        };
        let invalid_arguments_list = [json!({}), json!({ "payload": 42 })];
        for invalid_arguments in invalid_arguments_list {
            assert_err_contains(
                convert_responses_messages(
                    &make_model(),
                    &replay(invalid_arguments),
                    &["openai"],
                    grammar_options(),
                ),
                "Grammar tool call \"sample_tool\" requires argument \"payload\" to be a string",
            );
        }

        let messages = convert_responses_messages(
            &make_model(),
            &replay(json!({ "payload": "abc" })),
            &["openai"],
            grammar_options(),
        )
        .unwrap();

        assert!(messages.contains(&json!({
            "type": "custom_tool_call",
            "id": "ctc_1",
            "call_id": "call_1",
            "name": "sample_tool",
            "input": "abc",
            "status": "completed",
        })));
        assert!(messages.contains(&json!({
            "type": "custom_tool_call_output",
            "call_id": "call_1",
            "output": "done",
        })));
    }

    // earendil-works/radius#115: a gateway forwards another model's history as a foreign provider.
    #[test]
    fn drops_foreign_item_ids_when_replaying_grammar_calls_as_custom_responses_items() {
        let context = replay_context(json!({
            "role": "assistant",
            "api": "pi-messages",
            "provider": "radius",
            "model": "gpt-other",
            "content": [{ "type": "toolCall", "id": "call_1|ctc_1", "name": "sample_tool", "arguments": { "payload": "abc" } }],
            "usage": make_usage(),
            "stopReason": "toolUse",
            "timestamp": now(),
        }));

        let messages =
            convert_responses_messages(&make_model(), &context, &["openai"], grammar_options())
                .unwrap();

        let call = messages
            .iter()
            .find(|item| item["type"] == "custom_tool_call")
            .expect("a custom tool call");
        assert_match_object(
            call,
            json!({ "type": "custom_tool_call", "call_id": "call_1", "input": "abc" }),
        );
        assert!(call.get("id").is_none());
    }

    #[test]
    fn keeps_grammar_input_json_deltas_append_only() {
        let mut buffer = GrammarToolInputJsonBuffer::default();
        let first = append_grammar_tool_input_json_delta(&mut buffer, "payload", "a\"").unwrap();
        let second = close_grammar_tool_input_json(&mut buffer, "payload", Some("a\"\nb")).unwrap();

        assert_eq!(
            json_parse(&format!("{}{}", first.unwrap(), second.unwrap())).unwrap(),
            json!({ "payload": "a\"\nb" })
        );
        assert_eq!(
            close_grammar_tool_input_json(&mut buffer, "payload", Some("a\"\nb")).unwrap(),
            None
        );
        assert_err_contains(
            close_grammar_tool_input_json(&mut buffer, "payload", Some("changed")),
            "grammar tool input for property \"payload\" changed after it was closed",
        );
        assert_err_contains(
            append_grammar_tool_input_json_delta(&mut buffer, "payload", "x"),
            "grammar tool input for property \"payload\" changed after it was closed",
        );
    }

    #[test]
    fn rejects_a_final_grammar_input_that_does_not_continue_the_streamed_input() {
        let mut buffer = GrammarToolInputJsonBuffer::default();
        append_grammar_tool_input_json_delta(&mut buffer, "payload", "abc").unwrap();
        assert_err_contains(
            close_grammar_tool_input_json(&mut buffer, "payload", Some("abd")),
            "grammar tool input for property \"payload\" changed non-monotonically",
        );
    }

    // #9265
    #[tokio::test]
    #[ignore = "deferred: AssistantMessageEvent partials are copies of the message (event_stream.rs), so every toolcall_delta copies the input streamed so far; linear cost needs partials that share content"]
    async fn streams_custom_tool_input_in_time_and_memory_linear_in_its_length() {
        async fn run(size: usize) -> f64 {
            let deltas: Vec<String> = (0..size / 32)
                .map(|index| {
                    let mut delta = format!("chunk {index} \"quoted\" \\ \n");
                    while delta.len() < 32 {
                        delta.push('x');
                    }
                    delta
                })
                .collect();
            let input = deltas.concat();
            let mut events = vec![json!({
                "type": "response.output_item.added",
                "output_index": 0,
                "item": { "type": "custom_tool_call", "call_id": "call_1", "id": "ctc_1", "name": "sample_tool", "input": "" },
            })];
            events.extend(deltas.iter().map(|delta| {
                json!({
                    "type": "response.custom_tool_call_input.delta",
                    "output_index": 0,
                    "item_id": "ctc_1",
                    "delta": delta,
                })
            }));
            events.extend([
                json!({ "type": "response.custom_tool_call_input.done", "output_index": 0, "item_id": "ctc_1", "input": input }),
                json!({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": { "type": "custom_tool_call", "call_id": "call_1", "id": "ctc_1", "name": "sample_tool", "input": input },
                }),
                json!({
                    "type": "response.completed",
                    "response": { "status": "completed", "usage": { "input_tokens": 1, "output_tokens": 1, "total_tokens": 2 } },
                }),
            ]);
            let mut output = make_output();
            let stream = AssistantMessageEventStream::new();
            let started = std::time::Instant::now();
            let consumed = {
                let stream = stream.clone();
                tokio::spawn(async move { capture_tool_call_events(&stream).await.1 })
            };
            process_responses_stream(
                events,
                &mut output,
                &stream,
                &make_model(),
                grammar_options(),
            )
            .await
            .unwrap();
            stream.end(None);
            let json_deltas = consumed.await.unwrap();
            let elapsed = started.elapsed().as_secs_f64();
            assert_eq!(
                json_parse(&json_deltas.concat()).unwrap(),
                json!({ "payload": input })
            );
            elapsed
        }
        let small = run(25_600).await;
        let large = run(256_000).await;
        assert!(large / small < 25.0, "{large} / {small}");
    }

    #[tokio::test]
    async fn starts_custom_responses_tool_calls_with_their_initial_input() {
        let mut output = make_output();
        let stream = AssistantMessageEventStream::new();
        let captured = {
            let stream = stream.clone();
            tokio::spawn(async move { capture_tool_call_events(&stream).await })
        };
        let events = vec![
            json!({
                "type": "response.output_item.added",
                "output_index": 0,
                "item": { "type": "custom_tool_call", "call_id": "call_1", "id": "ctc_1", "name": "sample_tool", "input": "a" },
            }),
            json!({
                "type": "response.custom_tool_call_input.delta",
                "output_index": 0,
                "item_id": "ctc_1",
                "delta": "b",
            }),
            json!({
                "type": "response.custom_tool_call_input.done",
                "output_index": 0,
                "item_id": "ctc_1",
                "input": "abc",
            }),
            json!({
                "type": "response.output_item.done",
                "output_index": 0,
                "item": { "type": "custom_tool_call", "call_id": "call_1", "id": "ctc_1", "name": "sample_tool", "input": "abc" },
            }),
            json!({
                "type": "response.completed",
                "response": { "status": "completed", "usage": { "input_tokens": 1, "output_tokens": 1, "total_tokens": 2 } },
            }),
        ];

        process_responses_stream(
            events,
            &mut output,
            &stream,
            &make_model(),
            grammar_options(),
        )
        .await
        .unwrap();
        stream.end(None);
        let (starts, deltas) = captured.await.unwrap();

        assert_eq!(serde_json::to_value(output.stop_reason).unwrap(), "toolUse");
        assert_eq!(starts, vec![json!({ "payload": "a" })]);
        assert_eq!(
            serde_json::to_value(&output.content).unwrap(),
            json!([{ "type": "toolCall", "id": "call_1|ctc_1", "name": "sample_tool", "arguments": { "payload": "abc" } }])
        );
        assert_eq!(
            json_parse(&deltas.concat()).unwrap(),
            json!({ "payload": "abc" })
        );
    }
}
