//! Port of packages/ai/test/anthropic-strict-tool-schema.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `onPayload` cannot throw in Rust, so `captureFirstTool` records the payload and aborts the request's signal, which
//!   stops the request before it is sent as upstream's `PayloadCaptured` throw does.
//! - TypeBox schemas are written out as the JSON Schema `Type.*` builds.

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::providers::model_schema::CacheRetention;
use pi_ai::types::{Context, Model, OnPayload, Tool};
use pi_ai::utils::transcript::normalize_context;
use pi_js::abort::AbortController;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn create_model() -> Model {
    serde_json::from_value(json!({
        "id": "claude-opus-4-8",
        "name": "Claude Opus 4.8",
        "api": "anthropic-messages",
        "provider": "test-anthropic",
        "baseUrl": "http://127.0.0.1:9",
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200000,
        "maxTokens": 32000,
        "compat": { "forceAdaptiveThinking": true, "supportsStrictTools": true },
    }))
    .unwrap()
}

fn create_tool(parameters: Value, constrained_sampling: Option<Value>) -> Tool {
    let mut tool = json!({
        "name": "lookup",
        "description": "Look up a value",
        "parameters": parameters,
    });
    if let Some(constrained_sampling) = constrained_sampling {
        tool["constrainedSampling"] = constrained_sampling;
    }
    serde_json::from_value(tool).unwrap()
}

fn create_strict_tool(parameters: Value) -> Tool {
    create_tool(
        parameters,
        Some(json!({ "type": "json_schema", "strict": "prefer" })),
    )
}

async fn capture_first_tool(tool: Tool) -> Value {
    let payload = Arc::new(Mutex::new(None::<Value>));
    let controller = AbortController::new();
    let abort = controller.clone();
    let captured = payload.clone();
    let on_payload: OnPayload<Model> = Arc::new(move |value, _model| {
        *captured.lock() = Some(value);
        abort.abort(None);
        async { None }.boxed()
    });
    let mut options = AnthropicOptions::default();
    options.base.api_key = Some("test-key".to_owned());
    options.base.cache_retention = Some(CacheRetention::None);
    options.base.on_payload = Some(on_payload);
    options.base.signal = Some(controller.signal().clone());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64;
    let context = normalize_context(&Context {
        messages: vec![
            serde_json::from_value(
                json!({ "role": "user", "content": "Use the tool", "timestamp": now }),
            )
            .unwrap(),
        ],
        tools: Some(vec![tool]),
        ..Context::default()
    });
    let stream = stream_anthropic(&create_model(), &context, Some(options));
    stream.result().await;

    let payload = payload.lock().take();
    payload
        .and_then(|payload| payload["tools"].get(0).cloned())
        .expect("Expected a tool in the captured Anthropic payload")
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

mod anthropic_strict_tool_schemas {
    use super::*;

    #[tokio::test]
    async fn only_sends_the_full_input_schema_for_strict_json_schema_tools() {
        let _env = lock_env_async().await;
        // Type.Object({ value: Type.String() }, { additionalProperties: false, title: "LookupInput" })
        let legacy_parameters = json!({
            "additionalProperties": false,
            "title": "LookupInput",
            "type": "object",
            "properties": { "value": { "type": "string" } },
            "required": ["value"],
        });
        let legacy_tool = capture_first_tool(create_tool(legacy_parameters.clone(), None)).await;
        assert!(legacy_tool.get("strict").is_none());
        assert_eq!(
            legacy_tool["input_schema"],
            json!({
                "type": "object",
                "properties": legacy_parameters["properties"],
                "required": legacy_parameters["required"],
                "additionalProperties": false,
            })
        );

        // Type.Object({ value: Type.String(), optional: Type.Optional(Type.Number()) }, { title: "StrictLookupInput" })
        let strict_tool = capture_first_tool(create_strict_tool(json!({
            "title": "StrictLookupInput",
            "type": "object",
            "properties": { "value": { "type": "string" }, "optional": { "type": "number" } },
            "required": ["value"],
        })))
        .await;
        assert_eq!(strict_tool["strict"], json!(true));
        assert_match_object(
            &strict_tool["input_schema"],
            json!({
                "additionalProperties": false,
                "required": ["value", "optional"],
                "properties": { "optional": { "anyOf": [{ "type": "number" }, { "type": "null" }] } },
                "title": "StrictLookupInput",
            }),
        );
    }

    // https://github.com/earendil-works/pi/issues/9557
    #[tokio::test]
    async fn keeps_root_definitions_in_non_strict_schemas_so_property_refs_resolve() {
        let _env = lock_env_async().await;
        let settings =
            json!({ "type": "object", "properties": { "verbose": { "type": "boolean" } } });
        let cases = [
            (
                "#/$defs/Settings",
                json!({ "$defs": { "Settings": settings.clone() } }),
            ),
            (
                "#/definitions/Settings",
                json!({ "definitions": { "Settings": settings.clone() } }),
            ),
        ];
        for (reference, definitions) in cases {
            let mut parameters = json!({
                "type": "object",
                "properties": { "settings": { "$ref": reference } },
                "required": ["settings"],
            });
            for (key, value) in definitions.as_object().unwrap() {
                parameters[key] = value.clone();
            }
            let tool = capture_first_tool(create_tool(parameters.clone(), None)).await;
            assert!(tool.get("strict").is_none());
            assert_eq!(tool["input_schema"], parameters);
        }
    }

    // https://github.com/earendil-works/pi/issues/12212
    #[tokio::test]
    async fn preserves_the_declared_dialect_and_tuple_syntax_in_non_strict_schemas() {
        let _env = lock_env_async().await;
        let parameters = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "pair": {
                    "type": "array",
                    "items": [{ "type": "string" }, { "type": "string" }],
                    "minItems": 2,
                    "maxItems": 2,
                },
            },
            "required": ["pair"],
        });
        let tool = capture_first_tool(create_tool(parameters.clone(), None)).await;
        assert!(tool.get("strict").is_none());
        assert_eq!(tool["input_schema"], parameters);
    }

    // https://github.com/earendil-works/pi/issues/9953
    #[tokio::test]
    async fn sends_prefer_tools_non_strict_when_they_use_keywords_anthropic_strict_mode_rejects() {
        let _env = lock_env_async().await;
        let unsupported_parameters = [
            // Type.Object({ timeoutMs: Type.Optional(Type.Integer({ minimum: 1, maximum: 300000 })) })
            json!({
                "type": "object",
                "properties": { "timeoutMs": { "minimum": 1, "maximum": 300000, "type": "integer" } },
            }),
            // Type.Object({ options: Type.Object({ tags: Type.Array(Type.String(), { minItems: 2 }) }) })
            json!({
                "type": "object",
                "properties": {
                    "options": {
                        "type": "object",
                        "properties": { "tags": { "minItems": 2, "type": "array", "items": { "type": "string" } } },
                        "required": ["tags"],
                    },
                },
                "required": ["options"],
            }),
            // Type.Object({ expression: Type.String({ format: "regex" }) })
            json!({
                "type": "object",
                "properties": { "expression": { "format": "regex", "type": "string" } },
                "required": ["expression"],
            }),
        ];
        for parameters in unsupported_parameters {
            let tool = capture_first_tool(create_strict_tool(parameters)).await;
            assert!(tool.get("strict").is_none(), "{tool:#}");
        }

        let supported_tool = capture_first_tool(create_strict_tool(json!({
            "type": "object",
            "properties": {
                "code": { "minLength": 1, "maxLength": 1000, "pattern": "^[a-z]+$", "type": "string" },
                "url": { "format": "uri", "type": "string" },
                "tags": { "minItems": 1, "type": "array", "items": { "type": "string" } },
            },
            "required": ["code", "url", "tags"],
        })))
        .await;
        assert_eq!(supported_tool["strict"], json!(true));
    }
}
