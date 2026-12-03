//! Port of packages/ai/test/transcript-tool-changes.test.ts at upstream 0b251093e.
//!
//! Every case but "resolves the top-level tool boundary per transport" builds a provider request through
//! `streamSimple` with an `onPayload` hook and checks the payload. Upstream takes `streamSimple` and `getModel` from
//! `compat.ts`, which the port leaves out; [`capture_payload`] calls the API module of `model.api` directly. The
//! Anthropic Messages cases run; OpenAI Responses and OpenAI Completions with the kimi-coding catalog come in phase 7,
//! so their cases are ported with their assertions on the payload JSON and ignored. [`capture_payload`] and
//! [`get_model`] are the only code that changes once those providers exist. Each OpenAI Responses case also runs on
//! the OpenAI Codex Responses API as `<case>_openai_codex_responses` ([`ResponsesApi`]), since Codex builds its
//! request with the same code.

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::types::{
    Context, Message, Model, OnPayload, ProviderRequestOptions, SimpleStreamOptions, StreamOptions,
    SystemMessage, SystemMessageContent, Tool, ToolReference,
};
use pi_ai::utils::transcript::{
    TranscriptToolSupport, TranscriptTools, normalize_context, resolve_transcript_tools,
};
use serde_json::{Value, json};

fn tool(name: &str) -> Tool {
    Tool {
        name: name.to_owned(),
        description: format!("{name} tool"),
        // Type.Object({})
        parameters: json!({ "type": "object", "properties": {} }),
        constrained_sampling: None,
    }
}

/// Upstream's `capturePayload`: streams `context` with `streamSimple(model, context, { apiKey: "test-key", onPayload })`,
/// where `onPayload` records the payload and throws to stop before any request is sent, and returns the payload.
async fn capture_payload(model: &Value, context: &Context) -> Value {
    let model: Model = serde_json::from_value(model.clone()).expect("a model");
    let captured: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let on_capture = captured.clone();
    let on_payload: OnPayload<Model> = Arc::new(move |payload, _model| {
        *on_capture.lock() = Some(payload);
        Box::pin(async { Err("payload captured".into()) })
    });
    // The Codex API reads the ChatGPT account from the token before it builds the payload, so "test-key" would
    // end the stream first.
    let api_key = if model.api == "openai-codex-responses" {
        codex_token()
    } else {
        "test-key".to_owned()
    };
    let options = SimpleStreamOptions {
        base: StreamOptions {
            base: ProviderRequestOptions {
                api_key: Some(api_key),
                on_payload: Some(on_payload),
                ..ProviderRequestOptions::default()
            },
            ..StreamOptions::default()
        },
        ..SimpleStreamOptions::default()
    };
    let context = normalize_context(context);
    let stream = match model.api.as_str() {
        "anthropic-messages" => {
            pi_ai::api::anthropic_messages::stream_simple(&model, &context, Some(options))
        }
        "openai-codex-responses" => {
            pi_ai::api::openai_codex_responses::stream_simple(&model, &context, Some(options))
        }
        api => panic!("capturePayload needs the {api} API, which is not ported yet"),
    };
    stream.result().await;
    captured.lock().take().expect("Expected payload capture")
}

/// A Codex access token: a JWT whose payload names the ChatGPT account, as fetch-option.test.ts builds one.
fn codex_token() -> String {
    use base64::Engine as _;
    let payload = json!({ "https://api.openai.com/auth": { "chatgpt_account_id": "account" } });
    let payload =
        base64::engine::general_purpose::STANDARD.encode(pi_js::stringify(&payload).as_bytes());
    format!("header.{payload}.signature")
}

/// The Responses API an OpenAI case runs on. Upstream runs these cases on the OpenAI Responses API, which comes in
/// phase 7. The OpenAI Codex Responses API, which the app streams with, builds `input` and `tools` with the same
/// `prepareResponsesPrompt` of openai-responses-shared.ts, and its payloads for these contexts differ only in
/// `strict: null` on each tool (checked against upstream at the pin), so each case also runs on Codex as
/// `<case>_openai_codex_responses`.
#[derive(Clone, Copy)]
enum ResponsesApi {
    OpenAI,
    Codex,
}

/// `model` on `api`: the Codex twin keeps every field but the API and the provider.
fn on(api: ResponsesApi, model: &Value) -> Value {
    match api {
        ResponsesApi::OpenAI => model.clone(),
        ResponsesApi::Codex => merge(
            model.clone(),
            json!({ "api": "openai-codex-responses", "provider": "openai-codex" }),
        ),
    }
}

async fn capture_payload_on(api: ResponsesApi, model: &Value, context: &Context) -> Value {
    capture_payload(&on(api, model), context).await
}

async fn capture_tool_history_on(api: ResponsesApi, model: &Value) -> Vec<Value> {
    capture_tool_history(&on(api, model)).await
}

/// Upstream's `getModel(provider, id)` from the generated catalog.
fn get_model(provider: &str, id: &str) -> Value {
    let model = pi_ai::providers::all::get_builtin_model(provider, id)
        .unwrap_or_else(|| panic!("getModel({provider:?}, {id:?}): no such model in the catalog"));
    serde_json::to_value(model).expect("a model serializes")
}

fn model_base() -> Value {
    json!({
        "baseUrl": "http://127.0.0.1:9",
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 100000,
        "maxTokens": 1000,
    })
}

/// `{ ...modelBase, ...fields }`.
fn model(fields: Value) -> Value {
    merge(model_base(), fields)
}

/// `{ ...base, ...fields }` for JSON objects.
fn merge(mut base: Value, fields: Value) -> Value {
    let object = base.as_object_mut().expect("an object");
    for (key, value) in fields.as_object().expect("an object") {
        object.insert(key.clone(), value.clone());
    }
    base
}

fn to_json(tool: &Tool) -> Value {
    serde_json::to_value(tool).expect("a tool serializes")
}

fn messages(value: Value) -> Vec<Message> {
    serde_json::from_value(value).expect("messages deserialize")
}

fn context_of(value: Value) -> Context {
    Context {
        messages: messages(value),
        ..Context::default()
    }
}

fn base_tool() -> Tool {
    tool("base_tool")
}

fn late_tool() -> Tool {
    tool("late_tool")
}

fn drop_tool() -> Tool {
    tool("drop_tool")
}

/// Capture one request after each step: initial tools, removal of drop_tool, then two loads.
/// Returns the payloads after the removal and after each load, plus the one before the removal.
async fn capture_tool_history(model: &Value) -> Vec<Value> {
    let steps = [
        json!([{ "role": "user", "content": "first", "timestamp": 1 }]),
        json!([
            { "role": "system", "content": "", "toolsRemoved": [{ "name": "drop_tool" }], "timestamp": 2 },
            { "role": "user", "content": "after removal", "timestamp": 3 },
        ]),
        json!([
            { "role": "system", "content": "", "toolsAdded": [to_json(&late_tool())], "timestamp": 4 },
            { "role": "user", "content": "after first load", "timestamp": 5 },
        ]),
        json!([
            { "role": "system", "content": "", "toolsAdded": [to_json(&tool("later_tool"))], "timestamp": 6 },
            { "role": "user", "content": "after second load", "timestamp": 7 },
        ]),
    ];
    let mut history = messages(json!([{
        "role": "system",
        "content": "base prompt",
        "toolsAdded": [to_json(&base_tool()), to_json(&drop_tool())],
        "timestamp": 0,
    }]));
    let mut payloads = Vec::new();
    for step in steps {
        history.extend(messages(step));
        payloads.push(
            capture_payload(
                model,
                &Context {
                    messages: history.clone(),
                    ..Context::default()
                },
            )
            .await,
        );
    }
    payloads
}

/// Every request's message list starts with the previous request's message list.
fn expect_growing_prefix(inputs: &[&Vec<Value>]) {
    for index in 1..inputs.len() {
        let previous = inputs[index - 1];
        let current = inputs[index];
        assert_eq!(&current[..previous.len().min(current.len())], &previous[..]);
    }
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

fn array(value: &Value) -> &Vec<Value> {
    value.as_array().expect("an array")
}

/// `value?.map((item) => item.<key>)` over an optional array, with missing keys as null.
fn pluck(value: &Value, key: &str) -> Option<Vec<Value>> {
    value
        .as_array()
        .map(|items| items.iter().map(|item| item[key].clone()).collect())
}

fn string_contains(value: &Value, needle: &str) -> bool {
    value.as_str().is_some_and(|text| text.contains(needle))
}

fn responses_additional_tools_model() -> Value {
    model(json!({
        "id": "gpt-5.4",
        "name": "GPT-5.4",
        "api": "openai-responses",
        "provider": "openai",
        "compat": { "supportsMidConvoSystemMessages": true, "supportsAdditionalTools": true },
    }))
}

fn context() -> Context {
    context_of(json!([
        {
            "role": "system",
            "content": "base prompt",
            "sections": { "rules": "<rules>\nold rules\n</rules>", "docs": "<docs>\nread docs\n</docs>" },
            "toolsAdded": [to_json(&base_tool())],
            "timestamp": 0,
        },
        { "role": "user", "content": "before", "timestamp": 1 },
        {
            "role": "system",
            "content": "updated guidance",
            "sections": { "rules": "<rules>\nnew rules\n</rules>", "docs": null },
            "toolsRemoved": [{ "name": "base_tool" }],
            "toolsAdded": [to_json(&late_tool())],
            "timestamp": 2,
        },
    ]))
}

fn addition_context() -> Context {
    context_of(json!([
        { "role": "system", "content": "base prompt", "toolsAdded": [to_json(&base_tool())], "timestamp": 0 },
        { "role": "user", "content": "before", "timestamp": 1 },
        { "role": "system", "content": "updated guidance", "toolsAdded": [to_json(&late_tool())], "timestamp": 2 },
    ]))
}

fn anthropic_native_model() -> Value {
    model(json!({
        "id": "claude-opus-5",
        "name": "Claude Opus 5",
        "api": "anthropic-messages",
        "provider": "anthropic",
        "compat": { "supportsMidConvoSystemMessages": true, "supportsMidConvoToolChanges": true },
    }))
}

fn betas(payload: &Value) -> Vec<Value> {
    payload["betas"].as_array().cloned().unwrap_or_default()
}

fn last(value: &Value) -> &Value {
    array(value).last().unwrap_or(&Value::Null)
}

mod transcript_system_messages {
    use super::*;

    #[tokio::test]
    async fn sends_anthropic_updates_and_tool_changes_in_native_system_messages() {
        let payload = capture_payload(&anthropic_native_model(), &context()).await;

        assert!(betas(&payload).contains(&json!("inline-tools-2026-09-15")));
        assert!(!betas(&payload).contains(&json!("mid-conversation-tool-changes-2026-07-01")));
        assert_eq!(
            pluck(&payload["system"], "text"),
            Some(vec![json!(
                "base prompt\n\n<rules>\nold rules\n</rules>\n\n<docs>\nread docs\n</docs>"
            )])
        );
        // The top-level list holds only the initial tools (with the cache breakpoint) and the
        // deferred placeholder; later tools never appear there.
        assert_match_object(
            &payload["tools"],
            json!([
                { "name": "base_tool", "cache_control": { "type": "ephemeral" } },
                { "name": "__pi_deferred_placeholder__", "defer_loading": true },
            ]),
        );
        assert_eq!(array(&payload["tools"]).len(), 2);
        assert!(payload["tools"][0].get("defer_loading").is_none());
        assert!(payload["tools"][1].get("cache_control").is_none());
        let update = last(&payload["messages"]);
        assert_match_object(
            update,
            json!({
                "role": "system",
                "content": [
                    { "type": "text" },
                    { "type": "tool_removal", "tool": { "type": "tool_reference", "name": "base_tool" } },
                    {
                        "type": "tool_addition",
                        "tool": { "type": "tool_definition", "definition": { "name": "late_tool", "description": "late_tool tool" } },
                        "cache_control": { "type": "ephemeral" },
                    },
                ],
            }),
        );
        // Cache control goes on the block, never on the inline definition; nothing is deferred.
        let definition = &update["content"][2]["tool"]["definition"];
        assert!(definition.get("cache_control").is_none());
        assert!(definition.get("defer_loading").is_none());
        assert!(string_contains(
            &update["content"][0]["text"],
            "updated guidance"
        ));
        assert!(string_contains(
            &update["content"][0]["text"],
            "<rules>\nnew rules\n</rules>"
        ));
        assert!(string_contains(
            &update["content"][0]["text"],
            "Removed system prompt section \"docs\""
        ));

        // The placeholder is declared before any change so its scaffolding is cached from request one.
        let initial = capture_payload(
            &anthropic_native_model(),
            &Context {
                messages: context().messages[..2].to_vec(),
                ..Context::default()
            },
        )
        .await;
        assert_eq!(
            pluck(&initial["tools"], "name"),
            Some(vec![
                json!("base_tool"),
                json!("__pi_deferred_placeholder__")
            ])
        );
    }

    #[tokio::test]
    async fn redefines_an_anthropic_tool_by_value_under_the_same_name() {
        let redefined_tool = Tool {
            description: "changed".to_owned(),
            ..base_tool()
        };
        let payload = capture_payload(
            &anthropic_native_model(),
            &context_of(json!([
                { "role": "system", "content": "base prompt", "toolsAdded": [to_json(&base_tool())], "timestamp": 0 },
                { "role": "user", "content": "before", "timestamp": 1 },
                {
                    "role": "system",
                    "content": "",
                    "toolsRemoved": [{ "name": "base_tool" }],
                    "toolsAdded": [to_json(&redefined_tool)],
                    "timestamp": 2,
                },
            ])),
        )
        .await;

        assert!(betas(&payload).contains(&json!("inline-tools-2026-09-15")));
        // The top-level declaration keeps the original definition, so the cached prefix survives.
        assert_match_object(
            &payload["tools"],
            json!([
                { "name": "base_tool", "description": "base_tool tool" },
                { "name": "__pi_deferred_placeholder__" },
            ]),
        );
        // The new definition replaces the old one in place; no removal block is sent for it.
        assert_match_object(
            last(&payload["messages"]),
            json!({
                "role": "system",
                "content": [
                    {
                        "type": "tool_addition",
                        "tool": { "type": "tool_definition", "definition": { "name": "base_tool", "description": "changed" } },
                    },
                ],
            }),
        );
        assert_eq!(array(&last(&payload["messages"])["content"]).len(), 1);
    }

    #[tokio::test]
    async fn sends_the_current_anthropic_tool_list_without_an_initial_tool() {
        // Anthropic rejects a tool list where every tool (here: the placeholder) is deferred.
        let payload = capture_payload(
            &anthropic_native_model(),
            &context_of(json!([
                { "role": "system", "content": "base prompt", "timestamp": 0 },
                { "role": "user", "content": "before", "timestamp": 1 },
                { "role": "system", "content": "updated guidance", "toolsAdded": [to_json(&late_tool())], "timestamp": 2 },
            ])),
        )
        .await;
        assert!(!betas(&payload).contains(&json!("inline-tools-2026-09-15")));
        assert_match_object(
            &payload["tools"],
            json!([{ "name": "late_tool", "cache_control": { "type": "ephemeral" } }]),
        );
        assert!(payload["tools"][0].get("defer_loading").is_none());
        assert_eq!(
            pluck(&last(&payload["messages"])["content"], "type"),
            Some(vec![json!("text")])
        );
    }

    // #11091
    #[tokio::test]
    async fn holds_an_anthropic_update_past_an_assistant_message_that_converts_to_no_blocks() {
        let reply = |text: &str, provider: &Value, api: &Value, model: &Value| {
            json!({
                "role": "assistant",
                "content": [{ "type": "text", "text": text }],
                "api": api,
                "provider": provider,
                "model": model,
                "usage": {
                    "input": 0,
                    "output": 0,
                    "cacheRead": 0,
                    "cacheWrite": 0,
                    "totalTokens": 0,
                    "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
                },
                "stopReason": "stop",
                "timestamp": 3,
            })
        };
        let history = json!([
            { "role": "system", "content": "base prompt", "timestamp": 0 },
            { "role": "user", "content": "hi", "timestamp": 1 },
            { "role": "system", "content": "updated guidance", "timestamp": 2 },
            // Another model's empty reply: Anthropic rejects empty text blocks, so it is dropped.
            reply("", &json!("openai-codex"), &json!("openai-codex-responses"), &json!("gpt-x")),
            { "role": "user", "content": "again", "timestamp": 4 },
        ]);
        let roles = |payload: &Value| pluck(&payload["messages"], "role");

        // No later assistant: the update goes at the end.
        let at_end = capture_payload(&anthropic_native_model(), &context_of(history.clone())).await;
        assert_eq!(
            roles(&at_end),
            Some(vec![json!("user"), json!("user"), json!("system")])
        );

        // A later assistant that is sent: the update goes directly before it.
        let native = anthropic_native_model();
        let mut later = array(&history).clone();
        later.push(reply(
            "answer",
            &native["provider"],
            &native["api"],
            &native["id"],
        ));
        later.push(json!({ "role": "user", "content": "third", "timestamp": 5 }));
        let before_assistant = capture_payload(&native, &context_of(Value::Array(later))).await;
        assert_eq!(
            roles(&before_assistant),
            Some(vec![
                json!("user"),
                json!("user"),
                json!("system"),
                json!("assistant"),
                json!("user"),
            ])
        );
    }

    #[tokio::test]
    async fn folds_anthropic_updates_into_the_system_prompt_without_native_support() {
        let model = model(json!({
            "id": "claude-sonnet-4-5",
            "name": "Claude Sonnet 4.5",
            "api": "anthropic-messages",
            "provider": "anthropic",
        }));
        let payload = capture_payload(&model, &context()).await;

        assert!(!betas(&payload).contains(&json!("inline-tools-2026-09-15")));
        assert_eq!(
            pluck(&payload["system"], "text"),
            Some(vec![json!(
                "base prompt\n\nupdated guidance\n\n<rules>\nnew rules\n</rules>"
            )])
        );
        assert_eq!(
            pluck(&payload["tools"], "name"),
            Some(vec![json!("late_tool")])
        );
        assert_eq!(
            pluck(&payload["messages"], "role"),
            Some(vec![json!("user")])
        );
    }

    #[tokio::test]
    async fn requires_both_anthropic_capabilities_for_native_tool_changes() {
        let model = model(json!({
            "id": "claude-opus-5",
            "name": "Claude Opus 5",
            "api": "anthropic-messages",
            "provider": "anthropic",
            "compat": { "supportsMidConvoToolChanges": true },
        }));
        let payload = capture_payload(&model, &context()).await;

        assert!(!betas(&payload).contains(&json!("inline-tools-2026-09-15")));
        assert_eq!(
            pluck(&payload["tools"], "name"),
            Some(vec![json!("late_tool")])
        );
        assert_eq!(
            pluck(&payload["messages"], "role"),
            Some(vec![json!("user")])
        );
    }

    /// `input.filter((item) => item.type === "additional_tools").map((item) => item.tools?.[0]?.name)`.
    fn additional_tool_names(payload: &Value) -> Vec<Value> {
        array(&payload["input"])
            .iter()
            .filter(|item| item["type"] == "additional_tools")
            .map(|item| item["tools"][0]["name"].clone())
            .collect()
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn declares_every_openai_tool_in_additional_tools_at_its_developer_message() {
        declares_every_openai_tool_in_additional_tools_at_its_developer_message_on(
            ResponsesApi::OpenAI,
        )
        .await;
    }

    #[tokio::test]
    async fn declares_every_openai_tool_in_additional_tools_at_its_developer_message_openai_codex_responses()
     {
        declares_every_openai_tool_in_additional_tools_at_its_developer_message_on(
            ResponsesApi::Codex,
        )
        .await;
    }

    async fn declares_every_openai_tool_in_additional_tools_at_its_developer_message_on(
        api: ResponsesApi,
    ) {
        let payload = capture_payload_on(
            api,
            &responses_additional_tools_model(),
            &addition_context(),
        )
        .await;

        // A later additional_tools item cannot replace a top-level tool, so no tool is declared there.
        assert!(payload.get("tools").is_none());
        assert_eq!(
            additional_tool_names(&payload),
            vec![json!("base_tool"), json!("late_tool")]
        );
        // The incremental notice keeps models from reading a later item as the complete tool set.
        let shapes: Vec<&Value> = array(&payload["input"])
            .iter()
            .map(|item| item.get("type").unwrap_or(&item["content"]))
            .collect();
        assert_eq!(shapes.len(), 6);
        assert_eq!(shapes[0], "additional_tools");
        assert_eq!(shapes[1], "base prompt");
        assert!(shapes[2].is_array());
        assert!(string_contains(shapes[3], "incremental tools update"));
        assert_eq!(shapes[4], "additional_tools");
        assert_eq!(shapes[5], "updated guidance");
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn maps_system_message_additions_into_synthetic_tool_search() {
        maps_system_message_additions_into_synthetic_tool_search_on(ResponsesApi::OpenAI).await;
    }

    #[tokio::test]
    async fn maps_system_message_additions_into_synthetic_tool_search_openai_codex_responses() {
        maps_system_message_additions_into_synthetic_tool_search_on(ResponsesApi::Codex).await;
    }

    async fn maps_system_message_additions_into_synthetic_tool_search_on(api: ResponsesApi) {
        let model = model(json!({
            "id": "gpt-5.4",
            "name": "GPT-5.4",
            "api": "openai-responses",
            "provider": "openai",
            "compat": { "supportsMidConvoSystemMessages": true, "supportsToolSearch": true },
        }));
        let payload = capture_payload_on(api, &model, &addition_context()).await;

        assert_eq!(
            pluck(&payload["tools"], "name"),
            Some(vec![json!("base_tool")])
        );
        assert!(
            pluck(&payload["input"], "type")
                .unwrap_or_default()
                .contains(&json!("tool_search_call"))
        );
        let output = array(&payload["input"])
            .iter()
            .find(|item| item["type"] == "tool_search_output")
            .map(|item| pluck(&item["tools"], "name"));
        assert_eq!(output, Some(Some(vec![json!("late_tool")])));
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn folds_openai_updates_into_the_leading_developer_message_without_native_support() {
        folds_openai_updates_into_the_leading_developer_message_without_native_support_on(
            ResponsesApi::OpenAI,
        )
        .await;
    }

    #[tokio::test]
    async fn folds_openai_updates_into_the_leading_developer_message_without_native_support_openai_codex_responses()
     {
        folds_openai_updates_into_the_leading_developer_message_without_native_support_on(
            ResponsesApi::Codex,
        )
        .await;
    }

    async fn folds_openai_updates_into_the_leading_developer_message_without_native_support_on(
        api: ResponsesApi,
    ) {
        let model = model(json!({
            "id": "gpt-4.1",
            "name": "GPT-4.1",
            "api": "openai-responses",
            "provider": "openai",
            "compat": { "supportsAdditionalTools": true },
        }));
        let payload = capture_payload_on(api, &model, &context()).await;

        assert_eq!(
            pluck(&payload["tools"], "name"),
            Some(vec![json!("late_tool")])
        );
        let shapes: Vec<&Value> = array(&payload["input"])
            .iter()
            .map(|item| item.get("type").unwrap_or(&item["role"]))
            .collect();
        assert_eq!(shapes, vec!["developer", "user"]);
        assert_eq!(
            payload["input"][0]["content"],
            "base prompt\n\nupdated guidance\n\n<rules>\nnew rules\n</rules>"
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn announces_openai_removals_as_text() {
        announces_openai_removals_as_text_on(ResponsesApi::OpenAI).await;
    }

    #[tokio::test]
    async fn announces_openai_removals_as_text_openai_codex_responses() {
        announces_openai_removals_as_text_on(ResponsesApi::Codex).await;
    }

    async fn announces_openai_removals_as_text_on(api: ResponsesApi) {
        let payload =
            capture_payload_on(api, &responses_additional_tools_model(), &context()).await;

        assert!(payload.get("tools").is_none());
        assert_eq!(
            additional_tool_names(&payload),
            vec![json!("base_tool"), json!("late_tool")]
        );
        let update = &last(&payload["input"])["content"];
        assert!(string_contains(update, "updated guidance"));
        assert!(string_contains(
            update,
            "The following tools are no longer available. Do not call them:\n- base_tool"
        ));
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn redefines_an_openai_tool_with_additional_tools_instead_of_announcing_a_removal() {
        redefines_an_openai_tool_with_additional_tools_instead_of_announcing_a_removal_on(
            ResponsesApi::OpenAI,
        )
        .await;
    }

    #[tokio::test]
    async fn redefines_an_openai_tool_with_additional_tools_instead_of_announcing_a_removal_openai_codex_responses()
     {
        redefines_an_openai_tool_with_additional_tools_instead_of_announcing_a_removal_on(
            ResponsesApi::Codex,
        )
        .await;
    }

    async fn redefines_an_openai_tool_with_additional_tools_instead_of_announcing_a_removal_on(
        api: ResponsesApi,
    ) {
        let payload = capture_payload_on(
            api,
            &responses_additional_tools_model(),
            &context_of(json!([
                { "role": "system", "content": "base prompt", "toolsAdded": [to_json(&base_tool())], "timestamp": 0 },
                { "role": "user", "content": "before", "timestamp": 1 },
                {
                    "role": "system",
                    "content": "",
                    "toolsRemoved": [{ "name": "base_tool" }],
                    "toolsAdded": [to_json(&Tool { description: "changed".to_owned(), ..base_tool() })],
                    "timestamp": 2,
                },
            ])),
        )
        .await;

        assert!(payload.get("tools").is_none());
        let input = array(&payload["input"]);
        assert_eq!(input.len(), 5);
        assert_match_object(
            &Value::Array(vec![
                input[0].clone(),
                input[1].clone(),
                input[2].clone(),
                input[4].clone(),
            ]),
            json!([
                { "type": "additional_tools", "tools": [{ "name": "base_tool", "description": "base_tool tool" }] },
                { "role": "developer", "content": "base prompt" },
                { "role": "user" },
                { "type": "additional_tools", "tools": [{ "name": "base_tool", "description": "changed" }] },
            ]),
        );
        assert_eq!(input[3]["role"], "developer");
        assert!(string_contains(
            &input[3]["content"],
            "latest definition replaces the earlier one"
        ));
    }

    // #10940: deferred loads after a removal must not rewrite the cached prefix.
    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn keeps_the_openai_request_prefix_across_a_removal_and_later_loads() {
        keeps_the_openai_request_prefix_across_a_removal_and_later_loads_on(ResponsesApi::OpenAI)
            .await;
    }

    #[tokio::test]
    async fn keeps_the_openai_request_prefix_across_a_removal_and_later_loads_openai_codex_responses()
     {
        keeps_the_openai_request_prefix_across_a_removal_and_later_loads_on(ResponsesApi::Codex)
            .await;
    }

    async fn keeps_the_openai_request_prefix_across_a_removal_and_later_loads_on(
        api: ResponsesApi,
    ) {
        let payloads = capture_tool_history_on(api, &responses_additional_tools_model()).await;

        for payload in &payloads {
            assert!(payload.get("tools").is_none());
        }
        expect_growing_prefix(
            &payloads
                .iter()
                .map(|payload| array(&payload["input"]))
                .collect::<Vec<_>>(),
        );
        let last_input = array(&payloads.last().expect("payloads")["input"]);
        assert_eq!(
            last_input
                .iter()
                .filter(|item| item["type"] == "additional_tools")
                .map(|item| pluck(&item["tools"], "name"))
                .collect::<Vec<_>>(),
            vec![
                Some(vec![json!("base_tool"), json!("drop_tool")]),
                Some(vec![json!("late_tool")]),
                Some(vec![json!("later_tool")]),
            ]
        );
        assert!(last_input.iter().any(|item| string_contains(
            &item["content"],
            "no longer available. Do not call them:\n- drop_tool"
        )));
        // Each later load restates the tools that are still unavailable.
        let notices: Vec<&Value> = last_input
            .iter()
            .filter(|item| string_contains(&item["content"], "incremental tools update"))
            .map(|item| &item["content"])
            .collect();
        assert_eq!(notices.len(), 2);
        for notice in notices {
            assert!(string_contains(notice, "\nStill unavailable: drop_tool."));
        }
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn stops_listing_a_tool_as_unavailable_once_it_is_declared_again() {
        stops_listing_a_tool_as_unavailable_once_it_is_declared_again_on(ResponsesApi::OpenAI)
            .await;
    }

    #[tokio::test]
    async fn stops_listing_a_tool_as_unavailable_once_it_is_declared_again_openai_codex_responses()
    {
        stops_listing_a_tool_as_unavailable_once_it_is_declared_again_on(ResponsesApi::Codex).await;
    }

    async fn stops_listing_a_tool_as_unavailable_once_it_is_declared_again_on(api: ResponsesApi) {
        let payload = capture_payload_on(
            api,
            &responses_additional_tools_model(),
            &context_of(json!([
                {
                    "role": "system",
                    "content": "base prompt",
                    "toolsAdded": [to_json(&base_tool()), to_json(&drop_tool())],
                    "timestamp": 0,
                },
                { "role": "system", "content": "", "toolsRemoved": [{ "name": "drop_tool" }], "timestamp": 1 },
                { "role": "system", "content": "", "toolsAdded": [to_json(&drop_tool())], "timestamp": 2 },
                { "role": "user", "content": "go", "timestamp": 3 },
            ])),
        )
        .await;

        let input = array(&payload["input"]);
        let notice = input
            .iter()
            .find(|item| string_contains(&item["content"], "incremental tools update"))
            .map(|item| &item["content"]);
        let notice = notice.expect("an incremental tools update notice");
        assert!(!string_contains(notice, "Still unavailable"));
        assert_match_object(
            &input[input.len() - 2],
            json!({ "type": "additional_tools", "tools": [{ "name": "drop_tool" }] }),
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn does_not_list_a_tool_as_still_unavailable_before_its_removal_is_announced() {
        does_not_list_a_tool_as_still_unavailable_before_its_removal_is_announced_on(
            ResponsesApi::OpenAI,
        )
        .await;
    }

    #[tokio::test]
    async fn does_not_list_a_tool_as_still_unavailable_before_its_removal_is_announced_openai_codex_responses()
     {
        does_not_list_a_tool_as_still_unavailable_before_its_removal_is_announced_on(
            ResponsesApi::Codex,
        )
        .await;
    }

    async fn does_not_list_a_tool_as_still_unavailable_before_its_removal_is_announced_on(
        api: ResponsesApi,
    ) {
        let payload = capture_payload_on(
            api,
            &responses_additional_tools_model(),
            &context_of(json!([
                {
                    "role": "system",
                    "content": "base prompt",
                    "toolsAdded": [to_json(&base_tool()), to_json(&drop_tool())],
                    "timestamp": 0,
                },
                {
                    "role": "system",
                    "content": "",
                    "toolsAdded": [to_json(&late_tool())],
                    "toolsRemoved": [{ "name": "drop_tool" }],
                    "timestamp": 1,
                },
                { "role": "user", "content": "go", "timestamp": 2 },
            ])),
        )
        .await;

        // Like Codex: notice, then the tools, then the removal notice.
        let input = array(&payload["input"]);
        let tail = &input[input.len() - 4..];
        let notice = &tail[0];
        assert!(string_contains(
            &notice["content"],
            "incremental tools update"
        ));
        assert!(!string_contains(&notice["content"], "Still unavailable"));
        assert_match_object(
            &tail[1],
            json!({ "type": "additional_tools", "tools": [{ "name": "late_tool" }] }),
        );
        assert!(string_contains(
            &tail[2]["content"],
            "no longer available. Do not call them:\n- drop_tool"
        ));
        assert_match_object(&tail[3], json!({ "role": "user" }));
    }

    // #10940: synthetic tool search cannot remove tools, so a removal rewrites the prefix once.
    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the shared code Codex uses runs in the _openai_codex_responses twin"]
    async fn keeps_the_openai_tool_search_prefix_across_loads_after_a_removal() {
        keeps_the_openai_tool_search_prefix_across_loads_after_a_removal_on(ResponsesApi::OpenAI)
            .await;
    }

    #[tokio::test]
    async fn keeps_the_openai_tool_search_prefix_across_loads_after_a_removal_openai_codex_responses()
     {
        keeps_the_openai_tool_search_prefix_across_loads_after_a_removal_on(ResponsesApi::Codex)
            .await;
    }

    async fn keeps_the_openai_tool_search_prefix_across_loads_after_a_removal_on(
        api: ResponsesApi,
    ) {
        let model = merge(
            responses_additional_tools_model(),
            json!({ "compat": { "supportsMidConvoSystemMessages": true, "supportsToolSearch": true } }),
        );
        let payloads = capture_tool_history_on(api, &model).await;
        let (before_removal, after_removal) = payloads.split_first().expect("payloads");

        assert_eq!(
            pluck(&before_removal["tools"], "name"),
            Some(vec![json!("base_tool"), json!("drop_tool")])
        );
        for payload in after_removal {
            assert_eq!(
                pluck(&payload["tools"], "name"),
                Some(vec![json!("base_tool")])
            );
        }
        expect_growing_prefix(
            &after_removal
                .iter()
                .map(|payload| array(&payload["input"]))
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            array(&after_removal.last().expect("payloads")["input"])
                .iter()
                .filter(|item| item["type"] == "tool_search_output")
                .map(|item| item["tools"][0]["name"].clone())
                .collect::<Vec<_>>(),
            vec![json!("late_tool"), json!("later_tool")]
        );
    }

    fn system_message(
        content: &str,
        tools_added: Option<Vec<Tool>>,
        tools_removed: Option<Vec<ToolReference>>,
        timestamp: f64,
    ) -> SystemMessage {
        SystemMessage {
            content: SystemMessageContent::Text(content.to_owned()),
            tools_added,
            tools_removed,
            timestamp,
            ..SystemMessage::default()
        }
    }

    // #10940: removals and redeclarations move the top-level boundary once; plain additions stay anchored.
    #[test]
    fn resolves_the_top_level_tool_boundary_per_transport() {
        let late_x = Tool {
            description: "x".to_owned(),
            ..late_tool()
        };
        let late_y = Tool {
            description: "y".to_owned(),
            ..late_tool()
        };
        let messages = [
            system_message(
                "base prompt",
                Some(vec![base_tool(), drop_tool()]),
                None,
                0.0,
            ),
            system_message(
                "",
                None,
                Some(vec![ToolReference {
                    name: "drop_tool".to_owned(),
                }]),
                1.0,
            ),
            system_message("", Some(vec![drop_tool()]), None, 2.0),
            system_message("", Some(vec![late_x]), None, 3.0),
            system_message("", Some(vec![late_y.clone()]), None, 4.0),
        ];

        assert_eq!(
            resolve_transcript_tools(&messages[..2], TranscriptToolSupport::Additions),
            TranscriptTools {
                request_tools: vec![base_tool()],
                folded_system_messages: 2,
            }
        );
        // Kimi K3 ignores a removed tool that a later tool message declares again, so the re-added
        // drop_tool moves the boundary; the new late_tool after it stays anchored.
        assert_eq!(
            resolve_transcript_tools(&messages[..4], TranscriptToolSupport::Additions),
            TranscriptTools {
                request_tools: vec![base_tool(), drop_tool()],
                folded_system_messages: 3,
            }
        );
        // The redefinition of late_tool moves the boundary to its message.
        assert_eq!(
            resolve_transcript_tools(&messages, TranscriptToolSupport::Additions),
            TranscriptTools {
                request_tools: vec![base_tool(), drop_tool(), late_y.clone()],
                folded_system_messages: 5,
            }
        );
        assert_eq!(
            resolve_transcript_tools(&messages, TranscriptToolSupport::Changes),
            TranscriptTools {
                request_tools: vec![],
                folded_system_messages: 0,
            }
        );
        assert_eq!(
            resolve_transcript_tools(&messages, TranscriptToolSupport::None),
            TranscriptTools {
                request_tools: vec![base_tool(), drop_tool(), late_y],
                folded_system_messages: 5,
            }
        );
    }

    /// `tools?.map((value) => value.function?.name)`.
    fn function_names(tools: &Value) -> Option<Vec<Value>> {
        tools.as_array().map(|tools| {
            tools
                .iter()
                .map(|tool| tool["function"]["name"].clone())
                .collect()
        })
    }

    /// The tools of the first message that has `tools`.
    fn first_message_tools(payload: &Value) -> Option<Vec<Value>> {
        array(&payload["messages"])
            .iter()
            .find(|message| message.get("tools").is_some())
            .and_then(|message| function_names(&message["tools"]))
    }

    /// The `content` of every system message, with a missing one as null (upstream's `undefined`).
    fn system_contents(payload: &Value) -> Vec<Value> {
        array(&payload["messages"])
            .iter()
            .filter(|message| message["role"] == "system")
            .map(|message| message["content"].clone())
            .collect()
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn anchors_kimi_additions_in_tool_bearing_system_messages() {
        let model = model(json!({
            "id": "kimi-k3",
            "name": "Kimi K3",
            "api": "openai-completions",
            "provider": "moonshotai",
            "compat": { "supportsMidConvoSystemMessages": true, "supportsMidConvoToolAdditions": true },
        }));
        let payload = capture_payload(&model, &addition_context()).await;

        assert_eq!(
            function_names(&payload["tools"]),
            Some(vec![json!("base_tool")])
        );
        assert_eq!(
            first_message_tools(&payload),
            Some(vec![json!("late_tool")])
        );
        assert_eq!(
            system_contents(&payload),
            vec![json!("base prompt"), Value::Null, json!("updated guidance")]
        );
    }

    // #10940: Kimi tool messages cannot remove tools, so a removal rewrites the prefix once.
    #[tokio::test]
    #[ignore = "phase 7: openai-completions and the kimi-coding catalog; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn keeps_the_kimi_prefix_across_loads_after_a_removal() {
        let payloads = capture_tool_history(&get_model("kimi-coding", "k3")).await;
        let (before_removal, after_removal) = payloads.split_first().expect("payloads");

        assert_eq!(
            function_names(&before_removal["tools"]),
            Some(vec![json!("base_tool"), json!("drop_tool")])
        );
        for payload in after_removal {
            assert_eq!(
                function_names(&payload["tools"]),
                Some(vec![json!("base_tool")])
            );
        }
        expect_growing_prefix(
            &after_removal
                .iter()
                .map(|payload| array(&payload["messages"]))
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            array(&after_removal.last().expect("payloads")["messages"])
                .iter()
                .filter(|message| message.get("tools").is_some())
                .map(|message| message["tools"][0]["function"]["name"].clone())
                .collect::<Vec<_>>(),
            vec![json!("late_tool"), json!("later_tool")]
        );
    }

    // #10720: Kimi Coding uses Chat Completions so K3-style models keep added tools out of the top-level list.
    // test.each "anchors additions for Kimi Coding %s"
    async fn anchors_additions_for_kimi_coding(model_id: &str) {
        let payload =
            capture_payload(&get_model("kimi-coding", model_id), &addition_context()).await;

        assert_eq!(
            function_names(&payload["tools"]),
            Some(vec![json!("base_tool")])
        );
        assert_eq!(
            first_message_tools(&payload),
            Some(vec![json!("late_tool")])
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions and the kimi-coding catalog; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn anchors_additions_for_kimi_coding_k3() {
        anchors_additions_for_kimi_coding("k3").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions and the kimi-coding catalog; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn anchors_additions_for_kimi_coding_k3_256k() {
        anchors_additions_for_kimi_coding("k3-256k").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions and the kimi-coding catalog; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn anchors_additions_for_kimi_coding_kimi_for_coding() {
        anchors_additions_for_kimi_coding("kimi-for-coding").await;
    }

    // #10720: Kimi Code Highspeed rejects tool-bearing system messages.
    #[tokio::test]
    #[ignore = "phase 7: openai-completions and the kimi-coding catalog; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn keeps_kimi_coding_highspeed_additions_in_top_level_tools() {
        let payload = capture_payload(
            &get_model("kimi-coding", "kimi-for-coding-highspeed"),
            &addition_context(),
        )
        .await;

        assert_eq!(
            function_names(&payload["tools"]),
            Some(vec![json!("base_tool"), json!("late_tool")])
        );
        assert!(
            !array(&payload["messages"])
                .iter()
                .any(|message| message.get("tools").is_some())
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn keeps_kimi_k2_system_text_inline_without_dynamic_tool_messages() {
        let model = model(json!({
            "id": "kimi-k2.7-code",
            "name": "Kimi K2.7 Code",
            "api": "openai-completions",
            "provider": "moonshotai",
            "compat": { "supportsMidConvoSystemMessages": true },
        }));
        let payload = capture_payload(&model, &addition_context()).await;

        assert_eq!(
            function_names(&payload["tools"]),
            Some(vec![json!("base_tool"), json!("late_tool")])
        );
        assert!(
            !array(&payload["messages"])
                .iter()
                .any(|message| message.get("tools").is_some())
        );
        assert_eq!(
            system_contents(&payload),
            vec![json!("base prompt"), json!("updated guidance")]
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn folds_openai_compatible_updates_into_the_system_prompt_without_native_support() {
        let model = model(json!({
            "id": "custom-model",
            "name": "Custom model",
            "api": "openai-completions",
            "provider": "custom-provider",
            "reasoning": false,
        }));
        let payload = capture_payload(&model, &context()).await;

        assert_eq!(
            function_names(&payload["tools"]),
            Some(vec![json!("late_tool")])
        );
        assert_eq!(
            pluck(&payload["messages"], "role"),
            Some(vec![json!("system"), json!("user")])
        );
        assert_eq!(
            payload["messages"][0]["content"],
            "base prompt\n\nupdated guidance\n\n<rules>\nnew rules\n</rules>"
        );
    }
}
