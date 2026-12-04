//! Port of packages/durable/test/codemode-models.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The test provider's models and results are read from JSON literals in upstream's shape.
//! - `SlowTempFiles` is `HookedEnv` (codemode.rs) with a hook before `createTempDir`, where upstream subclasses the
//!   Node environment.
//! - Rust's `ClassifierAnswer` is a tagged union, so the test classifier answers `good` with a valid bool answer,
//!   `{ type: "bool", probability: 1 }`, where upstream casts `{ value: true }` to an answer; the script checks
//!   `probability === 1` where upstream reads `value`.
//! - The gate's deferred is a shared cell, so a test replaces it before the run as upstream assigns `gate.open`.
//!
//! Rust only: `rust_port` runs `models.classify()` against the built-in typesafe provider of a coding agent
//! `ModelRuntime`, as the agent app does: TYPESAFE_API_KEY comes from the process environment, and models.json routes
//! the provider to a fake System One service on `127.0.0.1:0`, which records the request and approves.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::auth::types::{ApiKeyAuth, AuthResult, ProviderAuth};
use pi_ai::models::{CreateProviderOptions, create_provider};
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxToolCallOptions, RegisterFauxProviderOptions,
    faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{
    AnyModel, AssistantImages, ClassifierModel, ClassifierResult, ImageModel, ProviderClassifier,
    ProviderImages, StopReason,
};
use pi_codemode::CodemodeSandbox;
use pi_durable::codemode::codemode::{CodemodeToolOptions, create_codemode_extension};
use pi_durable::env::ExecutionEnv;
use pi_durable::harness::types::{HarnessModels, SubmissionDraft};
use pi_durable::harness::usage::USAGE_DOC;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::types::DocArgs;
use serde_json::{Map, Value, json};

use crate::chat_support::{
    ChatEnv, ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat_with_models,
};
use crate::codemode::HookedEnv;
use crate::session_support::context;
use crate::task_support::{Deferred, deferred};

const COST: &str = r#"{ "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }"#;
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

fn usage() -> Value {
    json!({
        "input": 10,
        "output": 2,
        "cacheRead": 0,
        "cacheWrite": 0,
        "totalTokens": 12,
        "cost": { "input": 0.001, "output": 0.0002, "cacheRead": 0, "cacheWrite": 0, "total": 0.0012 },
    })
}

#[derive(Default)]
struct Calls {
    classify: AtomicUsize,
    images: AtomicUsize,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

/// `atFour`: hold classifier calls until four run, then a little longer, so a fifth would show up.
struct Gate {
    open: Mutex<Deferred>,
    at_four: AtomicBool,
}

impl Gate {
    fn open(&self) -> Deferred {
        self.open.lock().clone()
    }

    /// `gate.open = deferred()`.
    fn reset(&self) {
        *self.open.lock() = deferred();
    }
}

struct ModelsChat {
    setup: ChatSetup,
    calls: Arc<Calls>,
    gate: Arc<Gate>,
}

/// A chat whose models also have a classifier and an image model of a test provider, and the code mode extension.
fn models_chat() -> ModelsChat {
    let setup = chat_setup(RegisterFauxProviderOptions::default());
    let calls: Arc<Calls> = Arc::default();
    let gate = Arc::new(Gate {
        open: Mutex::new(deferred()),
        at_four: AtomicBool::new(false),
    });
    gate.open().resolve(());
    let cost: Value = serde_json::from_str(COST).unwrap();
    let judge: ClassifierModel = serde_json::from_value(json!({
        "id": "judge",
        "name": "Judge",
        "api": "test-classifier",
        "provider": "test",
        "baseUrl": "https://example.invalid",
        "input": ["text"],
        "cost": cost,
        "headers": { "authorization": "secret" },
        "type": "classifier",
        "contextWindow": 1000,
    }))
    .unwrap();
    let painter: ImageModel = serde_json::from_value(json!({
        "id": "painter",
        "name": "Painter",
        "api": "test-images",
        "provider": "test",
        "baseUrl": "https://example.invalid",
        "input": ["text"],
        "cost": cost,
        "type": "image",
        "output": ["image"],
    }))
    .unwrap();
    let (classify_calls, classify_gate) = (calls.clone(), gate.clone());
    let classifier = ProviderClassifier {
        classify: Arc::new(move |model, classifier_context, _options| {
            let calls = classify_calls.clone();
            let gate = classify_gate.clone();
            let (api, provider, id) = (model.api.clone(), model.provider.clone(), model.id.clone());
            let fail = classifier_context.state.get("fail") == Some(&json!(true));
            async move {
                calls.classify.fetch_add(1, Ordering::SeqCst);
                if fail {
                    return Ok(serde_json::from_value::<ClassifierResult>(json!({
                        "api": api,
                        "provider": provider,
                        "model": id,
                        "answers": {},
                        "stopReason": "error",
                        "errorMessage": "quota exceeded",
                        "timestamp": 0,
                    }))
                    .unwrap());
                }
                let in_flight = calls.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                calls.max_in_flight.fetch_max(in_flight, Ordering::SeqCst);
                if gate.at_four.load(Ordering::SeqCst) && in_flight == 4 {
                    let open = gate.open();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        open.resolve(());
                    });
                }
                let _ = gate.open().promise.await;
                calls.in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(serde_json::from_value::<ClassifierResult>(json!({
                    "api": api,
                    "provider": provider,
                    "model": id,
                    "answers": { "good": { "type": "bool", "probability": 1 } },
                    "usage": usage(),
                    "stopReason": "stop",
                    "timestamp": 0,
                }))
                .unwrap())
            }
            .boxed()
        }),
    };
    let image_calls = calls.clone();
    let images = ProviderImages {
        generate_images: Arc::new(move |model, _images_context, _options| {
            image_calls.images.fetch_add(1, Ordering::SeqCst);
            let result: AssistantImages = serde_json::from_value(json!({
                "api": model.api,
                "provider": model.provider,
                "model": model.id,
                "output": [{ "type": "image", "data": PNG, "mimeType": "image/png" }],
                "stopReason": "stop",
                "timestamp": 0,
            }))
            .unwrap();
            async move { Ok(result) }.boxed()
        }),
    };
    setup.models.set_provider(
        create_provider(CreateProviderOptions {
            id: "test".to_owned(),
            auth: ProviderAuth {
                api_key: Some(ApiKeyAuth {
                    name: "Test".to_owned(),
                    login: None,
                    check: None,
                    resolve: Arc::new(|_| async { Ok(Some(AuthResult::default())) }.boxed()),
                }),
                oauth: None,
            },
            models: vec![AnyModel::Classifier(judge), AnyModel::Image(painter)],
            classifiers: Some(IndexMap::from([("test-classifier".to_owned(), classifier)])),
            images: Some(IndexMap::from([("test-images".to_owned(), images)])),
            ..CreateProviderOptions::default()
        })
        .unwrap(),
    );
    setup
        .registry
        .install(Arc::new(create_codemode_extension(
            CodemodeToolOptions::new(Arc::new(CodemodeSandbox::new(Default::default()).unwrap())),
        )))
        .unwrap();
    ModelsChat { setup, calls, gate }
}

/// What `run()` returns: the result's text without its header, its message, and the conversation's usage.
struct Ran {
    text: String,
    message: Value,
    usage: Option<Value>,
}

static HEADER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"^Script (completed|failed)\nWall time [\d.]+ seconds\nOutput:\n").unwrap()
});

async fn run(chat: &ModelsChat, code: &str, env: Option<Arc<dyn ExecutionEnv>>) -> Ran {
    run_with_models(
        chat,
        code,
        env,
        HarnessModels::Models(chat.setup.models.clone()),
    )
    .await
}

/// [`run`] with the Harness reading `models`.
async fn run_with_models(
    chat: &ModelsChat,
    code: &str,
    env: Option<Arc<dyn ExecutionEnv>>,
    models: HarnessModels,
) -> Ran {
    let mut args = Map::new();
    args.insert("code".to_owned(), json!(code));
    chat.setup.faux.set_responses(vec![
        faux_assistant_message(
            faux_tool_call(
                "codemode",
                args,
                FauxToolCallOptions {
                    id: Some("s1".to_owned()),
                },
            ),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::ToolUse),
                ..FauxAssistantMessageOptions::default()
            },
        )
        .into(),
        faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into(),
    ]);
    let opened = open_chat_with_models(
        Arc::new(MemoryStorage::new()),
        &chat.setup,
        OpenChatOptions {
            env: env.map(ChatEnv::Env),
        },
        models,
    )
    .await
    .unwrap();
    let input: SubmissionDraft =
        serde_json::from_value(json!({ "type": "input", "content": "go" })).unwrap();
    opened
        .root
        .submit(input, &context())
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
    let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
    let entry = entries
        .iter()
        .find(|candidate| candidate.kind == "pi.tool-result")
        .unwrap();
    let message = serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap();
    let text: String = message["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            item.get("text").and_then(Value::as_str).map_or_else(
                || format!("<{}>", item["type"].as_str().unwrap_or("")),
                str::to_owned,
            )
        })
        .collect();
    let text = HEADER.replace(&text, "").into_owned();
    let usage = opened
        .harness
        .snapshot(
            &USAGE_DOC.erased(),
            DocArgs::owned(opened.root.id()),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| value.to_value());
    opened.harness.close(&context()).await.unwrap();
    Ran {
        text,
        message,
        usage,
    }
}

fn parse(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| panic!("JSON text, got {text:?}"))
}

/// `expect(details.calls).toMatchObject(expected)`.
fn assert_calls(message: &Value, expected: Value) {
    crate::session_support::assert_match_object(&message["details"]["calls"], &expected);
}

mod code_mode_models {
    use super::*;

    #[tokio::test]
    async fn reads_the_model_catalog_without_credentials_in_headers() {
        let chat = models_chat();
        let ran = run(
            &chat,
            r#"const classifiers = await models.getModelsOfType("classifier", "test");
			const one = await models.getModelOfType("classifier", "test", "judge");
			const available = await models.getAvailableOfType("image");
			return [classifiers.map((m) => m.id), one.id, "headers" in one, available.map((m) => m.id)];"#,
            None,
        )
        .await;
        assert_eq!(
            parse(&ran.text),
            json!([["judge"], "judge", false, ["painter"]])
        );
    }

    #[tokio::test]
    async fn classifies_through_an_internal_tool_a_nested_call_with_its_usage_hidden_from_tools_and_listings()
     {
        let chat = models_chat();
        let ran = run(
            &chat,
            r#"const model = await models.getModelOfType("classifier", "test", "judge");
			const result = await models.classify(model, {
				state: { text: "hi" },
				questions: { good: { type: "bool", instructions: "Is it good?", criteria: { true: "yes", false: "no" } } },
			});
			const found = (await searchTools("classify generate images models")).length;
			const described = (await describeTool("pi.codemode.models.classify")) !== undefined;
			return [result.stopReason, result.answers.good.probability === 1, Object.keys(tools).some((name) => name.includes("models")), ALL_TOOLS.some((tool) => tool.name.includes("models")), found, described];"#,
            None,
        )
        .await;
        assert_eq!(
            parse(&ran.text),
            json!(["stop", true, false, false, 0, false])
        );
        assert_eq!(chat.calls.classify.load(Ordering::SeqCst), 1);
        assert_calls(
            &ran.message,
            json!([{ "name": "models.classify", "status": "ok" }]),
        );
        // Counted once, under the internal tool, by the Harness.
        let total = ran.usage.unwrap()["tools"]["pi.codemode.models.classify"]["cost"]["total"]
            .as_f64()
            .unwrap();
        assert!((total - 0.0012).abs() < 0.005, "{total}");
    }

    #[tokio::test]
    async fn resolves_a_model_call_that_failed_with_its_result_as_the_coding_agent_does() {
        let chat = models_chat();
        let ran = run(
            &chat,
            r#"const model = await models.getModelOfType("classifier", "test", "judge");
			const result = await models.classify(model, {
				state: { fail: true },
				questions: { good: { type: "bool", instructions: "?", criteria: { true: "y", false: "n" } } },
			});
			return [result.stopReason, result.errorMessage];"#,
            None,
        )
        .await;
        assert_eq!(parse(&ran.text), json!(["error", "quota exceeded"]));
        // The row still shows the failure.
        assert_calls(
            &ran.message,
            json!([{ "name": "models.classify", "status": "error" }]),
        );
    }

    #[tokio::test]
    async fn rejects_a_bad_classifier_context_with_the_expected_shape_before_any_request() {
        let chat = models_chat();
        let ran = run(
            &chat,
            r#"const model = await models.getModelOfType("classifier", "test", "judge");
			try { await models.classify(model, { prompt: "x" }); } catch (error) { return error.message; }"#,
            None,
        )
        .await;
        assert!(
            ran.text.contains("context.state must be an object"),
            "{}",
            ran.text
        );
        assert!(ran.text.contains("Expected context:"), "{}", ran.text);
        assert_eq!(chat.calls.classify.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn runs_at_most_four_model_calls_at_once() {
        let chat = models_chat();
        chat.gate.reset();
        chat.gate.at_four.store(true, Ordering::SeqCst);
        let ran = run(
            &chat,
            r#"const model = await models.getModelOfType("classifier", "test", "judge");
			const context = { state: {}, questions: { good: { type: "bool", instructions: "?", criteria: { true: "y", false: "n" } } } };
			return (await Promise.all(Array.from({ length: 8 }, () => models.classify(model, context)))).length;"#,
            None,
        )
        .await;
        assert_eq!(ran.text, "8");
        assert_eq!(chat.calls.classify.load(Ordering::SeqCst), 8);
        assert_eq!(chat.calls.max_in_flight.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn does_not_start_a_model_call_that_waited_for_a_slot_after_the_script_ended() {
        let chat = models_chat();
        chat.gate.reset();
        let directory = tempfile::Builder::new()
            .prefix("pi-codemode-models-")
            .tempdir()
            .unwrap();
        // The result spills to a file after the script ended and before the tool returns. Then the running calls
        // finish and free their slots, which the two waiting calls would take.
        let mut slow_temp_files = HookedEnv::new(directory.path());
        let gate = chat.gate.clone();
        slow_temp_files.before_temp_dir = Some(Arc::new(move || {
            gate.open().resolve(());
            tokio::time::sleep(Duration::from_millis(100)).boxed()
        }));
        let ran = run(
            &chat,
            r#"const model = await models.getModelOfType("classifier", "test", "judge");
				const context = { state: {}, questions: { good: { type: "bool", instructions: "?", criteria: { true: "y", false: "n" } } } };
				for (let i = 0; i < 6; i++) models.classify(model, context).catch(() => {});
				// A journaled call after them: by its result, the first four have been launched.
				await models.getModelsOfType("image");
				return "x".repeat(60000);"#,
            Some(Arc::new(slow_temp_files)),
        )
        .await;
        assert!(ran.text.contains("[Full output: "), "{}", ran.text);
        assert_eq!(chat.calls.classify.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn notes_generated_images_the_script_did_not_show() {
        let chat = models_chat();
        let hidden = run(
            &chat,
            r#"const model = await models.getModelOfType("image", "test", "painter");
			const result = await models.generateImages(model, { input: [{ type: "text", text: "a cat" }] });
			return result.output.length;"#,
            None,
        )
        .await;
        assert!(
            hidden.text.contains(
                "Note: models.generateImages() returned 1 image that the script did not show"
            ),
            "{}",
            hidden.text
        );
        let shown = run(
            &models_chat(),
            r#"const model = await models.getModelOfType("image", "test", "painter");
			const result = await models.generateImages(model, { input: [{ type: "text", text: "a cat" }] });
			image(result.output[0]);"#,
            None,
        )
        .await;
        assert!(!shown.text.contains("Note:"), "{}", shown.text);
        assert!(
            shown.message["content"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["type"] == "image")
        );
    }
}

/// Rust only: `models.classify()` of a script reaches the built-in TypeSafe provider as it does in the agent app,
/// which runs code mode over a coding agent `ModelRuntime` with TYPESAFE_API_KEY in its environment.
mod rust_port {
    use std::convert::Infallible;

    use http_body_util::{BodyExt, Full};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use pi_ai::models_store::InMemoryModelsStore;
    use pi_coding_agent::core::auth_storage::AuthStorage;
    use pi_coding_agent::core::model_runtime::{CreateModelRuntimeOptions, ModelRuntime};

    use super::*;
    use crate::env_node::{in_own_process, set_env_var, test_name};

    /// The key the runtime reads from its environment. Not a real key: every request goes to [`TypeSafeServer`].
    const TYPESAFE_API_KEY: &str = "sk-typesafe-test";

    /// What the fake TypeSafe service received.
    #[derive(Clone, Debug)]
    struct Received {
        method: String,
        path: String,
        headers: hyper::HeaderMap,
        body: Value,
    }

    /// A fake TypeSafe System One service on `127.0.0.1:0` that records each request and approves.
    struct TypeSafeServer {
        base_url: String,
        requests: Arc<Mutex<Vec<Received>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for TypeSafeServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn start_typesafe_server() -> TypeSafeServer {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests: Arc<Mutex<Vec<Received>>> = Arc::default();
        let recorded = requests.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let recorded = recorded.clone();
                tokio::spawn(async move {
                    let service =
                        service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                            let recorded = recorded.clone();
                            async move {
                                let (parts, body) = request.into_parts();
                                let body = body.collect().await.unwrap().to_bytes();
                                recorded.lock().push(Received {
                                    method: parts.method.to_string(),
                                    path: parts.uri.path().to_owned(),
                                    headers: parts.headers,
                                    body: serde_json::from_slice(&body).unwrap_or(Value::Null),
                                });
                                let answer = pi_js::stringify(&json!({
                                    "answers": { "good": { "type": "noul", "noul": 0.8 } },
                                    "usage": { "input_tokens": 300, "output_tokens": 20 },
                                }));
                                Ok::<_, Infallible>(
                                    hyper::Response::builder()
                                        .status(200)
                                        .header("content-type", "application/json")
                                        .body(Full::new(bytes::Bytes::from(answer)))
                                        .unwrap(),
                                )
                            }
                        });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        TypeSafeServer {
            base_url: format!("http://127.0.0.1:{}/v1", address.port()),
            requests,
            task,
        }
    }

    /// A runtime with the built-in providers, whose models.json routes the typesafe provider to `base_url`, and the
    /// chat's faux provider for the conversation's own model.
    async fn create_runtime(
        chat: &ModelsChat,
        base_url: &str,
    ) -> (Arc<ModelRuntime>, tempfile::TempDir) {
        let dir = tempfile::Builder::new()
            .prefix("pi-codemode-typesafe-")
            .tempdir()
            .unwrap();
        let models_path = dir.path().join("models.json");
        std::fs::write(
            &models_path,
            pi_js::stringify(&json!({ "providers": { "typesafe": { "baseUrl": base_url } } })),
        )
        .unwrap();
        let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(Arc::new(AuthStorage::in_memory(None))),
            models_store: Some(Arc::new(InMemoryModelsStore::new())),
            models_path: Some(Some(models_path.to_string_lossy().into_owned())),
            allow_model_network: Some(false),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap();
        runtime
            .register_native_provider(chat.setup.faux.provider.clone())
            .unwrap();
        (Arc::new(runtime), dir)
    }

    #[tokio::test]
    async fn classifies_with_the_built_in_typesafe_provider_of_a_model_runtime_configured_from_its_environment()
     {
        // The test sets TYPESAFE_API_KEY, as the app's environment has it, so it runs in a process of its own:
        // the test binary's other tests share its process and run in parallel. The fake key replaces a real key a
        // shell may export, so no request can authenticate with the real service.
        in_own_process(
            test_name!(
                classifies_with_the_built_in_typesafe_provider_of_a_model_runtime_configured_from_its_environment
            ),
            async {
                set_env_var("TYPESAFE_API_KEY", Some(TYPESAFE_API_KEY));
            let server = start_typesafe_server().await;
            let chat = models_chat();
            let (runtime, _dir) = create_runtime(&chat, &server.base_url).await;

            let ran = run_with_models(
                &chat,
                r#"const model = await models.getModelOfType("classifier", "typesafe", "jev-latest");
    			const available = await models.getAvailableOfType("classifier", "typesafe");
    			const result = await models.classify(model, {
    				state: { text: "hi" },
    				questions: { good: { type: "bool", instructions: "Is it good?", criteria: { true: "yes", false: "no" } } },
    			});
    			return [model.api, available.map((m) => m.id).includes("jev-latest"), result.stopReason, result.answers, result.errorMessage ?? null];"#,
                None,
                HarnessModels::Models(runtime),
            )
            .await;

            assert_eq!(
                parse(&ran.text),
                json!([
                    "typesafe-system-one",
                    true,
                    "stop",
                    { "good": { "type": "bool", "probability": 0.8 } },
                    null,
                ])
            );
            let requests = server.requests.lock().clone();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(request.method, "POST");
            assert_eq!(request.path, "/v1/systemone");
            assert_eq!(
                request.headers.get("authorization").unwrap(),
                &format!("Bearer {TYPESAFE_API_KEY}")
            );
            assert_eq!(
                request.headers.get("content-type").unwrap(),
                "application/json"
            );
            // The request TypeSafe's System One API gets: the bool question goes out as `noul`.
            assert_eq!(
                request.body,
                json!({
                    "model": "jev-latest",
                    "state": { "text": "hi" },
                    "questions": {
                        "good": {
                            "type": "noul",
                            "instructions": "Is it good?",
                            "criteria": { "true": "yes", "false": "no" },
                        },
                    },
                })
            );
            assert_calls(
                &ran.message,
                json!([{ "name": "models.classify", "status": "ok" }]),
            );
            // The Harness counts the usage the service reported under the internal tool.
            let tool_usage = &ran.usage.unwrap()["tools"]["pi.codemode.models.classify"];
            assert_eq!(tool_usage["input"], json!(300));
            assert_eq!(tool_usage["output"], json!(20));
            },
        )
        .await;
    }
}
