//! Port of packages/ai/test/cache-retention.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getModel`, `normalizeContext` and `stream` from compat.ts are `get_builtin_model` of providers/all.rs,
//!   `normalize_context` of utils/transcript.rs, and the Anthropic Messages `stream` with compat.ts's
//!   `withEnvApiKey` as `get_env_api_key`. `MODELS.<provider>[<id>]` from models.generated.ts is `get_builtin_model`.
//! - The OpenAI Responses and OpenAI Completions APIs come in phase 7: their cases are ported and ignored, and
//!   `stream_openai_responses` and `stream_openai_completions` below stand in for their `stream`.
//! - `it.skipIf(!process.env.<KEY>)` cases are ignored until David provides the key, or with phase 7 where they need
//!   a phase 7 API.
//! - `it.each` cases are one test per row, named after the row.
//! - `beforeEach` and `afterEach` save and restore `PI_CACHE_RETENTION` through [`CacheRetentionEnv`], which holds the
//!   target's environment lock (env_lock.rs) for the whole case.

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::env_api_keys::get_env_api_key;
use pi_ai::providers::all::get_builtin_model;
use pi_ai::providers::model_schema::CacheRetention;
use pi_ai::types::{AssistantMessageEvent, Context, Model, StreamOptions, TranscriptContext};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};
use tokio::sync::MutexGuard;

use crate::env_lock::{lock_env_async, remove_var, set_var};

/// `beforeEach` and `afterEach` of "Cache Retention (PI_CACHE_RETENTION)": unsets `PI_CACHE_RETENTION` for the case
/// and puts its original value back when dropped.
struct CacheRetentionEnv {
    original_env: Option<String>,
    _lock: MutexGuard<'static, ()>,
}

impl CacheRetentionEnv {
    async fn new() -> Self {
        let lock = lock_env_async().await;
        let original_env = std::env::var("PI_CACHE_RETENTION").ok();
        remove_var("PI_CACHE_RETENTION");
        Self {
            original_env,
            _lock: lock,
        }
    }
}

impl Drop for CacheRetentionEnv {
    fn drop(&mut self) {
        match &self.original_env {
            Some(original_env) => set_var("PI_CACHE_RETENTION", original_env),
            None => remove_var("PI_CACHE_RETENTION"),
        }
    }
}

/// `stopAfterPayload(capture)`: an `onPayload` that records the payload and ends the request.
fn stop_after_payload(captured: &Arc<Mutex<Option<Value>>>) -> pi_ai::types::OnPayload<Model> {
    let captured = captured.clone();
    Arc::new(move |payload, _model| {
        *captured.lock() = Some(payload);
        Box::pin(async { Err("payload captured".into()) })
    })
}

fn context() -> TranscriptContext {
    normalize_context(
        &serde_json::from_value::<Context>(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Hello", "timestamp": 1 }],
        }))
        .unwrap(),
    )
}

fn get_model(provider: &str, id: &str) -> Model {
    get_builtin_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

/// Streams with the Anthropic Messages API until the first error event and returns the payload `onPayload` saw.
async fn capture_anthropic_payload(
    model: &Model,
    configure: impl FnOnce(&mut AnthropicOptions),
) -> Option<Value> {
    let captured: Arc<Mutex<Option<Value>>> = Arc::default();
    let mut options = AnthropicOptions::default();
    options.base.on_payload = Some(stop_after_payload(&captured));
    configure(&mut options);
    let s = stream_anthropic(model, &context(), Some(options));
    let mut events = s.iter();
    while let Some(event) = events.next().await {
        if matches!(event, AssistantMessageEvent::Error { .. }) {
            break;
        }
    }
    captured.lock().take()
}

/// `stream` of api/openai-responses.ts, which comes in phase 7. Returns the payload `onPayload` saw.
async fn stream_openai_responses(model: &Model, _options: StreamOptions) -> Option<Value> {
    panic!("the {} API comes in phase 7", model.api)
}

/// `stream` of api/openai-completions.ts, which comes in phase 7. Returns the payload `onPayload` saw.
async fn stream_openai_completions(
    model: &Model,
    _context: Value,
    _options: StreamOptions,
) -> Option<Value> {
    panic!("the {} API comes in phase 7", model.api)
}

fn openai_options(
    api_key: &str,
    cache_retention: Option<CacheRetention>,
    session_id: Option<&str>,
) -> StreamOptions {
    let mut options = StreamOptions {
        cache_retention,
        session_id: session_id.map(str::to_owned),
        ..StreamOptions::default()
    };
    options.base.api_key = Some(api_key.to_owned());
    options
}

fn with_compat(mut model: Model, compat: Value) -> Model {
    model.compat = Some(compat.as_object().unwrap().clone());
    model
}

mod cache_retention_pi_cache_retention {
    use super::*;

    mod anthropic_provider {
        use super::*;

        #[tokio::test]
        #[ignore = "credentials: ANTHROPIC_API_KEY; the key only satisfies compat.ts, and the _with_a_fake_key twin checks the same payload"]
        async fn should_use_default_cache_ttl_no_ttl_field_when_pi_cache_retention_is_not_set() {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model("anthropic", "claude-haiku-4-5");

            let captured_payload = capture_anthropic_payload(&model, |options| {
                options.base.api_key = get_env_api_key(&model.provider, None);
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            // System prompt should have cache_control without ttl
            assert!(captured_payload.get("system").is_some());
            assert_eq!(
                captured_payload["system"][0]["cache_control"],
                json!({ "type": "ephemeral" })
            );
        }

        #[tokio::test]
        #[ignore = "credentials: ANTHROPIC_API_KEY; the key only satisfies compat.ts, and the _with_a_fake_key twin checks the same payload"]
        async fn should_use_1h_cache_ttl_when_pi_cache_retention_long() {
            let _env = CacheRetentionEnv::new().await;
            set_var("PI_CACHE_RETENTION", "long");
            let model = get_model("anthropic", "claude-haiku-4-5");

            let captured_payload = capture_anthropic_payload(&model, |options| {
                options.base.api_key = get_env_api_key(&model.provider, None);
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            // System prompt should have cache_control with ttl: "1h"
            assert!(captured_payload.get("system").is_some());
            assert_eq!(
                captured_payload["system"][0]["cache_control"],
                json!({ "type": "ephemeral", "ttl": "1h" })
            );
        }

        // The two cases above need ANTHROPIC_API_KEY only because compat.ts's `stream` reads it; `onPayload` stops
        // the request before anything is sent. With a fake key they check the same payload on the same model
        // and base URL.
        #[tokio::test]
        async fn should_use_default_cache_ttl_no_ttl_field_when_pi_cache_retention_is_not_set_with_a_fake_key()
         {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model("anthropic", "claude-haiku-4-5");

            let captured_payload = capture_anthropic_payload(&model, |options| {
                options.base.api_key = Some("fake-key".to_owned());
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("system").is_some());
            assert_eq!(
                captured_payload["system"][0]["cache_control"],
                json!({ "type": "ephemeral" })
            );
        }

        #[tokio::test]
        async fn should_use_1h_cache_ttl_when_pi_cache_retention_long_with_a_fake_key() {
            let _env = CacheRetentionEnv::new().await;
            set_var("PI_CACHE_RETENTION", "long");
            let model = get_model("anthropic", "claude-haiku-4-5");

            let captured_payload = capture_anthropic_payload(&model, |options| {
                options.base.api_key = Some("fake-key".to_owned());
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("system").is_some());
            assert_eq!(
                captured_payload["system"][0]["cache_control"],
                json!({ "type": "ephemeral", "ttl": "1h" })
            );
        }

        #[tokio::test]
        async fn should_add_ttl_for_non_api_anthropic_com_baseurl_by_default() {
            let _env = CacheRetentionEnv::new().await;
            set_var("PI_CACHE_RETENTION", "long");

            // Create a model with a different baseUrl (simulating a proxy)
            let mut proxy_model = get_model("anthropic", "claude-haiku-4-5");
            proxy_model.base_url = "https://my-proxy.example.com/v1".to_owned();

            // The payload is captured before the request would go to the fake proxy.
            let captured_payload = capture_anthropic_payload(&proxy_model, |options| {
                options.base.api_key = Some("fake-key".to_owned());
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert_eq!(
                captured_payload["system"][0]["cache_control"],
                json!({ "type": "ephemeral", "ttl": "1h" })
            );
        }

        #[tokio::test]
        async fn should_omit_ttl_when_supportslongcacheretention_is_false() {
            let _env = CacheRetentionEnv::new().await;
            let mut proxy_model = with_compat(
                get_model("anthropic", "claude-haiku-4-5"),
                json!({ "supportsLongCacheRetention": false }),
            );
            proxy_model.base_url = "https://my-proxy.example.com/v1".to_owned();

            let captured_payload = capture_anthropic_payload(&proxy_model, |options| {
                options.base.api_key = Some("fake-key".to_owned());
                options.base.cache_retention = Some(CacheRetention::Long);
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert_eq!(
                captured_payload["system"][0]["cache_control"],
                json!({ "type": "ephemeral" })
            );
        }

        #[tokio::test]
        async fn should_omit_cache_control_when_cacheretention_is_none() {
            let _env = CacheRetentionEnv::new().await;
            let base_model = get_model("anthropic", "claude-haiku-4-5");

            let captured_payload = capture_anthropic_payload(&base_model, |options| {
                options.base.api_key = Some("fake-key".to_owned());
                options.base.cache_retention = Some(CacheRetention::None);
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload["system"][0].get("cache_control").is_none());
        }

        #[tokio::test]
        async fn should_add_cache_control_to_string_user_messages() {
            let _env = CacheRetentionEnv::new().await;
            let base_model = get_model("anthropic", "claude-haiku-4-5");

            let captured_payload = capture_anthropic_payload(&base_model, |options| {
                options.base.api_key = Some("fake-key".to_owned());
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            let last_message = captured_payload["messages"]
                .as_array()
                .unwrap()
                .last()
                .unwrap();
            let content = last_message["content"].as_array().expect("array content");
            let last_block = content.last().unwrap();
            assert_eq!(last_block["cache_control"], json!({ "type": "ephemeral" }));
        }

        #[tokio::test]
        async fn should_set_1h_cache_ttl_when_cacheretention_is_long() {
            let _env = CacheRetentionEnv::new().await;
            let base_model = get_model("anthropic", "claude-haiku-4-5");

            let captured_payload = capture_anthropic_payload(&base_model, |options| {
                options.base.api_key = Some("fake-key".to_owned());
                options.base.cache_retention = Some(CacheRetention::Long);
            })
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert_eq!(
                captured_payload["system"][0]["cache_control"],
                json!({ "type": "ephemeral", "ttl": "1h" })
            );
        }
    }

    mod openai_responses_provider {
        use super::*;

        /// `it.each([...])("does not enable cache warming from the documented TTL alone for %s")`.
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for(model_id: &str) {
            assert_eq!(get_model("openai", model_id).prompt_cache, None);
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_5_6_luna() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-5.6-luna");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_5_6_sol() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-5.6-sol");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_5_6_terra() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-5.6-terra");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_6_astra() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-6-astra");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_6_luna() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-6-luna");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_6_sol() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-6-sol");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_6_1_terra() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-6.1-terra");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_6_2_astra() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-6.2-astra");
        }

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_6_2_sol() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-6.2-sol");
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_not_set_prompt_cache_retention_when_pi_cache_retention_is_not_set() {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model("openai", "gpt-4o-mini");
            let mut options = StreamOptions::default();
            options.base.api_key = get_env_api_key(&model.provider, None);

            let captured_payload = stream_openai_responses(&model, options).await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("prompt_cache_retention").is_none());
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_set_prompt_cache_retention_to_24h_when_pi_cache_retention_long() {
            let _env = CacheRetentionEnv::new().await;
            set_var("PI_CACHE_RETENTION", "long");
            let model = get_model("openai", "gpt-4o-mini");
            let mut options = StreamOptions::default();
            options.base.api_key = get_env_api_key(&model.provider, None);

            let captured_payload = stream_openai_responses(&model, options).await;

            let captured_payload = captured_payload.expect("payload");
            assert_eq!(captured_payload["prompt_cache_retention"], "24h");
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_set_prompt_cache_retention_for_non_api_openai_com_baseurl_by_default() {
            let _env = CacheRetentionEnv::new().await;
            set_var("PI_CACHE_RETENTION", "long");

            // Create a model with a different baseUrl (simulating a proxy)
            let mut proxy_model = get_model("openai", "gpt-4o-mini");
            proxy_model.base_url = "https://my-proxy.example.com/v1".to_owned();

            let captured_payload =
                stream_openai_responses(&proxy_model, openai_options("sk-fake-key", None, None))
                    .await;

            let captured_payload = captured_payload.expect("payload");
            assert_eq!(captured_payload["prompt_cache_retention"], "24h");
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_omit_prompt_cache_retention_when_supportslongcacheretention_is_false() {
            let _env = CacheRetentionEnv::new().await;
            let model = with_compat(
                get_model("openai", "gpt-4o-mini"),
                json!({ "supportsLongCacheRetention": false }),
            );

            let captured_payload = stream_openai_responses(
                &model,
                openai_options(
                    "sk-fake-key",
                    Some(CacheRetention::Long),
                    Some("session-compat-false"),
                ),
            )
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("prompt_cache_retention").is_none());
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_omit_prompt_cache_key_and_disable_implicit_writes_when_cacheretention_is_none()
         {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model("openai", "gpt-5.6-sol");

            let captured_payload = stream_openai_responses(
                &model,
                openai_options("sk-fake-key", Some(CacheRetention::None), Some("session-1")),
            )
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("prompt_cache_key").is_none());
            assert!(captured_payload.get("prompt_cache_retention").is_none());
            assert_eq!(
                captured_payload["prompt_cache_options"],
                json!({ "mode": "explicit" })
            );
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_omit_prompt_cache_options_for_models_that_reject_it() {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model("openai", "gpt-4o-mini");

            let captured_payload = stream_openai_responses(
                &model,
                openai_options("sk-fake-key", Some(CacheRetention::None), Some("session-1")),
            )
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("prompt_cache_key").is_none());
            assert!(captured_payload.get("prompt_cache_options").is_none());
        }

        /// `it.each([...])("should use the supported long cache field for %s")`.
        async fn should_use_the_supported_long_cache_field_for(
            model_id: &str,
            retention: Option<&str>,
            cache_options: Option<Value>,
        ) {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model("openai", model_id);

            let captured_payload = stream_openai_responses(
                &model,
                openai_options("sk-fake-key", Some(CacheRetention::Long), Some("session-2")),
            )
            .await
            .unwrap_or(Value::Null);

            assert_eq!(captured_payload["prompt_cache_key"], "session-2");
            assert_eq!(
                captured_payload.get("prompt_cache_retention"),
                retention.map(|retention| json!(retention)).as_ref()
            );
            assert_eq!(
                captured_payload.get("prompt_cache_options"),
                cache_options.as_ref()
            );
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_use_the_supported_long_cache_field_for_gpt_4o_mini() {
            should_use_the_supported_long_cache_field_for("gpt-4o-mini", Some("24h"), None).await;
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_use_the_supported_long_cache_field_for_gpt_6_astra() {
            should_use_the_supported_long_cache_field_for(
                "gpt-6-astra",
                None,
                Some(json!({ "ttl": "30m" })),
            )
            .await;
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_use_the_supported_long_cache_field_for_gpt_6_sol() {
            should_use_the_supported_long_cache_field_for(
                "gpt-6-sol",
                None,
                Some(json!({ "ttl": "30m" })),
            )
            .await;
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Codex sends no prompt cache retention"]
        async fn should_use_the_supported_long_cache_field_for_gpt_6_luna() {
            should_use_the_supported_long_cache_field_for(
                "gpt-6-luna",
                None,
                Some(json!({ "ttl": "30m" })),
            )
            .await;
        }
    }

    mod openai_completions_provider {
        use super::*;

        fn create_completions_model(compat: Option<Value>) -> Model {
            let mut model = json!({
                "id": "test-model",
                "name": "Test Model",
                "api": "openai-completions",
                "provider": "test-openai-completions",
                "baseUrl": "https://my-proxy.example.com/v1",
                "reasoning": false,
                "input": ["text"],
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                "contextWindow": 128000,
                "maxTokens": 4096,
            });
            if let Some(compat) = compat {
                model["compat"] = compat;
            }
            serde_json::from_value(model).unwrap()
        }

        fn context_json() -> Value {
            serde_json::to_value(context()).unwrap()
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
        async fn should_set_prompt_cache_retention_for_non_api_openai_com_baseurl_by_default() {
            let _env = CacheRetentionEnv::new().await;
            let captured_payload = stream_openai_completions(
                &create_completions_model(None),
                context_json(),
                openai_options(
                    "fake-key",
                    Some(CacheRetention::Long),
                    Some("session-completions"),
                ),
            )
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert_eq!(captured_payload["prompt_cache_key"], "session-completions");
            assert_eq!(captured_payload["prompt_cache_retention"], "24h");
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
        async fn should_omit_prompt_cache_retention_when_supportslongcacheretention_is_false() {
            let _env = CacheRetentionEnv::new().await;
            let captured_payload = stream_openai_completions(
                &create_completions_model(Some(json!({ "supportsLongCacheRetention": false }))),
                context_json(),
                openai_options(
                    "fake-key",
                    Some(CacheRetention::Long),
                    Some("session-completions-false"),
                ),
            )
            .await;

            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("prompt_cache_key").is_none());
            assert!(captured_payload.get("prompt_cache_retention").is_none());
        }

        /// `it.each([...])("should omit long cache retention for $provider/$id")`.
        async fn should_omit_long_cache_retention_for(provider: &str, id: &str) {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model(provider, id);

            let captured_payload = stream_openai_completions(
                &model,
                context_json(),
                openai_options(
                    "fake-key",
                    Some(CacheRetention::Long),
                    Some("session-opencode-long-cache-unsupported"),
                ),
            )
            .await;

            assert_eq!(
                model
                    .compat
                    .as_ref()
                    .and_then(|compat| compat.get("supportsLongCacheRetention")),
                Some(&json!(false))
            );
            let captured_payload = captured_payload.expect("payload");
            assert!(captured_payload.get("prompt_cache_key").is_none());
            assert!(captured_payload.get("prompt_cache_retention").is_none());
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
        async fn should_omit_long_cache_retention_for_opencode_deepseek_v4_1_flash() {
            should_omit_long_cache_retention_for("opencode", "deepseek-v4.1-flash").await;
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
        async fn should_omit_long_cache_retention_for_opencode_deepseek_v4_pro() {
            should_omit_long_cache_retention_for("opencode", "deepseek-v4-pro").await;
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
        async fn should_omit_long_cache_retention_for_opencode_minimax_m2_7() {
            should_omit_long_cache_retention_for("opencode", "minimax-m2.7").await;
        }

        /// `it.each([...])("should omit strict field on tools for cerebras/$id")`.
        async fn should_omit_strict_field_on_tools_for_cerebras(id: &str) {
            let _env = CacheRetentionEnv::new().await;
            let model = get_model("cerebras", id);

            let context_with_tools = json!({
                "messages": [
                    {
                        "role": "system",
                        "content": "test",
                        "toolsAdded": [
                            {
                                "name": "t1",
                                "description": "strict tool",
                                "parameters": {
                                    "type": "object",
                                    "properties": { "x": { "type": "string" } },
                                    "required": ["x"],
                                },
                                "constrainedSampling": { "type": "json_schema" },
                            },
                            {
                                "name": "t2",
                                "description": "non-strict tool",
                                "parameters": {
                                    "type": "object",
                                    "properties": { "y": { "type": "string" } },
                                    "required": ["y"],
                                },
                            },
                        ],
                        "timestamp": 0,
                    },
                    { "role": "user", "content": "hello", "timestamp": 1 },
                ],
            });

            let captured_payload = stream_openai_completions(
                &model,
                context_with_tools,
                openai_options("fake-key", None, Some("test")),
            )
            .await;

            assert!(
                model
                    .compat
                    .as_ref()
                    .and_then(|compat| compat.get("supportsStrictMode"))
                    .is_none()
            );
            let captured_payload = captured_payload.expect("payload");
            let tools = captured_payload["tools"].as_array().expect("tools");
            for tool in tools {
                assert!(tool["function"].get("strict").is_none());
            }
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
        async fn should_omit_strict_field_on_tools_for_cerebras_gpt_oss_120b() {
            should_omit_strict_field_on_tools_for_cerebras("gpt-oss-120b").await;
        }

        #[tokio::test]
        #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
        async fn should_omit_strict_field_on_tools_for_cerebras_qwen_3_8_27b() {
            should_omit_strict_field_on_tools_for_cerebras("qwen-3.8-27b").await;
        }
    }
}
