//! Table cases are one test per row, named after the row.
//!
//! [`CacheRetentionEnv`] saves and restores `PI_CACHE_RETENTION` and holds the target's environment lock (env_lock.rs)
//! for the whole case.

use std::sync::Arc;

use parking_lot::Mutex;
use pi_durable_rs_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_durable_rs_ai::env_api_keys::get_env_api_key;
use pi_durable_rs_ai::providers::all::get_builtin_model;
use pi_durable_rs_ai::providers::model_schema::CacheRetention;
use pi_durable_rs_ai::types::{AssistantMessageEvent, Context, Model, TranscriptContext};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};
use tokio::sync::MutexGuard;

use crate::env_lock::{lock_env_async, remove_var, set_var};

/// Unsets `PI_CACHE_RETENTION` for the case and puts its original value back when dropped.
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

/// An `onPayload` that records the payload and ends the request.
fn stop_after_payload(
    captured: &Arc<Mutex<Option<Value>>>,
) -> pi_durable_rs_ai::types::OnPayload<Model> {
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

fn with_compat(mut model: Model, compat: Value) -> Model {
    model.compat = Some(compat.as_object().unwrap().clone());
    model
}

mod cache_retention_pi_cache_retention {
    use super::*;

    mod anthropic_provider {
        use super::*;

        #[tokio::test]
        #[ignore = "credentials: ANTHROPIC_API_KEY; the _with_a_fake_key twin checks the same payload"]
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
        #[ignore = "credentials: ANTHROPIC_API_KEY; the _with_a_fake_key twin checks the same payload"]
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

        // The two cases above need ANTHROPIC_API_KEY only because they read it from the environment; `onPayload` stops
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

        #[test]
        fn does_not_enable_cache_warming_from_the_documented_ttl_alone_for_gpt_6_3_astra() {
            does_not_enable_cache_warming_from_the_documented_ttl_alone_for("gpt-6.3-astra");
        }
    }
}
