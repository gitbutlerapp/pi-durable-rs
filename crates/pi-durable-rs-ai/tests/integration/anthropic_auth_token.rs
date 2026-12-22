//! A `fetch` captures the request pi-ai sends and answers with an SSE body. The cases check its `x-api-key`,
//! `authorization`, `user-agent` and `anthropic-beta` headers and the JSON body's `system`. The Models cases pass that
//! `fetch` in their options.
//!
//! The cases read the process environment through pi-ai (`ANTHROPIC_CUSTOM_HEADERS`, `PI_CACHE_RETENTION`), so they
//! hold the target's environment lock (env_lock.rs).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_durable_rs_ai::auth::types::{ApiKeyAuthInput, AuthContext, AuthResult, ModelAuth};
use pi_durable_rs_ai::env_api_keys::{ANTHROPIC_AUTH_TOKEN_ENV, ANTHROPIC_OAUTH_TOKEN_ENV};
use pi_durable_rs_ai::models::{
    CreateModelsOptions, ModelsSimpleStreamOptions, MutableModels, create_models,
};
use pi_durable_rs_ai::providers::anthropic::anthropic_provider;
use pi_durable_rs_ai::types::{Context, FetchFunction, Model, ProviderHeaders, TranscriptContext};
use pi_durable_rs_ai::utils::identity::{ClientIdentity, UserAgentMode};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use pi_durable_rs_js::abort::AbortController;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;
use crate::identity::user_agent_without_client;

fn create_sse_response() -> String {
    [
        format!(
            "event: message_start\ndata: {}\n",
            pi_durable_rs_js::stringify(&json!({
                "type": "message_start",
                "message": {
                    "id": "msg_test",
                    "usage": { "input_tokens": 1, "output_tokens": 0 },
                },
            }))
        ),
        format!(
            "event: message_delta\ndata: {}\n",
            pi_durable_rs_js::stringify(&json!({
                "type": "message_delta",
                "delta": { "stop_reason": "end_turn" },
                "usage": { "output_tokens": 1 },
            }))
        ),
        format!(
            "event: message_stop\ndata: {}\n",
            pi_durable_rs_js::stringify(&json!({ "type": "message_stop" }))
        ),
    ]
    .join("\n")
}

/// The request the fake `fetch` captured.
struct Captured {
    headers: http::HeaderMap,
    body: Value,
}

impl Captured {
    fn header(&self, name: &str) -> Option<&str> {
        let mut values = self.headers.get_all(name).iter();
        let value = values.next().map(|value| value.to_str().unwrap());
        assert!(values.next().is_none(), "more than one {name} header");
        value
    }

    fn api_key(&self) -> Option<&str> {
        self.header("x-api-key")
    }

    fn authorization(&self) -> Option<&str> {
        self.header("authorization")
    }

    fn betas(&self) -> Option<Vec<String>> {
        self.header("anthropic-beta")
            .map(|betas| betas.split(',').map(str::to_owned).collect())
    }

    fn assert_no_beta(&self, beta: &str) {
        assert!(
            !self.betas().unwrap_or_default().iter().any(|b| b == beta),
            "{:?} contains {beta}",
            self.betas()
        );
    }

    fn assert_system_prompt(&self) {
        let system = self.body["system"].as_array().expect("system");
        assert_eq!(system.len(), 1);
        assert_eq!(system[0]["text"], "System prompt.");
    }
}

/// The request of the case.
#[derive(Clone, Default)]
struct MockState(Arc<Mutex<Option<Captured>>>);

impl MockState {
    fn fetch(&self) -> FetchFunction {
        let state = self.0.clone();
        Arc::new(move |request: reqwest::Request| {
            let body =
                serde_json::from_slice(request.body().and_then(|body| body.as_bytes()).unwrap())
                    .unwrap();
            *state.lock() = Some(Captured {
                headers: request.headers().clone(),
                body,
            });
            let response: reqwest::Response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(create_sse_response())
                .unwrap()
                .into();
            async move { Ok(response) }.boxed()
        })
    }

    fn take(&self) -> Captured {
        self.0.lock().take().expect("no request was sent")
    }
}

fn raw_context() -> Context {
    serde_json::from_value(json!({
        "systemPrompt": "System prompt.",
        "messages": [{ "role": "user", "content": "Hello", "timestamp": 1 }],
    }))
    .unwrap()
}

fn context() -> TranscriptContext {
    normalize_context(&raw_context())
}

fn anthropic_model() -> Model {
    serde_json::from_value(json!({
        "id": "claude-test",
        "name": "Claude Test",
        "api": "anthropic-messages",
        "provider": "anthropic",
        "baseUrl": "https://api.anthropic.com",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 100000,
        "maxTokens": 4096,
    }))
    .unwrap()
}

fn kimi_coding_model() -> Model {
    let mut model = anthropic_model();
    model.id = "kimi-for-coding".to_owned();
    model.name = "Kimi For Coding".to_owned();
    model.provider = "kimi-coding".into();
    model.base_url = "https://api.kimi.com/coding".to_owned();
    model
}

/// An auth context whose `env` answers from a table and whose `file_exists` is always false.
struct Env(HashMap<&'static str, &'static str>);

#[async_trait]
impl AuthContext for Env {
    async fn env(&self, name: &str) -> Option<String> {
        self.0.get(name).map(|value| (*value).to_owned())
    }

    async fn file_exists(&self, _path: &str) -> bool {
        false
    }
}

fn env(vars: &[(&'static str, &'static str)]) -> Arc<Env> {
    Arc::new(Env(vars.iter().copied().collect()))
}

async fn resolve(vars: &[(&'static str, &'static str)]) -> Option<AuthResult> {
    let provider = anthropic_provider(None);
    let auth = provider.auth.api_key.as_ref().unwrap();
    (auth.resolve)(ApiKeyAuthInput {
        ctx: env(vars),
        credential: None,
        signal: AbortController::new().signal().clone(),
    })
    .await
    .unwrap()
}

fn headers(pairs: &[(&str, Option<&str>)]) -> ProviderHeaders {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.map(str::to_owned)))
        .collect()
}

fn anthropic_options(
    mock: &MockState,
    configure: impl FnOnce(&mut AnthropicOptions),
) -> AnthropicOptions {
    let mut options = AnthropicOptions::default();
    options.base.fetch = Some(mock.fetch());
    configure(&mut options);
    options
}

fn models_with(vars: &[(&'static str, &'static str)]) -> Arc<dyn MutableModels> {
    let models = create_models(Some(CreateModelsOptions {
        auth_context: Some(env(vars)),
        ..CreateModelsOptions::default()
    }));
    models.set_provider(anthropic_provider(None));
    models
}

fn models_options(mock: &MockState, headers: Option<ProviderHeaders>) -> ModelsSimpleStreamOptions {
    let mut options = ModelsSimpleStreamOptions::default();
    options.base.fetch = Some(mock.fetch());
    options.base.headers = headers;
    options
}

mod anthropic_auth_token_env {
    use super::*;

    #[tokio::test]
    async fn resolves_anthropic_auth_token_as_a_bearer_authorization_header() {
        let auth = resolve(&[
            ("ANTHROPIC_AUTH_TOKEN", "auth-token"),
            ("ANTHROPIC_OAUTH_TOKEN", "oauth-token"),
            ("ANTHROPIC_API_KEY", "api-key"),
        ])
        .await;

        assert_eq!(
            auth,
            Some(AuthResult {
                auth: ModelAuth {
                    headers: Some(IndexMap::from([(
                        "Authorization".to_owned(),
                        Some("Bearer auth-token".to_owned()),
                    )])),
                    ..ModelAuth::default()
                },
                env: None,
                source: Some(ANTHROPIC_AUTH_TOKEN_ENV.to_owned()),
            })
        );
    }

    #[tokio::test]
    async fn preserves_anthropic_oauth_token_as_oauth_shaped_api_auth() {
        let auth = resolve(&[
            ("ANTHROPIC_OAUTH_TOKEN", "oauth-token"),
            ("ANTHROPIC_API_KEY", "api-key"),
        ])
        .await;

        assert_eq!(
            auth,
            Some(AuthResult {
                auth: ModelAuth {
                    api_key: Some("oauth-token".to_owned()),
                    ..ModelAuth::default()
                },
                env: None,
                source: Some(ANTHROPIC_OAUTH_TOKEN_ENV.to_owned()),
            })
        );
    }

    #[tokio::test]
    async fn uses_authorization_headers_without_oauth_mode_request_shaping() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        let stream = stream_anthropic(
            &anthropic_model(),
            &context(),
            Some(anthropic_options(&mock, |options| {
                options.base.headers =
                    Some(headers(&[("Authorization", Some("Bearer gateway-token"))]));
            })),
        );
        stream.result().await;

        let request = mock.take();
        assert_eq!(request.api_key(), None);
        assert_eq!(request.authorization(), Some("Bearer gateway-token"));
        request.assert_no_beta("oauth-2025-04-20");
        request.assert_system_prompt();
    }

    #[tokio::test]
    async fn threads_authcontext_anthropic_auth_token_through_request_headers() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        let models = models_with(&[("ANTHROPIC_AUTH_TOKEN", "ctx-token")]);

        models
            .stream_simple(
                &anthropic_model(),
                &raw_context(),
                Some(models_options(&mock, None)),
            )
            .result()
            .await;

        let request = mock.take();
        assert_eq!(request.api_key(), None);
        assert_eq!(request.authorization(), Some("Bearer ctx-token"));
        request.assert_no_beta("oauth-2025-04-20");
        request.assert_system_prompt();
    }

    #[tokio::test]
    async fn preserves_oauth_request_shaping_for_anthropic_oauth_token() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        let models = models_with(&[("ANTHROPIC_OAUTH_TOKEN", "sk-ant-oat-test")]);

        models
            .stream_simple(
                &anthropic_model(),
                &raw_context(),
                Some(models_options(&mock, None)),
            )
            .result()
            .await;

        let request = mock.take();
        assert_eq!(request.api_key(), None);
        assert_eq!(request.authorization(), Some("Bearer sk-ant-oat-test"));
        assert!(
            request
                .betas()
                .unwrap()
                .contains(&"oauth-2025-04-20".to_owned())
        );
    }

    #[tokio::test]
    async fn lets_explicit_request_headers_override_anthropic_auth_token() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        let models = models_with(&[("ANTHROPIC_AUTH_TOKEN", "ctx-token")]);

        models
            .stream_simple(
                &anthropic_model(),
                &raw_context(),
                Some(models_options(
                    &mock,
                    Some(headers(&[("Authorization", Some("Bearer explicit-token"))])),
                )),
            )
            .result()
            .await;

        let request = mock.take();
        assert_eq!(request.authorization(), Some("Bearer explicit-token"));
    }
}

mod anthropic_compatible_user_agents {
    use super::*;

    #[tokio::test]
    async fn uses_pi_s_user_agent_by_default_for_anthropic_messages_requests() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        stream_anthropic(
            &anthropic_model(),
            &context(),
            Some(anthropic_options(&mock, |options| {
                options.base.api_key = Some("anthropic-key".to_owned());
            })),
        )
        .result()
        .await;

        let request = mock.take();
        assert_eq!(
            request.header("user-agent"),
            Some(user_agent_without_client().as_str())
        );
    }

    #[tokio::test]
    async fn sends_the_client_token_with_requests_to_a_pi_dev_host() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        let mut model = anthropic_model();
        model.base_url = "https://radius.pi.dev".to_owned();
        stream_anthropic(
            &model,
            &context(),
            Some(anthropic_options(&mock, |options| {
                options.base.api_key = Some("anthropic-key".to_owned());
                options.base.identity = Some(ClientIdentity {
                    user_agent: Some(UserAgentMode::Short),
                    client: Some("pi-coding-agent".to_owned()),
                    ..ClientIdentity::default()
                });
            })),
        )
        .result()
        .await;

        let request = mock.take();
        assert_eq!(request.header("user-agent"), Some("pi pi-coding-agent"));
    }

    #[tokio::test]
    async fn lets_explicit_headers_override_the_default_anthropic_messages_user_agent() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        stream_anthropic(
            &kimi_coding_model(),
            &context(),
            Some(anthropic_options(&mock, |options| {
                options.base.api_key = Some("kimi-key".to_owned());
                options.base.headers = Some(headers(&[("User-Agent", Some("custom-client"))]));
            })),
        )
        .result()
        .await;

        let request = mock.take();
        assert_eq!(request.header("user-agent"), Some("custom-client"));
    }

    #[tokio::test]
    async fn preserves_explicit_anthropic_beta_header_replacement() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        stream_anthropic(
            &anthropic_model(),
            &context(),
            Some(anthropic_options(&mock, |options| {
                options.base.api_key = Some("anthropic-key".to_owned());
                options.base.headers = Some(headers(&[("anthropic-beta", Some("custom-beta"))]));
            })),
        )
        .result()
        .await;

        let request = mock.take();
        assert_eq!(request.betas(), Some(vec!["custom-beta".to_owned()]));
    }

    #[tokio::test]
    async fn preserves_explicit_anthropic_beta_header_suppression() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        stream_anthropic(
            &anthropic_model(),
            &context(),
            Some(anthropic_options(&mock, |options| {
                options.base.api_key = Some("anthropic-key".to_owned());
                options.base.headers = Some(headers(&[("anthropic-beta", None)]));
            })),
        )
        .result()
        .await;

        let request = mock.take();
        assert_eq!(request.betas(), None);
    }
}
