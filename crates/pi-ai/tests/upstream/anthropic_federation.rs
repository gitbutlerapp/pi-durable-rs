//! Port of packages/ai/test/anthropic-federation.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - There is no Anthropic SDK to mock (api/anthropic_messages.rs, deviations). A `fetch` captures the request the
//!   port sends and answers with the mock's SSE body: `constructorOpts.apiKey` is the `x-api-key` header.
//! - The SDK's token exchange for workload identity federation is not ported: a request that needs it ends with
//!   `FEDERATION_NOT_PORTED` and sends nothing (PORTING.md, "Deviations from upstream"). Where upstream reads the
//!   `config` the SDK was constructed with, these cases check that the request ended with that error before any
//!   request went out, and compare `get_anthropic_federation` for the same model, auth and environment with the
//!   expected config. `defaultHeaders.Authorization` and `createParams.betas` of a federated request have no Rust
//!   counterpart, since no request is sent.
//! - `expectedConfig`'s `workspace_id: undefined` and `service_account_id: undefined` are absent keys, which
//!   `toEqual` treats the same.
//! - The stream cases read the process environment through pi-ai, so they hold the target's environment lock
//!   (env_lock.rs).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::{
    AnthropicOptions, FEDERATION_NOT_PORTED, get_anthropic_federation, stream_anthropic,
};
use pi_ai::auth::types::{ApiKeyAuthInput, AuthContext, AuthResult, ModelAuth};
use pi_ai::models::{CreateModelsOptions, ModelsSimpleStreamOptions, create_models};
use pi_ai::providers::anthropic::anthropic_provider;
use pi_ai::types::{
    AssistantMessage, Context, FetchFunction, Model, ProviderEnv, StopReason, TranscriptContext,
};
use pi_ai::utils::transcript::normalize_context;
use pi_js::abort::AbortController;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

/// The mocked SDK's `createSseResponse()` body.
fn create_sse_response() -> String {
    [
        format!(
            "event: message_start\ndata: {}\n",
            pi_js::stringify(&json!({
                "type": "message_start",
                "message": { "id": "msg_test", "usage": { "input_tokens": 1, "output_tokens": 0 } },
            }))
        ),
        format!(
            "event: message_delta\ndata: {}\n",
            pi_js::stringify(&json!({
                "type": "message_delta",
                "delta": { "stop_reason": "end_turn" },
                "usage": { "output_tokens": 1 },
            }))
        ),
        format!(
            "event: message_stop\ndata: {}\n",
            pi_js::stringify(&json!({ "type": "message_stop" }))
        ),
    ]
    .join("\n")
}

/// `mockState`: the headers of the requests of the case.
#[derive(Clone, Default)]
struct MockState(Arc<Mutex<Vec<http::HeaderMap>>>);

impl MockState {
    fn fetch(&self) -> FetchFunction {
        let state = self.0.clone();
        Arc::new(move |request: reqwest::Request| {
            state.lock().push(request.headers().clone());
            let response: reqwest::Response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(create_sse_response())
                .unwrap()
                .into();
            async move { Ok(response) }.boxed()
        })
    }

    /// `mockState.constructorOpts === undefined`: no client sent a request.
    fn assert_no_request(&self) {
        assert!(self.0.lock().is_empty(), "a request was sent");
    }

    fn take(&self) -> http::HeaderMap {
        let mut requests = self.0.lock();
        assert_eq!(requests.len(), 1);
        requests.remove(0)
    }
}

fn federation_env() -> Vec<(&'static str, &'static str)> {
    vec![
        ("ANTHROPIC_FEDERATION_RULE_ID", "fdrl_test"),
        ("ANTHROPIC_ORGANIZATION_ID", "org-test"),
        ("ANTHROPIC_SERVICE_ACCOUNT_ID", "svac_test"),
        ("ANTHROPIC_IDENTITY_TOKEN_FILE", "/tmp/identity.jwt"),
    ]
}

fn without(
    env: Vec<(&'static str, &'static str)>,
    name: &str,
) -> Vec<(&'static str, &'static str)> {
    env.into_iter().filter(|(key, _)| *key != name).collect()
}

fn with(
    mut env: Vec<(&'static str, &'static str)>,
    name: &'static str,
    value: &'static str,
) -> Vec<(&'static str, &'static str)> {
    env.push((name, value));
    env
}

fn provider_env(env: &[(&'static str, &'static str)]) -> ProviderEnv {
    env.iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn expected_config() -> Value {
    json!({
        "organization_id": "org-test",
        "authentication": {
            "type": "oidc_federation",
            "federation_rule_id": "fdrl_test",
            "service_account_id": "svac_test",
            "identity_token": { "source": "file", "path": "/tmp/identity.jwt" },
        },
    })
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

/// An auth context whose `env` answers from a table and whose `fileExists` is always false.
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

fn auth_context(env: &[(&'static str, &'static str)]) -> Arc<Env> {
    Arc::new(Env(env.iter().copied().collect()))
}

async fn resolve_with_env(env: &[(&'static str, &'static str)]) -> Option<AuthResult> {
    let provider = anthropic_provider();
    let auth = provider.auth.api_key.as_ref().unwrap();
    (auth.resolve)(ApiKeyAuthInput {
        ctx: auth_context(env),
        credential: None,
        signal: AbortController::new().signal().clone(),
    })
    .await
    .unwrap()
}

fn federation_result(env: &[(&'static str, &'static str)]) -> AuthResult {
    AuthResult {
        auth: ModelAuth::default(),
        env: Some(provider_env(env)),
        source: Some("workload identity federation".to_owned()),
    }
}

async fn stream_with(
    model: &Model,
    mock: &MockState,
    configure: impl FnOnce(&mut AnthropicOptions),
) -> AssistantMessage {
    let mut options = AnthropicOptions::default();
    options.base.fetch = Some(mock.fetch());
    configure(&mut options);
    stream_anthropic(model, &context(), Some(options))
        .result()
        .await
}

/// The SDK would get the federation config; the port ends the request before sending it.
#[track_caller]
fn assert_federated(message: &AssistantMessage, mock: &MockState) {
    assert_eq!(message.stop_reason, StopReason::Error);
    assert_eq!(
        message.error_message.as_deref(),
        Some(FEDERATION_NOT_PORTED)
    );
    mock.assert_no_request();
}

// https://github.com/earendil-works/pi/issues/10177
mod anthropic_workload_identity_federation {
    use super::*;

    #[tokio::test]
    async fn resolves_the_federation_variables_as_provider_env_with_no_request_auth() {
        assert_eq!(
            resolve_with_env(&federation_env()).await,
            Some(federation_result(&federation_env()))
        );
    }

    #[tokio::test]
    async fn passes_anthropic_workspace_id_through_when_set() {
        let result = resolve_with_env(&with(
            federation_env(),
            "ANTHROPIC_WORKSPACE_ID",
            "wrkspc_test",
        ))
        .await;
        assert_eq!(
            result
                .and_then(|result| result.env)
                .and_then(|env| env.get("ANTHROPIC_WORKSPACE_ID").cloned())
                .as_deref(),
            Some("wrkspc_test")
        );
    }

    #[tokio::test]
    async fn is_not_configured_when_a_federation_variable_is_missing() {
        let partial = without(federation_env(), "ANTHROPIC_IDENTITY_TOKEN_FILE");
        assert_eq!(resolve_with_env(&partial).await, None);
    }

    #[tokio::test]
    async fn treats_anthropic_service_account_id_as_optional_like_the_sdk() {
        let _env = lock_env_async().await;
        let partial = without(federation_env(), "ANTHROPIC_SERVICE_ACCOUNT_ID");
        assert_eq!(
            resolve_with_env(&partial).await,
            Some(federation_result(&partial))
        );

        let mock = MockState::default();
        let message = stream_with(&anthropic_model(), &mock, |options| {
            options.base.env = Some(provider_env(&partial));
        })
        .await;
        assert_federated(&message, &mock);
        let mut expected = expected_config();
        expected["authentication"]
            .as_object_mut()
            .unwrap()
            .shift_remove("service_account_id");
        assert_eq!(
            get_anthropic_federation(
                &anthropic_model(),
                None,
                None,
                Some(&provider_env(&partial))
            ),
            Some(expected)
        );
    }

    #[tokio::test]
    async fn keeps_api_key_and_auth_token_precedence_over_federation() {
        assert_eq!(
            resolve_with_env(&with(federation_env(), "ANTHROPIC_API_KEY", "api-key")).await,
            Some(AuthResult {
                auth: ModelAuth {
                    api_key: Some("api-key".to_owned()),
                    ..ModelAuth::default()
                },
                env: None,
                source: Some("ANTHROPIC_API_KEY".to_owned()),
            })
        );
        assert_eq!(
            resolve_with_env(&with(
                federation_env(),
                "ANTHROPIC_AUTH_TOKEN",
                "auth-token"
            ))
            .await,
            Some(AuthResult {
                auth: ModelAuth {
                    headers: Some(
                        [(
                            "Authorization".to_owned(),
                            Some("Bearer auth-token".to_owned())
                        )]
                        .into_iter()
                        .collect()
                    ),
                    ..ModelAuth::default()
                },
                env: None,
                source: Some("ANTHROPIC_AUTH_TOKEN".to_owned()),
            })
        );
    }

    #[tokio::test]
    async fn hands_the_sdk_a_federation_config_instead_of_a_key() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        let message = stream_with(&anthropic_model(), &mock, |options| {
            options.base.env = Some(provider_env(&federation_env()));
        })
        .await;

        assert_federated(&message, &mock);
        assert_eq!(
            get_anthropic_federation(
                &anthropic_model(),
                None,
                None,
                Some(&provider_env(&federation_env()))
            ),
            Some(expected_config())
        );
    }

    #[tokio::test]
    async fn threads_authcontext_federation_variables_through_models() {
        let _env = lock_env_async().await;
        let models = create_models(Some(CreateModelsOptions {
            auth_context: Some(auth_context(&federation_env())),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(anthropic_provider());
        let mock = MockState::default();
        let mut options = ModelsSimpleStreamOptions::default();
        options.base.fetch = Some(mock.fetch());

        let message = models
            .stream_simple(&anthropic_model(), &raw_context(), Some(options))
            .result()
            .await;

        // Without the federation variables the request would fail with "No API key for provider: anthropic".
        assert_federated(&message, &mock);
        let resolved = models
            .get_auth("anthropic".into(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            get_anthropic_federation(&anthropic_model(), None, None, resolved.env.as_ref()),
            Some(expected_config())
        );
    }

    #[tokio::test]
    async fn lets_an_explicit_api_key_win_over_federation_env() {
        let _env = lock_env_async().await;
        let mock = MockState::default();
        let message = stream_with(&anthropic_model(), &mock, |options| {
            options.base.api_key = Some("explicit-key".to_owned());
            options.base.env = Some(provider_env(&federation_env()));
        })
        .await;

        assert_eq!(message.stop_reason, StopReason::Stop);
        let headers = mock.take();
        assert_eq!(
            headers
                .get("x-api-key")
                .and_then(|value| value.to_str().ok()),
            Some("explicit-key")
        );
        assert_eq!(
            get_anthropic_federation(
                &anthropic_model(),
                Some("explicit-key"),
                None,
                Some(&provider_env(&federation_env()))
            ),
            None
        );
    }

    #[tokio::test]
    async fn does_not_federate_other_anthropic_messages_providers() {
        let _env = lock_env_async().await;
        let mut kimi = anthropic_model();
        kimi.provider = "kimi-coding".into();
        kimi.base_url = "https://api.kimi.com/coding".to_owned();
        let mock = MockState::default();
        let message = stream_with(&kimi, &mock, |options| {
            options.base.env = Some(provider_env(&federation_env()));
        })
        .await;

        assert_eq!(message.stop_reason, StopReason::Error);
        mock.assert_no_request();
    }
}
