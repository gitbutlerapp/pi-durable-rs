//! Port of packages/ai/test/oauth-auth.test.ts at upstream 0b251093e.
//!
//! The OAuth flows of openai-chatgpt.ts, github-copilot.ts, kimi-coding.ts, openrouter.ts and xai.ts and the
//! providers of openai.ts and github-copilot.ts come in phase 7; their cases are ignored with that reason and keep
//! the assertions that need only ported code.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use pi_ai::auth::oauth::anthropic::anthropic_oauth;
use pi_ai::auth::oauth::openai_codex::openai_codex_oauth;
use pi_ai::auth::types::{ModelAuth, OAuthCredential};
use pi_ai::types::{FetchFunction, stub_global_fetch};
use pi_js::abort::{AbortController, AbortSignal};
use serde_json::{Value, json};

fn never_aborted_signal() -> AbortSignal {
    AbortController::new().signal().clone()
}

fn json_response(body: Value, status: u16) -> reqwest::Response {
    http::Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(pi_js::stringify(&body))
        .unwrap()
        .into()
}

fn date_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

fn credential(access: &str, refresh: &str, expires: f64) -> OAuthCredential {
    OAuthCredential {
        access: access.into(),
        refresh: refresh.into(),
        expires,
        ..OAuthCredential::default()
    }
}

fn api_key(key: &str) -> ModelAuth {
    ModelAuth {
        api_key: Some(key.into()),
        ..ModelAuth::default()
    }
}

mod oauthauth_adapters {
    use super::*;

    #[test]
    fn keeps_the_extension_oauth_barrel_free_of_built_in_flow_implementations() {
        // Upstream checks the module's exports; Rust's `pi_ai::oauth` exports what its `pub` items name.
        let barrel = include_str!("../../src/oauth.rs");
        let exports: Vec<&str> = barrel
            .lines()
            .filter(|line| line.trim_start().starts_with("pub "))
            .collect();
        for name in ["login_anthropic", "anthropic_oauth"] {
            assert!(
                exports.iter().all(|line| !line.contains(name)),
                "pi_ai::oauth exports {name}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-chatgpt, github-copilot, kimi-coding, xai and openrouter OAuth flows; port with an OAuth flows task; the anthropic and openai-codex rows run as _anthropic_and_openai_codex"]
    async fn identifies_only_subscription_backed_oauth_flows_as_subscriptions() {
        // Phase 7 adds openaiChatGPTOAuth, githubCopilotOAuth, kimiCodingOAuth and xaiOAuth to this list and checks
        // that openRouterOAuth.isSubscription is not true. The Anthropic and OpenAI Codex rows run in
        // identifies_only_subscription_backed_oauth_flows_as_subscriptions_anthropic_and_openai_codex.
        for oauth in [anthropic_oauth(), openai_codex_oauth()] {
            assert_eq!(oauth.is_subscription, Some(true));
        }
    }

    /// The rows of the case above whose flows are ported: the two the app signs in with.
    #[tokio::test]
    async fn identifies_only_subscription_backed_oauth_flows_as_subscriptions_anthropic_and_openai_codex()
     {
        for oauth in [anthropic_oauth(), openai_codex_oauth()] {
            assert_eq!(oauth.is_subscription, Some(true));
        }
    }

    #[tokio::test]
    async fn anthropic_toauth_derives_the_api_key_from_the_access_token() {
        let auth = anthropic_oauth()
            .to_auth(credential("token", "r", 0.0))
            .await
            .unwrap();
        assert_eq!(auth, api_key("token"));
    }

    #[tokio::test]
    #[ignore = "phase 7: providers/openai.ts and the openai-chatgpt OAuth flow; port with an OAuth flows task (auth/oauth/openai-chatgpt.ts, 309 lines); the app signs in only to anthropic and openai-codex"]
    async fn openai_exposes_chatgpt_oauth_alongside_api_key_auth() {
        // Upstream: openaiProvider().auth has apiKey, and its oauth matches { name: "OpenAI (ChatGPT subscription)",
        // isSubscription: true, loginLabel: "Sign in with ChatGPT" }.
    }

    #[tokio::test]
    async fn openai_codex_toauth_derives_the_api_key_from_the_access_token() {
        let auth = openai_codex_oauth()
            .to_auth(credential("token", "r", 0.0))
            .await
            .unwrap();
        assert_eq!(auth, api_key("token"));
    }

    #[tokio::test]
    #[ignore = "phase 7: openrouter OAuth flow; port with an OAuth flows task (auth/oauth/openrouter.ts, 169 lines); the app signs in only to anthropic and openai-codex"]
    async fn openrouter_derives_the_api_key_and_keeps_the_permanent_credential_on_refresh() {
        // Upstream: openRouterOAuth.toAuth({ access: "token", refresh: "", expires: MAX_SAFE_INTEGER }) is
        // { apiKey: "token" }, and refresh returns the same credential.
    }

    #[tokio::test]
    #[ignore = "phase 7: xai OAuth flow; port with an OAuth flows task (auth/oauth/xai.ts, 239 lines); the app signs in only to anthropic and openai-codex"]
    async fn xai_toauth_derives_the_api_key_from_the_access_token() {
        // Upstream: xaiOAuth.toAuth({ access: "token", refresh: "r", expires: 0 }) is { apiKey: "token" }.
    }

    #[tokio::test]
    #[ignore = "phase 7: github-copilot OAuth flow; port with an OAuth flows task (auth/oauth/github-copilot.ts, 510 lines); the app signs in only to anthropic and openai-codex"]
    async fn github_copilot_toauth_derives_baseurl_from_the_token_proxy_endpoint() {
        // Upstream: access "tid=abc;exp=123;proxy-ep=proxy.enterprise.example;rest" gives
        // { apiKey: access, baseUrl: "https://api.enterprise.example" }.
    }

    #[tokio::test]
    #[ignore = "phase 7: github-copilot OAuth flow; port with an OAuth flows task (auth/oauth/github-copilot.ts, 510 lines); the app signs in only to anthropic and openai-codex"]
    async fn github_copilot_toauth_falls_back_to_the_enterprise_domain_then_the_individual_endpoint()
     {
        // Upstream: enterpriseUrl "https://company.ghe.com" gives baseUrl "https://copilot-api.company.ghe.com";
        // without it, "https://api.individual.githubcopilot.com".
    }

    #[tokio::test]
    async fn anthropic_refresh_exchanges_the_refresh_token_and_returns_a_typed_credential() {
        let fetch: FetchFunction = Arc::new(|_request| {
            async {
                Ok(json_response(
                    json!({ "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600 }),
                    200,
                ))
            }
            .boxed()
        });
        let _stub = stub_global_fetch(fetch);

        let refreshed = anthropic_oauth()
            .refresh(credential("old", "old-r", 0.0), never_aborted_signal())
            .await
            .unwrap();
        // `refreshed.type` is "oauth": the flow returns an `OAuthCredential`, stored as `Credential::OAuth`.
        assert_eq!(refreshed.access, "new-access");
        assert_eq!(refreshed.refresh, "new-refresh");
        assert!(refreshed.expires > date_now());
    }

    #[tokio::test]
    #[ignore = "phase 7: github-copilot OAuth flow; port with an OAuth flows task (auth/oauth/github-copilot.ts, 510 lines); the app signs in only to anthropic and openai-codex"]
    async fn github_copilot_refresh_preserves_the_enterprise_domain() {
        // Upstream: refreshing { refresh: "gh-token", enterpriseUrl: "company.ghe.com" } against a stubbed fetch
        // returns access "new-token", keeps enterpriseUrl, and first fetches from api.company.ghe.com.
    }
}

mod oauth_through_models_getauth_lazy_load_chain {
    use pi_ai::auth::credential_store::InMemoryCredentialStore;
    use pi_ai::auth::types::{AuthOperationOptions, Credential, CredentialStore};
    use pi_ai::models::{CreateModelsOptions, create_models};
    use pi_ai::providers::anthropic::anthropic_provider;

    use super::*;

    #[tokio::test]
    async fn resolves_stored_anthropic_oauth_credentials_via_the_lazy_flow_import() {
        // The default auth context reads ANTHROPIC_API_KEY and the other variables env_api_keys sets
        // (crate::env_lock).
        let _env = crate::env_lock::lock_env_async().await;
        let credentials = InMemoryCredentialStore::new();
        credentials
            .modify(
                "anthropic",
                Box::new(|_| {
                    async {
                        Ok(Some(Credential::OAuth(OAuthCredential {
                            access: "oauth-access-token".into(),
                            refresh: "r".into(),
                            // Keep this beyond getAuth()'s refresh window.
                            expires: date_now() + 10.0 * 60_000.0,
                            ..OAuthCredential::default()
                        })))
                    }
                    .boxed()
                }),
                AuthOperationOptions::default(),
            )
            .await
            .unwrap();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(Arc::new(credentials)),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(anthropic_provider());

        let model = models.get_models(Some("anthropic")).remove(0);
        let result = models
            .get_auth(model.provider.as_str().into(), None)
            .await
            .unwrap();
        let result = result.unwrap();
        assert_eq!(result.auth.api_key.as_deref(), Some("oauth-access-token"));
        assert_eq!(result.source.as_deref(), Some("OAuth"));
    }

    #[tokio::test]
    #[ignore = "phase 7: providers/github-copilot.ts and the github-copilot OAuth flow; port with an OAuth flows task; the app signs in only to anthropic and openai-codex"]
    async fn resolves_stored_github_copilot_oauth_credentials_including_per_credential_baseurl() {
        // Upstream: a stored credential with access "tid=abc;exp=123;proxy-ep=proxy.business.githubcopilot.com;rest"
        // resolves to apiKey access and baseUrl "https://api.business.githubcopilot.com".
    }
}
