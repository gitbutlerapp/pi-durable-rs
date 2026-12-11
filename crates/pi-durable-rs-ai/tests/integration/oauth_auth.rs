use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use pi_durable_rs_ai::auth::oauth::anthropic::anthropic_oauth;
use pi_durable_rs_ai::auth::oauth::openai_codex::openai_codex_oauth;
use pi_durable_rs_ai::auth::types::{ModelAuth, OAuthCredential};
use pi_durable_rs_ai::types::{FetchFunction, stub_global_fetch};
use pi_durable_rs_js::abort::{AbortController, AbortSignal};
use serde_json::{Value, json};

fn never_aborted_signal() -> AbortSignal {
    AbortController::new().signal().clone()
}

fn json_response(body: Value, status: u16) -> reqwest::Response {
    http::Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(pi_durable_rs_js::stringify(&body))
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

    /// The two OAuth flows the app signs in with.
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
    async fn openai_codex_toauth_derives_the_api_key_from_the_access_token() {
        let auth = openai_codex_oauth()
            .to_auth(credential("token", "r", 0.0))
            .await
            .unwrap();
        assert_eq!(auth, api_key("token"));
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
}

mod oauth_through_models_getauth_lazy_load_chain {
    use pi_durable_rs_ai::auth::credential_store::InMemoryCredentialStore;
    use pi_durable_rs_ai::auth::types::{AuthOperationOptions, Credential, CredentialStore};
    use pi_durable_rs_ai::models::{CreateModelsOptions, create_models};
    use pi_durable_rs_ai::providers::anthropic::anthropic_provider;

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
        models.set_provider(anthropic_provider(None));

        let model = models.get_models(Some("anthropic")).remove(0);
        let result = models
            .get_auth(model.provider.as_str().into(), None)
            .await
            .unwrap();
        let result = result.unwrap();
        assert_eq!(result.auth.api_key.as_deref(), Some("oauth-access-token"));
        assert_eq!(result.source.as_deref(), Some("OAuth"));
    }
}
