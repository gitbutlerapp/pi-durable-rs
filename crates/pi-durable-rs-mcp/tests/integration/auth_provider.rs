use std::sync::Arc;

use pi_durable_rs_mcp::auth_provider::{McpFetch, UnauthorizedContext};
use pi_durable_rs_mcp::oauth::auth_provider::McpAuthProviderOptions;
use pi_durable_rs_mcp::oauth::client_settings::ClientRegistration;
use pi_durable_rs_mcp::oauth::errors::McpOAuthError;
use pi_durable_rs_mcp::oauth::{
    McpAuthProvider, McpAuthorizationResponse, McpClientMetadataDocuments, McpOAuthClientOptions,
    McpOAuthServerStore, McpOAuthSettings, McpOAuthState, McpSignInOptions, McpSignInRedirect,
    McpSignInStart, OAuthChallenge, OAuthClientInformationFull, OAuthClientMetadata,
    complete_mcp_sign_in, create_mcp_auth_provider, start_mcp_sign_in,
};
use pi_durable_rs_mcp::transports::streamable_http::McpFetchError;
use pi_durable_rs_mcp::transports::transport::McpTransportError;
use url::Url;

use crate::authorization_server::{
    AuthorizationServer, AuthorizationServerOptions, authorize_in_browser, fetch, memory_store,
    query_param, recording_fetch, start_authorization_server,
};
use crate::helpers::close_servers;

/// `Date.now()`.
fn date_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

const ROUTE: &str = "https://app.example/mcp/callback";
const LOOPBACK: &str = "http://127.0.0.1:1/callback";

async fn start_redirect(options: &McpSignInOptions) -> McpSignInRedirect {
    match start_mcp_sign_in(options).await.unwrap() {
        McpSignInStart::Redirect(redirect) => redirect,
        McpSignInStart::Authorized => panic!("Expected the browser step"),
    }
}

async fn browse(authorization: &McpSignInRedirect) -> McpAuthorizationResponse {
    let location = authorize_in_browser(&authorization.authorization_url).await;
    McpAuthorizationResponse {
        code: query_param(&location, "code").unwrap_or_default(),
        state: query_param(&location, "state").unwrap_or_default(),
        iss: query_param(&location, "iss").filter(|iss| !iss.is_empty()),
    }
}

async fn sign_in(options: &McpSignInOptions) {
    let authorization = start_redirect(options).await;
    let response = browse(&authorization).await;
    complete_mcp_sign_in(options, &authorization, &response)
        .await
        .unwrap();
}

/// `{ serverUrl, store, redirectUrl, clientName: "app" }`.
struct Options {
    server_url: String,
    store: Arc<dyn McpOAuthServerStore>,
    redirect_url: String,
}

impl Options {
    fn new(server: &AuthorizationServer, redirect_url: &str) -> Options {
        Options {
            server_url: server.server_url.clone(),
            store: memory_store(),
            redirect_url: redirect_url.to_string(),
        }
    }

    /// `{ ...options, settings, clientMetadataDocuments }` for a sign-in.
    fn sign_in(
        &self,
        settings: McpOAuthSettings,
        documents: Option<McpClientMetadataDocuments>,
    ) -> McpSignInOptions {
        McpSignInOptions {
            client: McpOAuthClientOptions {
                server_url: self.server_url.clone(),
                store: self.store.clone(),
                settings,
                client_name: "app".to_string(),
                client_metadata_documents: documents,
            },
            redirect_url: self.redirect_url.clone(),
            challenge: None,
            signal: None,
            fetch: None,
        }
    }

    /// `createMcpAuthProvider({ ...options, clientMetadataDocuments, settings: () => settings, onChallenge: () => {} })`.
    fn provider(
        &self,
        settings: McpOAuthSettings,
        documents: Option<McpClientMetadataDocuments>,
    ) -> McpAuthProvider {
        create_mcp_auth_provider(self.provider_options(settings, documents))
    }

    fn provider_options(
        &self,
        settings: McpOAuthSettings,
        documents: Option<McpClientMetadataDocuments>,
    ) -> McpAuthProviderOptions {
        McpAuthProviderOptions {
            server_url: self.server_url.clone(),
            store: self.store.clone(),
            client_name: "app".to_string(),
            client_metadata_documents: documents,
            settings: Arc::new(move || Ok(settings.clone())),
            on_challenge: Arc::new(|_| {}),
            redirect_url: Some(self.redirect_url.clone()),
            fetch: None,
        }
    }
}

/// What a connection's request reports after its token was rejected.
fn unauthorized(server: &AuthorizationServer, token: &str) -> UnauthorizedContext {
    unauthorized_with(server, token, fetch())
}

fn unauthorized_with(
    server: &AuthorizationServer,
    token: &str,
    fetch: McpFetch,
) -> UnauthorizedContext {
    UnauthorizedContext {
        response: reqwest::Response::from(
            http::Response::builder()
                .status(401)
                .body(String::new())
                .unwrap(),
        ),
        server_url: Url::parse(&server.server_url).unwrap(),
        fetch,
        token: Some(token.to_string()),
    }
}

/// `rejects.toBeInstanceOf(McpOAuthAuthorizationRequiredError)`.
fn assert_authorization_required(result: Result<(), McpTransportError>) {
    let error = result.expect_err("expected McpOAuthAuthorizationRequiredError");
    assert!(
        matches!(
            McpOAuthError::in_transport_error(&error),
            Some(McpOAuthError::AuthorizationRequired(_))
        ),
        "{error:?}"
    );
}

fn step_up_challenge() -> OAuthChallenge {
    OAuthChallenge {
        error: Some("insufficient_scope".to_string()),
        scope: Some("more".to_string()),
        ..OAuthChallenge::default()
    }
}

mod createmcpauthprovider {
    use super::*;

    #[tokio::test]
    async fn refreshes_a_rejected_token() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = Options::new(&server, ROUTE);
        sign_in(&options.sign_in(McpOAuthSettings::default(), None)).await;
        let provider = options.provider(McpOAuthSettings::default(), None);

        provider
            .on_unauthorized(unauthorized(&server, "access-1"))
            .await
            .unwrap();
        assert_eq!(provider.token().await.unwrap().as_deref(), Some("access-2"));
        assert_eq!(
            server.token_requests()[1].get("client_id"),
            Some("client-1")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn refreshes_a_token_about_to_expire_through_its_fetch() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = Options::new(&server, ROUTE);
        sign_in(&options.sign_in(McpOAuthSettings::default(), None)).await;
        let state = options
            .store
            .load()
            .await
            .unwrap()
            .expect("Expected a stored sign-in");
        options
            .store
            .save(McpOAuthState {
                tokens_expire_at: Some(date_now()),
                ..state
            })
            .await
            .unwrap();
        let (own_fetch, requested) = recording_fetch();
        let provider = create_mcp_auth_provider(McpAuthProviderOptions {
            fetch: Some(own_fetch),
            ..options.provider_options(McpOAuthSettings::default(), None)
        });

        assert_eq!(provider.token().await.unwrap().as_deref(), Some("access-2"));
        assert_eq!(
            server.token_requests()[1].get("grant_type"),
            Some("refresh_token")
        );
        assert!(!requested.lock().is_empty());
        close_servers().await;
    }

    #[tokio::test]
    async fn leaves_a_pending_sign_in_usable_when_the_refresh_fails() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = Options::new(&server, ROUTE);
        sign_in(&options.sign_in(McpOAuthSettings::default(), None)).await;
        // A step-up keeps the tokens while the user is in the browser.
        let step_up = McpSignInOptions {
            challenge: Some(step_up_challenge()),
            ..options.sign_in(McpOAuthSettings::default(), None)
        };
        let authorization = start_redirect(&step_up).await;
        let pending = options.store.load().await.unwrap();

        server.revoke_refresh_tokens();
        let provider = options.provider(McpOAuthSettings::default(), None);
        assert_authorization_required(
            provider
                .on_unauthorized(unauthorized(&server, "access-1"))
                .await,
        );

        let state = options.store.load().await.unwrap();
        assert_eq!(
            state.as_ref().and_then(|state| state.oauth_state.clone()),
            pending.as_ref().and_then(|state| state.oauth_state.clone())
        );
        assert_eq!(
            state.as_ref().and_then(|state| state.code_verifier.clone()),
            pending
                .as_ref()
                .and_then(|state| state.code_verifier.clone())
        );
        assert_eq!(server.registrations().len(), 1);
        let response = browse(&authorization).await;
        complete_mcp_sign_in(&step_up, &authorization, &response)
            .await
            .unwrap();
        assert_eq!(
            options
                .store
                .load()
                .await
                .unwrap()
                .and_then(|state| state.tokens)
                .map(|tokens| tokens.access_token)
                .as_deref(),
            Some("access-2")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn does_not_register_a_client_to_refresh() {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        let options = Options::new(&server, LOOPBACK);
        let client_metadata_documents = McpClientMetadataDocuments {
            base_url: "https://app.example/oauth".to_string(),
            lists_redirect_url: Arc::new(|_| true),
        };
        sign_in(&options.sign_in(McpOAuthSettings::default(), Some(client_metadata_documents)))
            .await;
        assert!(
            options
                .store
                .load()
                .await
                .unwrap()
                .and_then(|state| state.client_information)
                .is_none()
        );

        // Without the documents, the tokens have no client to refresh them with.
        let provider = options.provider(McpOAuthSettings::default(), None);
        assert_authorization_required(
            provider
                .on_unauthorized(unauthorized(&server, "access-1"))
                .await,
        );
        assert!(server.registrations().is_empty());
        assert_eq!(server.authorizations().len(), 1);
        close_servers().await;
    }

    /// `it.each(["auto", "cimd"])("refreshes the tokens of a document that lists only the redirect URI passed (%s)")`.
    async fn refreshes_the_tokens_of_a_document_that_lists_only_the_redirect_uri_passed(
        client_registration: ClientRegistration,
    ) {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        let options = Options::new(&server, ROUTE);
        let client_metadata_documents = McpClientMetadataDocuments {
            base_url: "https://app.example/oauth".to_string(),
            lists_redirect_url: Arc::new(|redirect_url| redirect_url == ROUTE),
        };
        let settings = McpOAuthSettings {
            client_registration: Some(client_registration),
            ..McpOAuthSettings::default()
        };
        sign_in(&options.sign_in(settings.clone(), Some(client_metadata_documents.clone()))).await;
        assert!(
            options
                .store
                .load()
                .await
                .unwrap()
                .and_then(|state| state.client_information)
                .is_none()
        );

        let provider = options.provider(settings, Some(client_metadata_documents));
        provider
            .on_unauthorized(unauthorized(&server, "access-1"))
            .await
            .unwrap();
        assert_eq!(provider.token().await.unwrap().as_deref(), Some("access-2"));
        assert_eq!(
            server.token_requests()[1].get("client_id"),
            Some("https://app.example/oauth/client.json")
        );
        assert_eq!(server.authorizations().len(), 1);
        close_servers().await;
    }

    #[tokio::test]
    async fn refreshes_the_tokens_of_a_document_that_lists_only_the_redirect_uri_passed_auto() {
        refreshes_the_tokens_of_a_document_that_lists_only_the_redirect_uri_passed(
            ClientRegistration::Auto,
        )
        .await;
    }

    #[tokio::test]
    async fn refreshes_the_tokens_of_a_document_that_lists_only_the_redirect_uri_passed_cimd() {
        refreshes_the_tokens_of_a_document_that_lists_only_the_redirect_uri_passed(
            ClientRegistration::Cimd,
        )
        .await;
    }

    /// Signed in, with a step-up sign-in waiting for the browser, which keeps the tokens meanwhile.
    struct PendingSignIn {
        server: AuthorizationServer,
        store: Arc<dyn McpOAuthServerStore>,
        pending: Option<pi_durable_rs_mcp::oauth::McpOAuthState>,
        provider: McpAuthProvider,
    }

    async fn pending_sign_in() -> PendingSignIn {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = Options::new(&server, ROUTE);
        sign_in(&options.sign_in(McpOAuthSettings::default(), None)).await;
        let step_up = McpSignInOptions {
            challenge: Some(step_up_challenge()),
            ..options.sign_in(McpOAuthSettings::default(), None)
        };
        let _authorization = start_redirect(&step_up).await;
        let pending = options.store.load().await.unwrap();
        let provider = options.provider(McpOAuthSettings::default(), None);
        PendingSignIn {
            server,
            store: options.store.clone(),
            pending,
            provider,
        }
    }

    #[tokio::test]
    async fn drops_a_rejected_client_and_its_tokens_but_keeps_the_pending_sign_in() {
        let PendingSignIn {
            server,
            store,
            pending,
            provider,
        } = pending_sign_in().await;
        server.fail_next_refresh("invalid_client", None);
        assert_authorization_required(
            provider
                .on_unauthorized(unauthorized(&server, "access-1"))
                .await,
        );
        let state = store.load().await.unwrap().unwrap();
        let pending = pending.unwrap();
        assert_eq!(state.oauth_state, pending.oauth_state);
        assert_eq!(state.code_verifier, pending.code_verifier);
        assert!(state.client_information.is_none());
        assert!(state.tokens.is_none());
        assert_eq!(server.registrations().len(), 1);
        close_servers().await;
    }

    #[tokio::test]
    async fn keeps_a_client_stored_while_the_rejected_refresh_ran() {
        let PendingSignIn {
            server,
            store,
            provider,
            ..
        } = pending_sign_in().await;
        // Another sign-in completes with a new client while the server rejects the old one.
        let saving = store.clone();
        server.fail_next_refresh(
            "invalid_client",
            Some(Box::new(move || {
                Box::pin(async move {
                    if let Some(state) = saving.load().await.unwrap() {
                        let client = OAuthClientInformationFull {
                            information: pi_durable_rs_mcp::oauth::OAuthClientInformation::new(
                                "client-new",
                            ),
                            metadata: OAuthClientMetadata {
                                redirect_uris: Some(vec![ROUTE.to_string()]),
                                ..OAuthClientMetadata::default()
                            },
                            ..OAuthClientInformationFull::default()
                        };
                        saving
                            .save(pi_durable_rs_mcp::oauth::McpOAuthState {
                                client_information: Some(client.into()),
                                ..state
                            })
                            .await
                            .unwrap();
                    }
                })
            })),
        );
        provider
            .on_unauthorized(unauthorized(&server, "access-1"))
            .await
            .unwrap();
        assert_eq!(
            store
                .load()
                .await
                .unwrap()
                .and_then(|state| state.client_information)
                .map(|client| client.client_id().to_string())
                .as_deref(),
            Some("client-new")
        );
        assert_eq!(
            server
                .token_requests()
                .last()
                .and_then(|params| params.get("client_id").map(str::to_string))
                .as_deref(),
            Some("client-new")
        );
        assert_eq!(provider.token().await.unwrap().as_deref(), Some("access-2"));
        close_servers().await;
    }

    #[tokio::test]
    async fn keeps_the_tokens_and_the_pending_sign_in_after_a_server_error() {
        let PendingSignIn {
            server,
            store,
            pending,
            provider,
        } = pending_sign_in().await;
        server.fail_next_refresh("server_error", None);
        assert_authorization_required(
            provider
                .on_unauthorized(unauthorized(&server, "access-1"))
                .await,
        );
        let state = store.load().await.unwrap().unwrap();
        let pending = pending.unwrap();
        assert_eq!(state.oauth_state, pending.oauth_state);
        assert_eq!(state.code_verifier, pending.code_verifier);
        assert_eq!(
            state.tokens.map(|tokens| tokens.access_token).as_deref(),
            Some("access-1")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn keeps_the_tokens_and_the_pending_sign_in_after_a_network_error() {
        let PendingSignIn {
            server,
            store,
            pending,
            provider,
        } = pending_sign_in().await;
        let online = fetch();
        let offline: McpFetch = Arc::new(move |request: reqwest::Request| {
            if request.url().as_str().ends_with("/token") {
                return Box::pin(async {
                    Err(Box::new(McpFetchError::new("fetch failed", None))
                        as Box<dyn std::error::Error + Send + Sync>)
                });
            }
            online(request)
        });
        assert_authorization_required(
            provider
                .on_unauthorized(unauthorized_with(&server, "access-1", offline))
                .await,
        );
        let state = store.load().await.unwrap().unwrap();
        let pending = pending.unwrap();
        assert_eq!(state.oauth_state, pending.oauth_state);
        assert_eq!(state.code_verifier, pending.code_verifier);
        assert_eq!(
            state.tokens.map(|tokens| tokens.access_token).as_deref(),
            Some("access-1")
        );
        close_servers().await;
    }
}
