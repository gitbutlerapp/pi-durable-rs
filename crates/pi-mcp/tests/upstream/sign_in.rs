//! Port of packages/mcp/test/sign-in.test.ts at upstream 0b251093e.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use pi_js::{AbortController, AbortSignal};
use pi_mcp::oauth::client_settings::ClientRegistration;
use pi_mcp::oauth::errors::McpOAuthError;
use pi_mcp::oauth::{
    McpAuthorizationResponse, McpClientMetadataDocuments, McpOAuthClientOptions,
    McpOAuthServerStore, McpOAuthSettings, McpRefreshLockBusyError, McpSignInOptions,
    McpSignInRedirect, McpSignInStart, OAuthChallenge, complete_mcp_sign_in, start_mcp_sign_in,
};
use sha2::{Digest, Sha256};
use url::Url;

use crate::authorization_server::{
    AuthorizationServer, AuthorizationServerOptions, RecordedSave, authorize_in_browser,
    memory_store, query_param, recording_store, start_authorization_server,
};
use crate::helpers::close_servers;

/// Callback routes of the application on two origins, like p2 through a relay and on its public URL.
const ROUTE: &str = "https://app.example/mcp/callback";
const OTHER_ROUTE: &str = "https://relay.example/mcp/callback";
/// A loopback redirect URI; tests read the redirect from the authorization server instead of following it.
const LOOPBACK: &str = "http://127.0.0.1:1/callback";

/// Documents that list `/callback` on 127.0.0.1, like pi's on pi.dev.
fn documents() -> McpClientMetadataDocuments {
    McpClientMetadataDocuments {
        base_url: "https://app.example/oauth".to_string(),
        lists_redirect_url: Arc::new(|redirect_url| {
            let url = Url::parse(redirect_url).unwrap();
            url.host_str() == Some("127.0.0.1") && url.path() == "/callback"
        }),
    }
}

/// `signInOptions(server, {}, settings)`.
fn sign_in_options(server: &AuthorizationServer, settings: McpOAuthSettings) -> McpSignInOptions {
    McpSignInOptions {
        client: McpOAuthClientOptions {
            server_url: server.server_url.clone(),
            store: memory_store(),
            settings,
            client_name: "app".to_string(),
            client_metadata_documents: None,
        },
        redirect_url: ROUTE.to_string(),
        challenge: None,
        signal: None,
    }
}

/// `signInOptions(server, { store })`.
fn with_store(
    server: &AuthorizationServer,
    store: Arc<dyn McpOAuthServerStore>,
) -> McpSignInOptions {
    let mut options = sign_in_options(server, McpOAuthSettings::default());
    options.client.store = store;
    options
}

/// `{ ...options, redirectUrl }`.
fn with_redirect(options: &McpSignInOptions, redirect_url: &str) -> McpSignInOptions {
    McpSignInOptions {
        redirect_url: redirect_url.to_string(),
        ..options.clone()
    }
}

/// `{ ...options, settings }`.
fn with_settings(options: &McpSignInOptions, settings: McpOAuthSettings) -> McpSignInOptions {
    let mut options = options.clone();
    options.client.settings = settings;
    options
}

/// `{ ...options, signal }`.
fn with_signal(options: &McpSignInOptions, signal: &AbortSignal) -> McpSignInOptions {
    McpSignInOptions {
        signal: Some(signal.clone()),
        ..options.clone()
    }
}

fn registration(registration: ClientRegistration) -> McpOAuthSettings {
    McpOAuthSettings {
        client_registration: Some(registration),
        ..McpOAuthSettings::default()
    }
}

async fn start_redirect(options: &McpSignInOptions) -> McpSignInRedirect {
    match start_mcp_sign_in(options).await.unwrap() {
        McpSignInStart::Redirect(redirect) => redirect,
        McpSignInStart::Authorized => panic!("Expected the browser step"),
    }
}

/// The response a callback route reads from the query of the redirect.
fn route_response(location: &str) -> McpAuthorizationResponse {
    McpAuthorizationResponse {
        code: query_param(location, "code").unwrap_or_default(),
        state: query_param(location, "state").unwrap_or_default(),
        iss: query_param(location, "iss").filter(|iss| !iss.is_empty()),
    }
}

/// Start, follow the browser step, and complete.
async fn sign_in(options: &McpSignInOptions) -> McpSignInRedirect {
    let authorization = start_redirect(options).await;
    let response = route_response(&authorize_in_browser(&authorization.authorization_url).await);
    complete_mcp_sign_in(options, &authorization, &response)
        .await
        .unwrap();
    authorization
}

fn grant_types(server: &AuthorizationServer) -> Vec<String> {
    server
        .token_requests()
        .iter()
        .map(|request| request.get("grant_type").unwrap_or("").to_string())
        .collect()
}

async fn stored_access_token(options: &McpSignInOptions) -> Option<String> {
    options
        .client
        .store
        .load()
        .await
        .unwrap()
        .and_then(|state| state.tokens)
        .map(|tokens| tokens.access_token)
}

async fn stored_client_id(options: &McpSignInOptions) -> Option<String> {
    options
        .client
        .store
        .load()
        .await
        .unwrap()
        .and_then(|state| state.client_information)
        .map(|client| client.client_id().to_string())
}

/// `createHash("sha256").update(serverUrl).digest().subarray(0, 9).toString("base64url")`.
fn server_id(server_url: &str) -> String {
    URL_SAFE_NO_PAD.encode(&Sha256::digest(server_url.as_bytes())[..9])
}

/// Aborts `controller` after `ms` milliseconds, like `setTimeout(() => controller.abort(), ms)`.
fn abort_after(controller: &Arc<AbortController>, ms: u64) {
    let controller = controller.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        controller.abort(None);
    });
}

fn is_cancelled(error: &McpOAuthError) -> bool {
    matches!(error, McpOAuthError::SignInCancelled(_))
}

mod start_and_complete {
    use super::*;

    #[tokio::test]
    async fn completes_in_a_second_call_with_the_same_store_and_a_persisted_redirect() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(
            &server,
            McpOAuthSettings {
                scope: Some("issues:read".to_string()),
                ..McpOAuthSettings::default()
            },
        );

        let started = start_redirect(&options).await;
        // Plain data: the application may store it and read it back in another request.
        let text = pi_js::stringify(&serde_json::to_value(&started).unwrap());
        let authorization: McpSignInRedirect = serde_json::from_str(&text).unwrap();
        assert_eq!(authorization, started);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&text).unwrap()["kind"],
            "redirect"
        );
        assert_eq!(authorization.redirect_url, ROUTE);
        assert_eq!(authorization.scope.as_deref(), Some("issues:read"));
        assert_eq!(
            query_param(&authorization.authorization_url, "state").as_deref(),
            Some(authorization.state.as_str())
        );
        let registrations = server.registrations();
        assert_eq!(registrations.len(), 1);
        assert_eq!(registrations[0]["client_name"], "app");
        assert_eq!(
            registrations[0]["redirect_uris"],
            serde_json::json!([ROUTE])
        );
        assert_eq!(registrations[0]["application_type"], "web");

        let response =
            route_response(&authorize_in_browser(&authorization.authorization_url).await);
        complete_mcp_sign_in(&options, &authorization, &response)
            .await
            .unwrap();

        let tokens = options
            .client
            .store
            .load()
            .await
            .unwrap()
            .and_then(|state| state.tokens)
            .unwrap();
        assert_eq!(tokens.access_token, "access-1");
        assert_eq!(tokens.scope.as_deref(), Some("issues:read"));
        assert_eq!(server.token_requests()[0].get("redirect_uri"), Some(ROUTE));
        assert_eq!(
            server.token_requests()[0].get("client_id"),
            Some("client-1")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn refreshes_the_stored_tokens_instead_of_redirecting() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(&server, McpOAuthSettings::default());
        sign_in(&options).await;

        assert_eq!(
            start_mcp_sign_in(&options).await.unwrap(),
            McpSignInStart::Authorized
        );
        assert_eq!(server.authorizations().len(), 1);
        assert_eq!(
            server.token_requests()[1].get("grant_type"),
            Some("refresh_token")
        );
        assert_eq!(
            stored_access_token(&options).await.as_deref(),
            Some("access-2")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn refreshes_under_the_store_s_refresh_lock() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let recording = recording_store(None);
        let options = with_store(&server, recording.clone());
        sign_in(&options).await;

        assert_eq!(
            start_mcp_sign_in(&options).await.unwrap(),
            McpSignInStart::Authorized
        );
        let saves: Vec<RecordedSave> = recording
            .saves()
            .into_iter()
            .filter(|save| save.access_token.as_deref() == Some("access-2"))
            .collect();
        assert_eq!(
            saves,
            vec![RecordedSave {
                locked: true,
                access_token: Some("access-2".to_string()),
            }]
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn goes_to_the_browser_step_when_another_process_holds_the_refresh_lock_for_too_long() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = with_store(
            &server,
            recording_store(Some(McpRefreshLockBusyError.into())),
        );
        sign_in(&options).await;

        assert!(matches!(
            start_mcp_sign_in(&options).await.unwrap(),
            McpSignInStart::Redirect(_)
        ));
        assert_eq!(grant_types(&server), vec!["authorization_code"]);
        close_servers().await;
    }

    #[tokio::test]
    async fn fails_when_the_refresh_lock_fails_for_another_reason() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let lock_error = McpOAuthError::message("EACCES: permission denied");
        let options = with_store(&server, recording_store(Some(lock_error.clone())));

        let error = start_mcp_sign_in(&options).await.unwrap_err();
        assert!(matches!(&error, McpOAuthError::Message(_)));
        assert_eq!(error.to_string(), lock_error.to_string());
        assert!(server.registrations().is_empty());
        assert!(server.authorizations().is_empty());
        close_servers().await;
    }

    #[tokio::test]
    async fn refuses_to_complete_with_another_redirect_uri_than_the_authorization_request() {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            ..AuthorizationServerOptions::default()
        })
        .await;
        let mut options = with_redirect(
            &sign_in_options(&server, McpOAuthSettings::default()),
            LOOPBACK,
        );
        options.client.client_metadata_documents = Some(documents());
        let authorization = start_redirect(&options).await;
        let response =
            route_response(&authorize_in_browser(&authorization.authorization_url).await);
        // Another loopback port than the one passed to start: the server-specific variant differs too.
        let wrong = with_redirect(&options, "http://127.0.0.1:2/callback");
        let error = complete_mcp_sign_in(&wrong, &authorization, &response)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains(&format!(
                "but the authorization request used {}",
                authorization.redirect_url
            )),
            "{error}"
        );
        assert!(server.token_requests().is_empty());
        close_servers().await;
    }

    #[tokio::test]
    async fn gives_every_sign_in_a_fresh_state_and_refuses_to_complete_a_superseded_one() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(&server, McpOAuthSettings::default());
        let first = start_redirect(&options).await;
        let first_response = route_response(&authorize_in_browser(&first.authorization_url).await);
        let second = start_redirect(&options).await;
        assert_ne!(second.state, first.state);

        let error = complete_mcp_sign_in(&options, &first, &first_response)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Another sign-in to this MCP server started since"),
            "{error}"
        );
        assert!(server.token_requests().is_empty());
        close_servers().await;
    }

    #[tokio::test]
    async fn refuses_a_response_with_another_state() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(&server, McpOAuthSettings::default());
        let authorization = start_redirect(&options).await;
        let response =
            route_response(&authorize_in_browser(&authorization.authorization_url).await);
        let error = complete_mcp_sign_in(
            &options,
            &authorization,
            &McpAuthorizationResponse {
                state: "other".to_string(),
                ..response
            },
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("belongs to a different sign-in"),
            "{error}"
        );
        assert!(server.token_requests().is_empty());
        close_servers().await;
    }
}

mod stored_client {
    use super::*;

    #[tokio::test]
    async fn refreshes_with_the_stored_client_from_another_redirect_uri() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(&server, McpOAuthSettings::default());
        sign_in(&options).await;

        assert_eq!(
            start_mcp_sign_in(&with_redirect(&options, OTHER_ROUTE))
                .await
                .unwrap(),
            McpSignInStart::Authorized
        );
        assert_eq!(server.registrations().len(), 1);
        assert_eq!(
            server.token_requests()[1].get("client_id"),
            Some("client-1")
        );
        assert_eq!(
            stored_client_id(&options).await.as_deref(),
            Some("client-1")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn keeps_the_client_for_a_browser_step_on_its_redirect_uri() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(&server, McpOAuthSettings::default());
        sign_in(&options).await;
        server.revoke_refresh_tokens();

        let authorization = start_redirect(&options).await;
        assert_eq!(
            query_param(&authorization.authorization_url, "client_id").as_deref(),
            Some("client-1")
        );
        assert_eq!(server.registrations().len(), 1);
        close_servers().await;
    }

    #[tokio::test]
    async fn drops_the_client_and_its_tokens_for_a_browser_step_on_another_redirect_uri() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(&server, McpOAuthSettings::default());
        sign_in(&options).await;
        server.revoke_refresh_tokens();

        let authorization = start_redirect(&with_redirect(&options, OTHER_ROUTE)).await;
        assert_eq!(
            query_param(&authorization.authorization_url, "client_id").as_deref(),
            Some("client-2")
        );
        assert_eq!(
            server.registrations()[1]["redirect_uris"],
            serde_json::json!([OTHER_ROUTE])
        );
        let state = options.client.store.load().await.unwrap().unwrap();
        assert_eq!(
            state
                .client_information
                .as_ref()
                .map(|client| client.client_id()),
            Some("client-2")
        );
        assert_eq!(state.tokens, None);
        close_servers().await;
    }

    #[tokio::test]
    async fn does_not_refresh_with_a_registered_client_that_cimd_replaces() {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        let mut options = with_redirect(
            &sign_in_options(&server, McpOAuthSettings::default()),
            LOOPBACK,
        );
        options.client.client_metadata_documents = Some(documents());
        sign_in(&with_settings(
            &options,
            registration(ClientRegistration::Dcr),
        ))
        .await;
        assert_eq!(
            stored_client_id(&options).await.as_deref(),
            Some("client-1")
        );

        let authorization = start_redirect(&with_settings(
            &options,
            registration(ClientRegistration::Cimd),
        ))
        .await;
        assert_eq!(
            query_param(&authorization.authorization_url, "client_id").as_deref(),
            Some("https://app.example/oauth/client.json")
        );
        assert_eq!(grant_types(&server), vec!["authorization_code"]);
        let state = options.client.store.load().await.unwrap().unwrap();
        assert_eq!(state.client_information, None);
        assert_eq!(state.tokens, None);
        close_servers().await;
    }

    #[tokio::test]
    async fn asks_for_the_granted_scope_plus_the_challenged_one_on_a_step_up_without_refreshing() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = McpSignInOptions {
            challenge: Some(OAuthChallenge {
                scope: Some("issues:read".to_string()),
                ..OAuthChallenge::default()
            }),
            ..sign_in_options(&server, McpOAuthSettings::default())
        };
        sign_in(&options).await;
        let scope = |state: Option<pi_mcp::oauth::McpOAuthState>| {
            state
                .and_then(|state| state.tokens)
                .and_then(|tokens| tokens.scope)
        };
        assert_eq!(
            scope(options.client.store.load().await.unwrap()).as_deref(),
            Some("issues:read")
        );

        // The challenge lists only the missing scope; requesting just that would lose issues:read.
        let step_up = McpSignInOptions {
            challenge: Some(OAuthChallenge {
                error: Some("insufficient_scope".to_string()),
                scope: Some("issues:write".to_string()),
                ..OAuthChallenge::default()
            }),
            ..options.clone()
        };
        let authorization = sign_in(&step_up).await;
        assert_eq!(
            authorization.scope.as_deref(),
            Some("issues:read issues:write")
        );
        assert_eq!(
            grant_types(&server),
            vec!["authorization_code", "authorization_code"]
        );
        assert_eq!(
            scope(options.client.store.load().await.unwrap()).as_deref(),
            Some("issues:read issues:write")
        );
        close_servers().await;
    }
}

mod client_metadata_documents {
    use super::*;

    fn loopback(server: &AuthorizationServer, settings: McpOAuthSettings) -> McpSignInOptions {
        let mut options = with_redirect(&sign_in_options(server, settings), LOOPBACK);
        options.client.client_metadata_documents = Some(documents());
        options
    }

    #[tokio::test]
    async fn uses_a_document_when_the_server_supports_them_and_the_documents_list_the_redirect_uri()
    {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        let options = loopback(&server, McpOAuthSettings::default());
        let authorization = sign_in(&options).await;
        assert_eq!(
            query_param(&authorization.authorization_url, "client_id").as_deref(),
            Some("https://app.example/oauth/client.json")
        );
        assert_eq!(authorization.redirect_url, LOOPBACK);
        assert!(server.registrations().is_empty());
        assert_eq!(
            server.token_requests()[0].get("client_id"),
            Some("https://app.example/oauth/client.json")
        );
        assert_eq!(stored_client_id(&options).await, None);
        close_servers().await;
    }

    #[tokio::test]
    async fn uses_a_document_and_redirect_uri_specific_to_the_mcp_server_without_the_iss_parameter()
    {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            ..AuthorizationServerOptions::default()
        })
        .await;
        let authorization = sign_in(&loopback(&server, McpOAuthSettings::default())).await;
        let id = server_id(&server.server_url);
        assert_eq!(
            query_param(&authorization.authorization_url, "client_id"),
            Some(format!("https://app.example/oauth/{id}/client.json"))
        );
        assert_eq!(authorization.redirect_url, format!("{LOOPBACK}/{id}"));
        assert_eq!(
            server.token_requests()[0].get("redirect_uri"),
            Some(format!("{LOOPBACK}/{id}").as_str())
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn appends_the_server_specific_path_without_doubling_a_trailing_slash() {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            ..AuthorizationServerOptions::default()
        })
        .await;
        let mut options = with_redirect(
            &loopback(&server, McpOAuthSettings::default()),
            &format!("{LOOPBACK}/"),
        );
        options.client.client_metadata_documents = Some(McpClientMetadataDocuments {
            lists_redirect_url: Arc::new(|_| true),
            ..documents()
        });
        let authorization = start_redirect(&options).await;
        let id = server_id(&server.server_url);
        assert_eq!(authorization.redirect_url, format!("{LOOPBACK}/{id}"));
        close_servers().await;
    }

    #[tokio::test]
    async fn registers_dynamically_when_the_server_does_not_support_documents() {
        let server = start_authorization_server(AuthorizationServerOptions {
            iss_parameter: true,
            ..AuthorizationServerOptions::default()
        })
        .await;
        sign_in(&loopback(&server, McpOAuthSettings::default())).await;
        assert_eq!(server.registrations().len(), 1);
        assert_eq!(
            server.authorizations()[0].get("client_id"),
            Some("client-1")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn registers_dynamically_when_the_documents_do_not_list_the_redirect_uri() {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        sign_in(&with_redirect(
            &loopback(&server, McpOAuthSettings::default()),
            ROUTE,
        ))
        .await;
        assert_eq!(server.registrations().len(), 1);
        close_servers().await;
    }

    #[tokio::test]
    async fn registers_dynamically_without_documents_or_with_a_client_name() {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        let mut without_documents = loopback(&server, McpOAuthSettings::default());
        without_documents.client.client_metadata_documents = None;
        sign_in(&without_documents).await;
        sign_in(&loopback(
            &server,
            McpOAuthSettings {
                client_name: Some("Other".to_string()),
                ..McpOAuthSettings::default()
            },
        ))
        .await;
        let registrations = server.registrations();
        assert_eq!(registrations.len(), 2);
        assert_eq!(registrations[0]["client_name"], "app");
        assert_eq!(registrations[1]["client_name"], "Other");
        close_servers().await;
    }

    /// Documents that list only the application's https callback route.
    fn route_documents() -> McpClientMetadataDocuments {
        McpClientMetadataDocuments {
            base_url: "https://app.example/oauth".to_string(),
            lists_redirect_url: Arc::new(|redirect_url| redirect_url == ROUTE),
        }
    }

    /// `it.each(["auto", "cimd"])("refreshes the tokens of a document that lists only an https route (%s)")`.
    async fn refreshes_the_tokens_of_a_document_that_lists_only_an_https_route(
        client_registration: ClientRegistration,
    ) {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        let mut options = sign_in_options(&server, registration(client_registration));
        options.client.client_metadata_documents = Some(route_documents());
        let authorization = sign_in(&options).await;
        assert_eq!(
            query_param(&authorization.authorization_url, "client_id").as_deref(),
            Some("https://app.example/oauth/client.json")
        );
        assert_eq!(stored_client_id(&options).await, None);

        assert_eq!(
            start_mcp_sign_in(&options).await.unwrap(),
            McpSignInStart::Authorized
        );
        assert_eq!(server.authorizations().len(), 1);
        assert_eq!(
            server.token_requests()[1].get("grant_type"),
            Some("refresh_token")
        );
        assert_eq!(
            server.token_requests()[1].get("client_id"),
            Some("https://app.example/oauth/client.json")
        );
        assert_eq!(
            stored_access_token(&options).await.as_deref(),
            Some("access-2")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn refreshes_the_tokens_of_a_document_that_lists_only_an_https_route_auto() {
        refreshes_the_tokens_of_a_document_that_lists_only_an_https_route(ClientRegistration::Auto)
            .await;
    }

    #[tokio::test]
    async fn refreshes_the_tokens_of_a_document_that_lists_only_an_https_route_cimd() {
        refreshes_the_tokens_of_a_document_that_lists_only_an_https_route(ClientRegistration::Cimd)
            .await;
    }

    #[tokio::test]
    async fn fails_with_cimd_when_the_server_does_not_support_documents() {
        let server = start_authorization_server(AuthorizationServerOptions {
            iss_parameter: true,
            ..AuthorizationServerOptions::default()
        })
        .await;
        let error = start_mcp_sign_in(&loopback(&server, registration(ClientRegistration::Cimd)))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("does not support Client ID Metadata Documents"),
            "{error}"
        );
        assert!(server.registrations().is_empty());
        close_servers().await;
    }

    #[tokio::test]
    async fn fails_with_cimd_when_the_documents_do_not_list_the_redirect_uri() {
        let server = start_authorization_server(AuthorizationServerOptions {
            cimd: true,
            iss_parameter: true,
        })
        .await;
        let options = with_redirect(
            &loopback(&server, registration(ClientRegistration::Cimd)),
            ROUTE,
        );
        let error = start_mcp_sign_in(&options).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("needs Client ID Metadata Documents that list the redirect URI"),
            "{error}"
        );
        assert!(server.registrations().is_empty());
        close_servers().await;
    }
}

mod cancellation {
    use super::*;

    #[tokio::test]
    async fn cancels_a_start_whose_request_does_not_answer() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        server.stall("/register");
        let controller = Arc::new(AbortController::new());
        let options = with_signal(
            &sign_in_options(&server, McpOAuthSettings::default()),
            controller.signal(),
        );
        abort_after(&controller, 50);
        let error = start_mcp_sign_in(&options).await.unwrap_err();
        assert!(is_cancelled(&error), "{error:?}");
        close_servers().await;
    }

    #[tokio::test]
    async fn cancels_a_completion_whose_token_request_does_not_answer() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let options = sign_in_options(&server, McpOAuthSettings::default());
        let authorization = start_redirect(&options).await;
        let response =
            route_response(&authorize_in_browser(&authorization.authorization_url).await);
        server.stall("/token");
        let controller = Arc::new(AbortController::new());
        abort_after(&controller, 50);
        let error = complete_mcp_sign_in(
            &with_signal(&options, controller.signal()),
            &authorization,
            &response,
        )
        .await
        .unwrap_err();
        assert!(is_cancelled(&error), "{error:?}");
        close_servers().await;
    }

    #[tokio::test]
    async fn cancels_at_once_while_another_process_holds_the_refresh_lock_and_refreshes_nothing() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let recording = recording_store(None);
        let options = with_store(&server, recording.clone());
        sign_in(&options).await;

        let release = recording.hold();
        let controller = Arc::new(AbortController::new());
        abort_after(&controller, 50);
        let error = start_mcp_sign_in(&with_signal(&options, controller.signal()))
            .await
            .unwrap_err();
        assert!(is_cancelled(&error), "{error:?}");

        // The lock arrives after the cancellation: nothing runs under it, and it is released.
        release();
        recording.lock_runs().await;
        assert!(!recording.is_locked());
        assert_eq!(grant_types(&server), vec!["authorization_code"]);
        assert_eq!(server.authorizations().len(), 1);
        close_servers().await;
    }

    #[tokio::test]
    async fn fails_at_once_with_an_aborted_signal() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let controller = AbortController::new();
        controller.abort(None);
        let error = start_mcp_sign_in(&with_signal(
            &sign_in_options(&server, McpOAuthSettings::default()),
            controller.signal(),
        ))
        .await
        .unwrap_err();
        assert!(is_cancelled(&error), "{error:?}");
        assert!(server.registrations().is_empty());
        close_servers().await;
    }
}

/// Not an upstream case: the states a sign-in stores, compared with what upstream's code stores for the same steps
/// (tests/upstream/fixtures/oauth-sign-in.mjs, run by the oracle).
mod stored_state_matches_upstream {
    use std::any::Any;

    use async_trait::async_trait;
    use parking_lot::Mutex;
    use pi_mcp::oauth::client_settings::RefreshLockTask;
    use pi_mcp::oauth::{McpOAuthState, McpOAuthStateStore, MemoryOAuthStateStore};
    use serde_json::Value;

    use super::*;

    /// A store that records the JSON text of every state it saves.
    #[derive(Default)]
    struct TextStore {
        memory: MemoryOAuthStateStore,
        saves: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl McpOAuthStateStore for TextStore {
        async fn load(&self) -> Result<Option<McpOAuthState>, McpOAuthError> {
            self.memory.load().await
        }

        async fn save(&self, state: McpOAuthState) -> Result<(), McpOAuthError> {
            self.saves
                .lock()
                .push(pi_js::stringify(&serde_json::to_value(&state).unwrap()));
            self.memory.save(state).await
        }
    }

    #[async_trait]
    impl McpOAuthServerStore for TextStore {
        async fn with_refresh_lock_dyn(
            &self,
            task: RefreshLockTask,
        ) -> Result<Box<dyn Any + Send>, McpOAuthError> {
            task.await
        }
    }

    /// `text` with the server's origin and the random `state` and PKCE verifier replaced by placeholders.
    fn normalize(text: &str, origin: &str) -> String {
        let mut value: Value = serde_json::from_str(&text.replace(origin, "<origin>")).unwrap();
        for key in ["oauthState", "codeVerifier"] {
            if let Some(field) = value.get_mut(key) {
                *field = Value::String(format!("<{key}>"));
            }
        }
        pi_js::stringify(&value)
    }

    fn origin(server: &AuthorizationServer) -> String {
        server.server_url.trim_end_matches("/mcp").to_string()
    }

    #[tokio::test]
    async fn stores_the_states_upstream_stores() {
        let upstream_server =
            start_authorization_server(AuthorizationServerOptions::default()).await;
        let server_url = upstream_server.server_url.clone();
        let upstream = tokio::task::spawn_blocking(move || {
            pi_oracle::Oracle::shared().call(
                "../crates/pi-mcp/tests/upstream/fixtures/oauth-sign-in.mjs",
                "signIn",
                &[Value::String(server_url)],
            )
        })
        .await
        .unwrap()
        .unwrap_or_else(|error| panic!("oracle: {error}"));
        let upstream: Vec<String> = upstream
            .as_array()
            .unwrap()
            .iter()
            .map(|text| normalize(text.as_str().unwrap(), &origin(&upstream_server)))
            .collect();

        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let store = Arc::new(TextStore::default());
        let options = with_store(&server, store.clone());
        let options = with_settings(
            &options,
            McpOAuthSettings {
                scope: Some("issues:read".to_string()),
                ..McpOAuthSettings::default()
            },
        );
        sign_in(&options).await;
        assert_eq!(
            start_mcp_sign_in(&options).await.unwrap(),
            McpSignInStart::Authorized
        );
        sign_in(&McpSignInOptions {
            challenge: Some(OAuthChallenge {
                error: Some("insufficient_scope".to_string()),
                scope: Some("issues:write".to_string()),
                ..OAuthChallenge::default()
            }),
            ..options.clone()
        })
        .await;
        let rust: Vec<String> = store
            .saves
            .lock()
            .iter()
            .map(|text| normalize(text, &origin(&server)))
            .collect();

        pretty_assertions::assert_eq!(rust, upstream);
        close_servers().await;
    }
}
