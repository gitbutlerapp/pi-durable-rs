//! Port of packages/mcp/test/loopback.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - upstream's `afterEach` closes the callback servers of `listenAt`; each test closes its own.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use pi_js::AbortController;
use pi_mcp::oauth::errors::McpOAuthError;
use pi_mcp::oauth::{
    ListenForLoopbackSignInOptions, McpAuthorizationResponse, McpClientMetadataDocuments,
    McpLoopbackCallback, McpOAuthClientOptions, McpOAuthSettings, McpSignInOptions,
    McpSignInRedirect, McpSignInStart, WaitForLoopbackSignInOptions, complete_mcp_sign_in,
    listen_for_loopback_sign_in, response_from_redirect_url, start_mcp_sign_in,
    wait_for_loopback_sign_in,
};
use sha2::{Digest, Sha256};

use crate::authorization_server::{
    AuthorizationServerOptions, authorize_in_browser, http, memory_store,
    start_authorization_server,
};
use crate::helpers::close_servers;

async fn listen_at(server_url: &str, documents: bool) -> McpLoopbackCallback {
    listen_for_loopback_sign_in(ListenForLoopbackSignInOptions {
        server_url: server_url.to_string(),
        store: memory_store(),
        settings: McpOAuthSettings::default(),
        client_metadata_documents: documents.then(|| McpClientMetadataDocuments {
            base_url: "https://app.example/oauth".to_string(),
            lists_redirect_url: Arc::new(|_| true),
        }),
        render_page: None,
    })
    .await
    .unwrap()
}

fn pending(redirect_url: &str) -> McpSignInRedirect {
    McpSignInRedirect {
        authorization_url: "https://auth.example/authorize".to_string(),
        redirect_url: redirect_url.to_string(),
        state: "state-1".to_string(),
        scope: None,
    }
}

fn wait_options(
    loopback: &McpLoopbackCallback,
    authorization: McpSignInRedirect,
) -> WaitForLoopbackSignInOptions<'_> {
    WaitForLoopbackSignInOptions {
        callback: &loopback.callback,
        authorization,
        prompt_for_redirect_url: None,
        signal: None,
    }
}

mod loopback_sign_in {
    use super::*;

    #[tokio::test]
    async fn completes_through_the_loopback_callback_server() {
        let server = start_authorization_server(AuthorizationServerOptions::default()).await;
        let store = memory_store();
        let loopback = listen_for_loopback_sign_in(ListenForLoopbackSignInOptions {
            server_url: server.server_url.clone(),
            store: store.clone(),
            settings: McpOAuthSettings::default(),
            client_metadata_documents: None,
            render_page: None,
        })
        .await
        .unwrap();
        let redirect_url = loopback.redirect_url.clone();
        // `/^http:\/\/127\.0\.0\.1:\d+\/callback$/`.
        let port = redirect_url
            .strip_prefix("http://127.0.0.1:")
            .and_then(|rest| rest.strip_suffix("/callback"));
        assert!(
            port.is_some_and(|port| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())),
            "{redirect_url}"
        );

        let options = McpSignInOptions {
            client: McpOAuthClientOptions {
                server_url: server.server_url.clone(),
                store: store.clone(),
                settings: McpOAuthSettings::default(),
                client_name: "app".to_string(),
                client_metadata_documents: None,
            },
            redirect_url: redirect_url.clone(),
            challenge: None,
            signal: None,
        };
        let McpSignInStart::Redirect(authorization) = start_mcp_sign_in(&options).await.unwrap()
        else {
            panic!("Expected the browser step");
        };
        let response = wait_for_loopback_sign_in(wait_options(&loopback, authorization.clone()));
        http()
            .get(authorize_in_browser(&authorization.authorization_url).await)
            .send()
            .await
            .unwrap();
        complete_mcp_sign_in(&options, &authorization, &response.await.unwrap())
            .await
            .unwrap();

        assert_eq!(
            store
                .load()
                .await
                .unwrap()
                .and_then(|state| state.tokens)
                .map(|tokens| tokens.access_token)
                .as_deref(),
            Some("access-1")
        );
        let registrations = server.registrations();
        assert_eq!(registrations.len(), 1);
        assert_eq!(
            registrations[0]["redirect_uris"],
            serde_json::json!([redirect_url])
        );
        assert_eq!(registrations[0]["application_type"], "native");
        loopback.callback.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn rejects_a_response_on_another_redirect_path() {
        let server_url = "https://mcp.example/mcp";
        let loopback = listen_at(server_url, true).await;
        let redirect_url = loopback.redirect_url.clone();
        let id = URL_SAFE_NO_PAD.encode(&Sha256::digest(server_url.as_bytes())[..9]);
        let rejected = wait_for_loopback_sign_in(wait_options(
            &loopback,
            pending(&format!("{redirect_url}/{id}")),
        ));
        // A mixed-up authorization server redirects to the shared callback path.
        http()
            .get(format!("{redirect_url}?code=c&state=state-1"))
            .send()
            .await
            .unwrap();
        let error = rejected.await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("arrived on another redirect URI"),
            "{error}"
        );
        loopback.callback.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn takes_a_pasted_redirect_url_while_waiting_for_the_callback() {
        let loopback = listen_at("https://mcp.example/mcp", false).await;
        let redirect_url = loopback.redirect_url.clone();
        let pasted = format!("{redirect_url}?code=pasted&state=state-1");
        let response = wait_for_loopback_sign_in(WaitForLoopbackSignInOptions {
            prompt_for_redirect_url: Some(Arc::new(move |_| {
                let pasted = pasted.clone();
                Box::pin(async move { Ok(Some(pasted)) })
            })),
            ..wait_options(&loopback, pending(&redirect_url))
        })
        .await
        .unwrap();
        assert_eq!(
            response,
            McpAuthorizationResponse {
                code: "pasted".to_string(),
                state: "state-1".to_string(),
                iss: None,
            }
        );
        loopback.callback.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn cancels_the_wait_and_an_empty_paste_cancels_too() {
        let loopback = listen_at("https://mcp.example/mcp", false).await;
        let redirect_url = loopback.redirect_url.clone();
        let controller = AbortController::new();
        let waiting = wait_for_loopback_sign_in(WaitForLoopbackSignInOptions {
            signal: Some(controller.signal().clone()),
            ..wait_options(&loopback, pending(&redirect_url))
        });
        controller.abort(None);
        assert!(matches!(
            waiting.await.unwrap_err(),
            McpOAuthError::SignInCancelled(_)
        ));

        let pasted = wait_for_loopback_sign_in(WaitForLoopbackSignInOptions {
            prompt_for_redirect_url: Some(Arc::new(|_| {
                Box::pin(async { Ok(Some(String::new())) })
            })),
            ..wait_options(
                &loopback,
                McpSignInRedirect {
                    state: "state-2".to_string(),
                    ..pending(&redirect_url)
                },
            )
        });
        assert!(matches!(
            pasted.await.unwrap_err(),
            McpOAuthError::SignInCancelled(_)
        ));
        loopback.callback.close().await;
        close_servers().await;
    }
}

mod pasted_redirect_urls {
    use super::*;

    fn authorization() -> McpSignInRedirect {
        pending("http://127.0.0.1:1234/callback/server-id")
    }

    #[test]
    fn reads_the_code_state_and_issuer() {
        let authorization = authorization();
        let redirect_url = &authorization.redirect_url;
        assert_eq!(
            response_from_redirect_url(
                &format!(" {redirect_url}?code=c&state=state-1&iss=x "),
                &authorization
            )
            .unwrap(),
            McpAuthorizationResponse {
                code: "c".to_string(),
                state: "state-1".to_string(),
                iss: Some("x".to_string()),
            }
        );
    }

    #[test]
    fn rejects_another_state_another_redirect_path_and_errors() {
        let authorization = authorization();
        let redirect_url = &authorization.redirect_url;
        let error = |input: &str| {
            response_from_redirect_url(input, &authorization)
                .unwrap_err()
                .to_string()
        };
        assert!(
            error(&format!("{redirect_url}?code=c&state=other"))
                .contains("belongs to a different sign-in")
        );
        assert!(
            error("http://127.0.0.1:1234/callback?code=c&state=state-1")
                .contains("does not match this sign-in's redirect URI")
        );
        assert!(error(&format!("{redirect_url}?error=access_denied")).contains("access_denied"));
        assert!(error("code=c").contains("Expected the full redirect URL"));
    }
}
