//! - `TestOAuthProvider` keeps its fields behind mutexes, so the tests can change them while the flow holds the
//!   provider.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use hyper::Request;
use hyper::body::Incoming;
use parking_lot::Mutex;
use pi_durable_rs_js::AbortController;
use pi_durable_rs_mcp::auth_provider::UnauthorizedContext;
use pi_durable_rs_mcp::client::{McpClient, McpClientOptions, McpRequestOptions};
use pi_durable_rs_mcp::oauth::discovery::DiscoverAuthorizationServerMetadataOptions;
use pi_durable_rs_mcp::oauth::errors::McpOAuthError;
use pi_durable_rs_mcp::oauth::flow::InvalidateCredentialsKind;
use pi_durable_rs_mcp::oauth::flow::{
    OAuthFlowOptions, OAuthFlowResult, RegisterClientOptions, StartAuthorizationOptions,
    UrlSearchParams, search_param,
};
use pi_durable_rs_mcp::oauth::{
    AuthorizationServerMetadata, McpOAuthProvider, McpOAuthProviderOptions, McpOAuthStateStore,
    MemoryOAuthStateStore, OAuthCallbackPage, OAuthCallbackServer, OAuthCallbackServerOptions,
    OAuthClientInformation, OAuthClientInformationMixed, OAuthClientMetadata, OAuthClientProvider,
    OAuthDiscoveryState, OAuthTokens, adapt_oauth_provider, authorize_mcp,
    discover_authorization_server_metadata, register_client, start_authorization,
};
use pi_durable_rs_mcp::transports::streamable_http::{
    StreamableHttpTransport, StreamableHttpTransportOptions,
};
use pi_durable_rs_mcp::transports::transport::McpTransport;
use pi_durable_rs_mcp::transports::transport::McpTransportError;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use url::Url;

use crate::authorization_server::{fetch, http, respond};
use crate::helpers::{HttpBody, close_servers, listen, read_body};

struct TestOAuthProvider {
    redirect_url: String,
    client_metadata: OAuthClientMetadata,
    client: Mutex<Option<OAuthClientInformationMixed>>,
    token_set: Mutex<Option<OAuthTokens>>,
    verifier: Mutex<Option<String>>,
    discovery: Mutex<Option<OAuthDiscoveryState>>,
    authorization_url: Mutex<Option<Url>>,
}

impl TestOAuthProvider {
    fn new(redirect_url: &str) -> TestOAuthProvider {
        TestOAuthProvider {
            redirect_url: redirect_url.to_string(),
            client_metadata: OAuthClientMetadata {
                redirect_uris: Some(vec![redirect_url.to_string()]),
                client_name: Some("pi-mcp-test".to_string()),
                grant_types: Some(vec![
                    "authorization_code".to_string(),
                    "refresh_token".to_string(),
                ]),
                response_types: Some(vec!["code".to_string()]),
                token_endpoint_auth_method: Some("none".to_string()),
                ..OAuthClientMetadata::default()
            },
            client: Mutex::default(),
            token_set: Mutex::default(),
            verifier: Mutex::default(),
            discovery: Mutex::default(),
            authorization_url: Mutex::default(),
        }
    }

    fn authorization_url(&self) -> Option<Url> {
        self.authorization_url.lock().clone()
    }
}

#[async_trait]
impl OAuthClientProvider for TestOAuthProvider {
    fn redirect_url(&self) -> String {
        self.redirect_url.clone()
    }

    fn client_metadata(&self) -> OAuthClientMetadata {
        self.client_metadata.clone()
    }

    async fn state(&self) -> Result<Option<String>, McpOAuthError> {
        Ok(Some("expected-state".to_string()))
    }

    async fn client_information(
        &self,
    ) -> Result<Option<OAuthClientInformationMixed>, McpOAuthError> {
        Ok(self.client.lock().clone())
    }

    fn saves_client_information(&self) -> bool {
        true
    }

    async fn save_client_information(
        &self,
        information: OAuthClientInformationMixed,
    ) -> Result<(), McpOAuthError> {
        *self.client.lock() = Some(information);
        Ok(())
    }

    async fn tokens(&self) -> Result<Option<OAuthTokens>, McpOAuthError> {
        Ok(self.token_set.lock().clone())
    }

    async fn save_tokens(&self, tokens: OAuthTokens) -> Result<(), McpOAuthError> {
        *self.token_set.lock() = Some(tokens);
        Ok(())
    }

    async fn redirect_to_authorization(&self, url: Url) -> Result<(), McpOAuthError> {
        *self.authorization_url.lock() = Some(url);
        Ok(())
    }

    async fn save_code_verifier(&self, verifier: String) -> Result<(), McpOAuthError> {
        *self.verifier.lock() = Some(verifier);
        Ok(())
    }

    async fn code_verifier(&self) -> Result<String, McpOAuthError> {
        self.verifier
            .lock()
            .clone()
            .ok_or_else(|| McpOAuthError::message("Missing code verifier"))
    }

    async fn invalidate_credentials(
        &self,
        kind: InvalidateCredentialsKind,
    ) -> Result<(), McpOAuthError> {
        use InvalidateCredentialsKind::{All, Client, Discovery, Tokens, Verifier};
        if matches!(kind, All | Client) {
            *self.client.lock() = None;
        }
        if matches!(kind, All | Tokens) {
            *self.token_set.lock() = None;
        }
        if matches!(kind, All | Verifier) {
            *self.verifier.lock() = None;
        }
        if matches!(kind, All | Discovery) {
            *self.discovery.lock() = None;
        }
        Ok(())
    }

    async fn save_discovery_state(&self, state: OAuthDiscoveryState) -> Result<(), McpOAuthError> {
        *self.discovery.lock() = Some(state);
        Ok(())
    }

    async fn discovery_state(&self) -> Result<Option<OAuthDiscoveryState>, McpOAuthError> {
        Ok(self.discovery.lock().clone())
    }
}

fn json_response(status: u16, body: Value) -> hyper::Response<HttpBody> {
    respond(
        status,
        &[("content-type", "application/json")],
        pi_durable_rs_js::stringify(&body),
    )
}

fn request_url(request: &Request<Incoming>, origin: &str) -> Url {
    Url::parse(origin)
        .unwrap()
        .join(&request.uri().to_string())
        .unwrap()
}

fn header(request: &Request<Incoming>, name: &str) -> Option<String> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn client_information(client_id: &str) -> OAuthClientInformationMixed {
    OAuthClientInformation::new(client_id).into()
}

fn transport(origin: &str, provider: Arc<dyn OAuthClientProvider>) -> Arc<dyn McpTransport> {
    let mut options = StreamableHttpTransportOptions::new(format!("{origin}/mcp"));
    options.headers = Some(
        [(
            "Authorization".to_string(),
            "Bearer caller-supplied-stale-token".to_string(),
        )]
        .into_iter()
        .collect(),
    );
    options.auth_provider = Some(adapt_oauth_provider(provider));
    options.open_get_stream = Some(false);
    Arc::new(StreamableHttpTransport::new(options).unwrap())
}

/// The `McpOAuthError` of a failure, for `toBeInstanceOf` checks.
fn oauth_error<T: std::fmt::Debug>(result: Result<T, McpOAuthError>) -> McpOAuthError {
    result.expect_err("expected an error")
}

fn metadata(origin: &str, authorization_endpoint: &str) -> AuthorizationServerMetadata {
    AuthorizationServerMetadata {
        issuer: origin.to_string(),
        authorization_endpoint: authorization_endpoint.to_string(),
        token_endpoint: format!("{origin}/token"),
        response_types_supported: vec!["code".to_string()],
        ..AuthorizationServerMetadata::default()
    }
}

mod mcp_oauth {
    use super::*;

    #[tokio::test]
    async fn discovers_registers_authorizes_with_pkce_and_refreshes_on_401() {
        let expected_challenge: Arc<Mutex<Option<String>>> = Arc::default();
        let refreshes: Arc<Mutex<u32>> = Arc::default();
        let (challenge, refresh_count) = (expected_challenge.clone(), refreshes.clone());
        let origin = listen(Arc::new(move |mut request: Request<Incoming>, server_origin: String| {
            let expected_challenge = challenge.clone();
            let refreshes = refresh_count.clone();
            Box::pin(async move {
                let url = request_url(&request, &server_origin);
                if url.path() == "/.well-known/oauth-protected-resource/mcp" {
                    return Ok(json_response(
                        200,
                        json!({
                            "resource": format!("{server_origin}/mcp"),
                            "authorization_servers": [server_origin],
                            "scopes_supported": ["org:read"],
                        }),
                    ));
                }
                if url.path() == "/.well-known/oauth-authorization-server" {
                    return Ok(json_response(
                        200,
                        json!({
                            "issuer": server_origin,
                            "authorization_endpoint": format!("{server_origin}/authorize"),
                            "token_endpoint": format!("{server_origin}/token"),
                            "registration_endpoint": format!("{server_origin}/register"),
                            "response_types_supported": ["code"],
                            "grant_types_supported": ["authorization_code", "refresh_token"],
                            "token_endpoint_auth_methods_supported": ["none"],
                            "code_challenge_methods_supported": ["S256"],
                        }),
                    ));
                }
                if url.path() == "/register" {
                    let mut metadata: Map<String, Value> =
                        serde_json::from_str(&read_body(&mut request).await).unwrap();
                    // Empty and null optional fields count as absent (#10266).
                    metadata.insert("client_id".to_string(), json!("test-client"));
                    metadata.insert("client_secret".to_string(), json!(""));
                    return Ok(json_response(201, Value::Object(metadata)));
                }
                if url.path() == "/authorize" {
                    *expected_challenge.lock() = search_param(&url, "code_challenge");
                    let mut redirect =
                        Url::parse(&search_param(&url, "redirect_uri").unwrap_or_default()).unwrap();
                    let mut query = UrlSearchParams::parse(redirect.query().unwrap_or(""));
                    query.set("code", "test-code");
                    query.set("state", &search_param(&url, "state").unwrap_or_default());
                    redirect.set_query(Some(&query.to_string()));
                    return Ok(respond(302, &[("location", redirect.as_str())], ""));
                }
                if url.path() == "/token" {
                    let params = UrlSearchParams::parse(&read_body(&mut request).await);
                    if params.get("grant_type") == Some("refresh_token") {
                        *refreshes.lock() += 1;
                        return Ok(json_response(
                            200,
                            json!({
                                "access_token": "refreshed-token",
                                "token_type": "Bearer",
                                "refresh_token": "",
                                "expires_in": null,
                            }),
                        ));
                    }
                    let challenge = base64_url(&Sha256::digest(
                        params.get("code_verifier").unwrap_or("").as_bytes(),
                    ));
                    if params.get("code") != Some("test-code")
                        || Some(&challenge) != expected_challenge.lock().as_ref()
                    {
                        return Ok(json_response(400, json!({ "error": "invalid_grant" })));
                    }
                    return Ok(json_response(
                        200,
                        json!({
                            "access_token": "first-token",
                            "refresh_token": "refresh-token",
                            "token_type": "Bearer",
                            "scope": "",
                        }),
                    ));
                }
                if url.path() != "/mcp" {
                    return Ok(respond(404, &[], ""));
                }
                if request.method() == hyper::Method::GET {
                    return Ok(respond(405, &[], ""));
                }
                if request.method() == hyper::Method::DELETE {
                    return Ok(respond(200, &[], ""));
                }
                let token = header(&request, "authorization");
                if token.as_deref() != Some("Bearer first-token")
                    && token.as_deref() != Some("Bearer refreshed-token")
                {
                    read_body(&mut request).await;
                    // An empty scope falls through to the resource metadata's scopes_supported.
                    let challenge = format!(
                        "Bearer resource_metadata=\"{server_origin}/.well-known/oauth-protected-resource/mcp\", scope=\"\""
                    );
                    return Ok(respond(
                        401,
                        &[("www-authenticate", challenge.as_str())],
                        "Unauthorized",
                    ));
                }
                let message: Map<String, Value> =
                    serde_json::from_str(&read_body(&mut request).await).unwrap();
                if !message.contains_key("id") {
                    return Ok(respond(202, &[], ""));
                }
                let result = if message.get("method") == Some(&json!("initialize")) {
                    json!({
                        "protocolVersion": "2025-06-18",
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "oauth-test", "version": "1.0.0" },
                    })
                } else {
                    json!({ "tools": [{ "name": "issues", "inputSchema": { "type": "object" } }] })
                };
                Ok(json_response(
                    200,
                    json!({ "jsonrpc": "2.0", "id": message["id"], "result": result }),
                ))
            })
        }))
        .await;

        let callback = OAuthCallbackServer::listen(OAuthCallbackServerOptions::default())
            .await
            .unwrap();
        let provider = Arc::new(TestOAuthProvider::new(&callback.redirect_url));
        let first_client = McpClient::new(McpClientOptions::new("oauth-test", "1.0.0"));
        let error = first_client
            .connect(transport(&origin, provider.clone()))
            .await
            .expect_err("expected McpOAuthAuthorizationRequiredError");
        let McpTransportError::Other(error) = &error else {
            panic!("expected McpOAuthAuthorizationRequiredError, got {error:?}");
        };
        assert!(
            matches!(
                error.downcast_ref::<McpOAuthError>(),
                Some(McpOAuthError::AuthorizationRequired(_))
            ),
            "{error:?}"
        );
        let authorization_url = provider.authorization_url().unwrap();
        assert_eq!(
            search_param(&authorization_url, "scope").as_deref(),
            Some("org:read")
        );
        assert_eq!(
            search_param(&authorization_url, "resource"),
            Some(format!("{origin}/mcp"))
        );

        let callback_result = callback.wait_for_callback("expected-state", None).unwrap();
        let authorization_response = http().get(authorization_url).send().await.unwrap();
        let location = authorization_response
            .headers()
            .get("location")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        http().get(location).send().await.unwrap();
        let code = callback_result.await.unwrap().code;
        assert_eq!(
            authorize_mcp(
                provider.as_ref(),
                &OAuthFlowOptions {
                    server_url: format!("{origin}/mcp"),
                    authorization_code: Some(code),
                    fetch: Some(fetch()),
                    ..OAuthFlowOptions::default()
                },
            )
            .await
            .unwrap(),
            OAuthFlowResult::Authorized
        );

        let client = McpClient::new(McpClientOptions::new("oauth-test", "1.0.0"));
        client
            .connect(transport(&origin, provider.clone()))
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(
                client
                    .list_tools(McpRequestOptions::default())
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!([{ "name": "issues", "inputSchema": { "type": "object" } }])
        );
        client.close().await;

        {
            let mut token_set = provider.token_set.lock();
            let tokens = token_set.as_mut().unwrap();
            tokens.access_token = "stale-token".to_string();
        }
        let refreshed_client = McpClient::new(McpClientOptions::new("oauth-test", "1.0.0"));
        refreshed_client
            .connect(transport(&origin, provider.clone()))
            .await
            .unwrap();
        // Neither token response names a scope, so the grant has the requested scope.
        assert_eq!(
            provider.token_set.lock().clone(),
            Some(OAuthTokens {
                access_token: "refreshed-token".to_string(),
                refresh_token: Some("refresh-token".to_string()),
                token_type: "Bearer".to_string(),
                scope: Some("org:read".to_string()),
                ..OAuthTokens::default()
            })
        );
        assert_eq!(*refreshes.lock(), 1);
        refreshed_client.close().await;
        callback.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn shares_one_refresh_between_concurrent_401s_when_refresh_tokens_rotate() {
        let grants: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = grants.clone();
        let origin = listen(Arc::new(move |mut request: Request<Incoming>, server_origin: String| {
            let grants = recorded.clone();
            Box::pin(async move {
                let url = request_url(&request, &server_origin);
                if url.path() == "/.well-known/oauth-protected-resource/mcp" {
                    // Invalid resource metadata falls back to the server origin instead of failing discovery.
                    return Ok(json_response(
                        200,
                        json!({ "resource": format!("{server_origin}/mcp"), "authorization_servers": ["not a url"] }),
                    ));
                }
                if url.path() == "/.well-known/oauth-authorization-server" {
                    return Ok(json_response(
                        200,
                        json!({
                            // Issuer without the trailing slash that URL parsing adds to the fallback server URL.
                            "issuer": server_origin,
                            "authorization_endpoint": format!("{server_origin}/authorize"),
                            "token_endpoint": format!("{server_origin}/token"),
                            "response_types_supported": ["code"],
                        }),
                    ));
                }
                if url.path() == "/token" {
                    let params = UrlSearchParams::parse(&read_body(&mut request).await);
                    let refresh_token = params.get("refresh_token").unwrap_or("").to_string();
                    grants.lock().push(refresh_token.clone());
                    if refresh_token != "r1" {
                        return Ok(json_response(400, json!({ "error": "invalid_grant" })));
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    return Ok(json_response(
                        200,
                        json!({ "access_token": "a2", "refresh_token": "r2", "token_type": "Bearer", "expires_in": 3600 }),
                    ));
                }
                Ok(respond(404, &[], ""))
            })
        }))
        .await;
        let store = Arc::new(MemoryOAuthStateStore::new());
        let provider = Arc::new(
            McpOAuthProvider::new(McpOAuthProviderOptions {
                server_url: format!("{origin}/mcp"),
                redirect_url: "http://127.0.0.1/callback".to_string(),
                client_metadata: OAuthClientMetadata {
                    client_name: Some("test".to_string()),
                    ..OAuthClientMetadata::default()
                },
                client_metadata_document: None,
                client_id: Some("client".to_string()),
                client_secret: None,
                store: Some(store.clone()),
                on_redirect: Arc::new(|_| Box::pin(async { Ok(()) })),
            })
            .unwrap(),
        );
        provider
            .save_tokens(OAuthTokens {
                access_token: "a1".to_string(),
                refresh_token: Some("r1".to_string()),
                token_type: "Bearer".to_string(),
                ..OAuthTokens::default()
            })
            .await
            .unwrap();
        let auth = adapt_oauth_provider(provider);
        let on_unauthorized = auth.on_unauthorized.clone().unwrap();
        let unauthorized = || UnauthorizedContext {
            response: reqwest::Response::from(
                http::Response::builder()
                    .status(401)
                    .header("www-authenticate", "Bearer")
                    .body(String::new())
                    .unwrap(),
            ),
            server_url: Url::parse(&format!("{origin}/mcp")).unwrap(),
            fetch: fetch(),
            token: Some("a1".to_string()),
        };
        let (first, second) = tokio::join!(
            on_unauthorized(unauthorized()),
            on_unauthorized(unauthorized())
        );
        first.unwrap();
        second.unwrap();
        // A late 401 for a request that still carried the old token must not refresh again.
        on_unauthorized(unauthorized()).await.unwrap();
        assert_eq!(*grants.lock(), vec!["r1".to_string()]);
        assert_eq!((auth.token)().await.unwrap().as_deref(), Some("a2"));
        let state = store.load().await.unwrap().unwrap();
        assert_eq!(
            state
                .tokens
                .and_then(|tokens| tokens.refresh_token)
                .as_deref(),
            Some("r2")
        );
        assert!(state.tokens_expire_at.unwrap() > pi_mcp_date_now() + 3_500_000.0);
        close_servers().await;
    }

    #[tokio::test]
    async fn asks_for_authorization_instead_of_refreshing_when_the_server_needs_more_scope() {
        let provider = Arc::new(TestOAuthProvider::new("http://127.0.0.1/callback"));
        *provider.client.lock() = Some(client_information("client"));
        *provider.token_set.lock() = Some(OAuthTokens {
            access_token: "a1".to_string(),
            refresh_token: Some("r1".to_string()),
            token_type: "Bearer".to_string(),
            scope: Some("repo read:org".to_string()),
            ..OAuthTokens::default()
        });
        let origin = listen(Arc::new(
            |request: Request<Incoming>, server_origin: String| {
                Box::pin(async move {
                    let url = request_url(&request, &server_origin);
                    if url.path() == "/.well-known/oauth-authorization-server" {
                        return Ok(json_response(
                            200,
                            json!({
                                "issuer": server_origin,
                                "authorization_endpoint": format!("{server_origin}/authorize"),
                                "token_endpoint": format!("{server_origin}/token"),
                                "response_types_supported": ["code"],
                            }),
                        ));
                    }
                    Ok(respond(
                        if url.path() == "/token" { 500 } else { 404 },
                        &[],
                        "",
                    ))
                })
            },
        ))
        .await;
        let auth = adapt_oauth_provider(provider.clone());
        let result = (auth.on_unauthorized.clone().unwrap())(UnauthorizedContext {
            response: reqwest::Response::from(
                http::Response::builder()
                    .status(403)
                    .header(
                        "www-authenticate",
                        "Bearer error=\"insufficient_scope\", scope=\"repo admin\"",
                    )
                    .body(String::new())
                    .unwrap(),
            ),
            server_url: Url::parse(&format!("{origin}/mcp")).unwrap(),
            fetch: fetch(),
            token: Some("a1".to_string()),
        })
        .await;
        let error = result.expect_err("expected McpOAuthAuthorizationRequiredError");
        assert!(matches!(
            McpOAuthError::in_transport_error(&error),
            Some(McpOAuthError::AuthorizationRequired(_))
        ));
        // The challenge may list only the missing scopes; the new grant keeps the old ones too.
        assert_eq!(
            search_param(&provider.authorization_url().unwrap(), "scope").as_deref(),
            Some("repo read:org admin")
        );
        // The working grant is kept until the user authorizes the new scope.
        assert_eq!(
            provider
                .token_set
                .lock()
                .as_ref()
                .map(|tokens| tokens.access_token.clone())
                .as_deref(),
            Some("a1")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn binds_persisted_credentials_to_the_exact_mcp_server_url() {
        let store: Arc<dyn McpOAuthStateStore> = Arc::new(MemoryOAuthStateStore::new());
        let provider = |server_url: &str| {
            McpOAuthProvider::new(McpOAuthProviderOptions {
                server_url: server_url.to_string(),
                redirect_url: "http://127.0.0.1/callback".to_string(),
                client_metadata: OAuthClientMetadata {
                    client_name: Some("test".to_string()),
                    ..OAuthClientMetadata::default()
                },
                client_metadata_document: None,
                client_id: None,
                client_secret: None,
                store: Some(store.clone()),
                on_redirect: Arc::new(|_| Box::pin(async { Ok(()) })),
            })
            .unwrap()
        };
        let first = provider("https://one.example/mcp");
        first
            .save_tokens(OAuthTokens {
                access_token: "secret".to_string(),
                token_type: "Bearer".to_string(),
                ..OAuthTokens::default()
            })
            .await
            .unwrap();
        assert_eq!(
            first
                .tokens()
                .await
                .unwrap()
                .map(|tokens| tokens.access_token)
                .as_deref(),
            Some("secret")
        );

        let second = provider("https://two.example/mcp");
        assert_eq!(second.tokens().await.unwrap(), None);
    }

    // #10493
    #[tokio::test]
    async fn registers_with_an_application_type_derived_from_the_redirect_uris_unless_one_is_set() {
        let bodies: Arc<Mutex<Vec<Map<String, Value>>>> = Arc::default();
        let recorded = bodies.clone();
        let origin = listen(Arc::new(
            move |mut request: Request<Incoming>, _origin: String| {
                let bodies = recorded.clone();
                Box::pin(async move {
                    let mut metadata: Map<String, Value> =
                        serde_json::from_str(&read_body(&mut request).await).unwrap();
                    bodies.lock().push(metadata.clone());
                    metadata.insert("client_id".to_string(), json!("client"));
                    Ok(json_response(201, Value::Object(metadata)))
                })
            },
        ))
        .await;
        let register = |redirect_uris: &[&str], application_type: Option<&str>| {
            let origin = origin.clone();
            let client_metadata = OAuthClientMetadata {
                redirect_uris: Some(redirect_uris.iter().map(|uri| uri.to_string()).collect()),
                application_type: application_type.map(str::to_string),
                ..OAuthClientMetadata::default()
            };
            async move {
                register_client(
                    &origin,
                    RegisterClientOptions {
                        client_metadata,
                        ..RegisterClientOptions::default()
                    },
                )
                .await
                .unwrap()
            }
        };
        register(&["http://127.0.0.1:1234/callback"], None).await;
        register(&["http://[::1]/callback"], None).await;
        register(&["com.example.app:/callback"], None).await;
        register(&["https://app.example/callback"], None).await;
        register(&["http://localhost/callback"], Some("web")).await;
        assert_eq!(
            bodies
                .lock()
                .iter()
                .map(|body| body["application_type"].clone())
                .collect::<Vec<_>>(),
            vec![
                json!("native"),
                json!("native"),
                json!("native"),
                json!("web"),
                json!("web")
            ]
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn rejects_authorization_metadata_whose_issuer_does_not_match_discovery() {
        let origin = listen(Arc::new(
            |request: Request<Incoming>, server_origin: String| {
                Box::pin(async move {
                    let url = request_url(&request, &server_origin);
                    if url.path() == "/.well-known/oauth-authorization-server" {
                        return Ok(json_response(
                            200,
                            json!({
                                "issuer": "https://attacker.example",
                                "authorization_endpoint": format!("{server_origin}/authorize"),
                                "token_endpoint": format!("{server_origin}/token"),
                                "response_types_supported": ["code"],
                            }),
                        ));
                    }
                    Ok(respond(404, &[], ""))
                })
            },
        ))
        .await;
        let error = oauth_error(
            discover_authorization_server_metadata(
                &origin,
                DiscoverAuthorizationServerMetadataOptions::default(),
            )
            .await,
        );
        assert!(
            matches!(error, McpOAuthError::IssuerMismatch(_)),
            "{error:?}"
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn rejects_non_http_authorization_endpoints_which_the_platform_url_handler_would_launch()
    {
        let endpoints = [
            "file://attacker.example/share/x.exe",
            "search-ms:query=x",
            "ms-msdt:/id",
        ];
        let endpoint: Arc<Mutex<String>> = Arc::default();
        let served = endpoint.clone();
        let origin = listen(Arc::new(
            move |_request: Request<Incoming>, server_origin: String| {
                let endpoint = served.lock().clone();
                Box::pin(async move {
                    Ok(json_response(
                        200,
                        json!({
                            "issuer": server_origin,
                            "authorization_endpoint": endpoint,
                            "token_endpoint": format!("{server_origin}/token"),
                            "response_types_supported": ["code"],
                        }),
                    ))
                })
            },
        ))
        .await;
        for value in endpoints {
            *endpoint.lock() = value.to_string();
            let error = oauth_error(
                discover_authorization_server_metadata(
                    &origin,
                    DiscoverAuthorizationServerMetadataOptions::default(),
                )
                .await,
            );
            assert!(
                error.to_string().contains("Invalid authorization endpoint"),
                "{error}"
            );
            let error = oauth_error(
                start_authorization(
                    &origin,
                    StartAuthorizationOptions {
                        metadata: Some(metadata(&origin, value)),
                        client_information: client_information("client"),
                        redirect_url: "http://127.0.0.1/callback".to_string(),
                        ..StartAuthorizationOptions::default()
                    },
                )
                .await,
            );
            assert!(
                error.to_string().contains("Invalid authorization endpoint"),
                "{error}"
            );
        }
        close_servers().await;
    }

    // #10172
    #[tokio::test]
    async fn uses_a_configured_authorization_server_metadata_document_as_is() {
        let origin = listen(Arc::new(|request: Request<Incoming>, server_origin: String| {
            Box::pin(async move {
                let url = request_url(&request, &server_origin);
                if url.path() == "/.well-known/oauth-protected-resource/mcp" {
                    // Names the MCP server itself, which serves no authorization server metadata.
                    return Ok(json_response(
                        200,
                        json!({ "resource": format!("{server_origin}/mcp"), "authorization_servers": [server_origin] }),
                    ));
                }
                if url.path() == "/idp/metadata.json" {
                    return Ok(json_response(
                        200,
                        json!({
                            // Not derivable from the document URL; a configured document is not checked.
                            "issuer": "https://idp.example",
                            "authorization_endpoint": format!("{server_origin}/idp/authorize"),
                            "token_endpoint": format!("{server_origin}/idp/token"),
                            "response_types_supported": ["code"],
                        }),
                    ));
                }
                Ok(respond(404, &[("content-type", "application/json")], ""))
            })
        }))
        .await;
        let provider = TestOAuthProvider::new("http://127.0.0.1/callback");
        *provider.client.lock() = Some(client_information("client"));
        let options = OAuthFlowOptions {
            server_url: format!("{origin}/mcp"),
            authorization_server_metadata_url: Some(
                Url::parse(&format!("{origin}/idp/metadata.json")).unwrap(),
            ),
            ..OAuthFlowOptions::default()
        };
        assert_eq!(
            authorize_mcp(&provider, &options).await.unwrap(),
            OAuthFlowResult::Redirect
        );
        let authorization_url = provider.authorization_url().unwrap();
        assert_eq!(
            format!(
                "{}{}",
                authorization_url.origin().ascii_serialization(),
                authorization_url.path()
            ),
            format!("{origin}/idp/authorize")
        );
        assert_eq!(
            search_param(&authorization_url, "resource"),
            Some(format!("{origin}/mcp"))
        );

        let insecure = OAuthFlowOptions {
            authorization_server_metadata_url: Some(
                Url::parse("http://idp.example/metadata.json").unwrap(),
            ),
            ..options
        };
        let error = oauth_error(authorize_mcp(&provider, &insecure).await);
        assert!(
            matches!(error, McpOAuthError::InsecureEndpoint(_)),
            "{error:?}"
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn exchanges_a_code_only_when_its_iss_parameter_names_the_authorization_server() {
        let codes: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = codes.clone();
        let origin = listen(Arc::new(
            move |mut request: Request<Incoming>, _origin: String| {
                let codes = recorded.clone();
                Box::pin(async move {
                    if request.method() != hyper::Method::POST {
                        return Ok(respond(404, &[], ""));
                    }
                    let params = UrlSearchParams::parse(&read_body(&mut request).await);
                    codes
                        .lock()
                        .push(params.get("code").unwrap_or("").to_string());
                    Ok(json_response(
                        200,
                        json!({ "access_token": "token", "token_type": "Bearer" }),
                    ))
                })
            },
        ))
        .await;
        let exchange = |code: &str,
                        iss: Option<&str>,
                        iss_parameter_supported: bool,
                        with_metadata: bool| {
            let provider = TestOAuthProvider::new("http://127.0.0.1/callback");
            *provider.client.lock() = Some(client_information("client"));
            *provider.verifier.lock() = Some("verifier".to_string());
            *provider.discovery.lock() = Some(OAuthDiscoveryState {
                authorization_server_url: origin.clone(),
                authorization_server_metadata: with_metadata.then(|| AuthorizationServerMetadata {
                    authorization_response_iss_parameter_supported: Some(iss_parameter_supported),
                    ..metadata(&origin, &format!("{origin}/authorize"))
                }),
                ..OAuthDiscoveryState::default()
            });
            let options = OAuthFlowOptions {
                server_url: format!("{origin}/mcp"),
                authorization_code: Some(code.to_string()),
                iss: iss.map(str::to_string),
                ..OAuthFlowOptions::default()
            };
            async move { authorize_mcp(&provider, &options).await }
        };
        let is_mismatch = |result: Result<OAuthFlowResult, McpOAuthError>| {
            matches!(result, Err(McpOAuthError::IssuerMismatch(_)))
        };
        assert!(is_mismatch(
            exchange("other", Some("https://attacker.example"), false, true).await
        ));
        assert!(is_mismatch(exchange("missing", None, true, true).await));
        assert_eq!(
            exchange("matching", Some(&origin), true, true)
                .await
                .unwrap(),
            OAuthFlowResult::Authorized
        );
        // Servers that do not promise the parameter may omit it.
        assert_eq!(
            exchange("omitted", None, false, true).await.unwrap(),
            OAuthFlowResult::Authorized
        );
        // Without metadata there is no issuer to compare with, so a server cannot skip the check by hiding it.
        assert!(is_mismatch(
            exchange(
                "unverifiable",
                Some("https://attacker.example"),
                false,
                false
            )
            .await
        ));
        assert_eq!(
            exchange("no-metadata", None, false, false).await.unwrap(),
            OAuthFlowResult::Authorized
        );
        assert_eq!(
            *codes.lock(),
            vec![
                "matching".to_string(),
                "omitted".to_string(),
                "no-metadata".to_string()
            ]
        );
        close_servers().await;
    }

    // #10565
    #[tokio::test]
    async fn stops_when_its_signal_aborts_without_falling_back_to_a_redirect() {
        let stalled: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = stalled.clone();
        // Accepts every request and never answers.
        let origin = listen(Arc::new(
            move |request: Request<Incoming>, server_origin: String| {
                recorded
                    .lock()
                    .push(request_url(&request, &server_origin).path().to_string());
                Box::pin(futures::future::pending())
            },
        ))
        .await;
        let run = |provider: Arc<TestOAuthProvider>| {
            let stalled = stalled.clone();
            let origin = origin.clone();
            async move {
                let controller = AbortController::new();
                let count = stalled.lock().len();
                let options = OAuthFlowOptions {
                    server_url: format!("{origin}/mcp"),
                    signal: Some(controller.signal().clone()),
                    ..OAuthFlowOptions::default()
                };
                let flow_provider = provider.clone();
                let settled =
                    tokio::spawn(
                        async move { authorize_mcp(flow_provider.as_ref(), &options).await },
                    );
                // `expect.poll` with its defaults: every 50ms for up to 1s.
                let mut waited = 0;
                while stalled.lock().len() != count + 1 {
                    assert!(waited < 1000, "the flow sent no request");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    waited += 50;
                }
                controller.abort(None);
                let error = settled.await.unwrap().expect_err("expected an AbortError");
                assert_eq!(error.name(), "AbortError");
                assert!(provider.authorization_url().is_none());
                stalled.lock().last().cloned()
            }
        };

        // Discovery.
        assert_eq!(
            run(Arc::new(TestOAuthProvider::new(
                "http://127.0.0.1/callback"
            )))
            .await
            .as_deref(),
            Some("/.well-known/oauth-protected-resource/mcp")
        );

        // A failed refresh otherwise falls back to a new authorization.
        let refreshing = Arc::new(TestOAuthProvider::new("http://127.0.0.1/callback"));
        *refreshing.client.lock() = Some(client_information("client"));
        *refreshing.token_set.lock() = Some(OAuthTokens {
            access_token: "a1".to_string(),
            refresh_token: Some("r1".to_string()),
            token_type: "Bearer".to_string(),
            ..OAuthTokens::default()
        });
        *refreshing.discovery.lock() = Some(OAuthDiscoveryState {
            authorization_server_url: origin.clone(),
            authorization_server_metadata: Some(metadata(&origin, &format!("{origin}/authorize"))),
            ..OAuthDiscoveryState::default()
        });
        assert_eq!(run(refreshing).await.as_deref(), Some("/token"));
        close_servers().await;
    }
}

mod oauthcallbackserver_pages {
    use super::*;

    fn content_type(response: &reqwest::Response) -> Option<String> {
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    }

    #[tokio::test]
    async fn renders_plain_text_by_default() {
        let callback = OAuthCallbackServer::listen(OAuthCallbackServerOptions::default())
            .await
            .unwrap();
        let pending = callback.wait_for_callback("s1", None).unwrap();
        let response = http()
            .get(format!("{}?code=abc&state=s1", callback.redirect_url))
            .send()
            .await
            .unwrap();
        assert_eq!(
            content_type(&response).as_deref(),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            response.text().await.unwrap(),
            "Authorization complete. You may close this window."
        );
        assert_eq!(pending.await.unwrap().code, "abc");
        callback.close().await;
    }

    /// The status line the callback server answers `request` with.
    async fn status_line(request: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let callback = OAuthCallbackServer::listen(OAuthCallbackServerOptions::default())
            .await
            .unwrap();
        let url = Url::parse(&callback.redirect_url).unwrap();
        let mut socket =
            tokio::net::TcpStream::connect((url.host_str().unwrap(), url.port().unwrap()))
                .await
                .unwrap();
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut answer = Vec::new();
        socket.read_to_end(&mut answer).await.unwrap();
        callback.close().await;
        String::from_utf8_lossy(&answer)
            .split("\r\n")
            .next()
            .unwrap()
            .to_string()
    }

    #[tokio::test]
    async fn answers_400_to_a_request_target_that_is_no_url() {
        assert_eq!(
            status_line("GET http://[ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").await,
            "HTTP/1.1 400 Bad Request"
        );
    }

    #[tokio::test]
    async fn answers_400_to_a_path_that_is_no_url() {
        assert_eq!(
            status_line("GET //[ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").await,
            "HTTP/1.1 400 Bad Request"
        );
    }

    // #11311
    #[tokio::test]
    async fn closes_while_the_browser_keeps_an_unused_connection_open() {
        let callback = OAuthCallbackServer::listen(OAuthCallbackServerOptions::default())
            .await
            .unwrap();
        let url = Url::parse(&callback.redirect_url).unwrap();
        let spare = tokio::net::TcpStream::connect((url.host_str().unwrap(), url.port().unwrap()))
            .await
            .unwrap();
        let pending = callback.wait_for_callback("s1", None).unwrap();
        let response = http()
            .get(format!("{}?code=abc&state=s1", callback.redirect_url))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.text().await.unwrap(),
            "Authorization complete. You may close this window."
        );
        assert_eq!(pending.await.unwrap().code, "abc");
        let closed = async {
            callback.close().await;
            "closed"
        };
        let timeout = async {
            tokio::time::sleep(Duration::from_millis(2000)).await;
            "timed out"
        };
        let outcome = tokio::select! {
            outcome = closed => outcome,
            outcome = timeout => outcome,
        };
        assert_eq!(outcome, "closed");
        drop(spare);
    }

    // #10302
    #[tokio::test]
    async fn rejects_a_response_on_another_path_than_the_expected_one() {
        let callback = OAuthCallbackServer::listen(OAuthCallbackServerOptions {
            extra_paths: Some(vec!["/callback/server-id".to_string()]),
            ..OAuthCallbackServerOptions::default()
        })
        .await
        .unwrap();
        let origin = Url::parse(&callback.redirect_url)
            .unwrap()
            .origin()
            .ascii_serialization();
        let mixed_up = callback
            .wait_for_callback("s1", Some("/callback/server-id"))
            .unwrap();
        let wrong = http()
            .get(format!("{origin}/callback?code=abc&state=s1"))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong.status().as_u16(), 400);
        let error = mixed_up.await.expect_err("expected the wrong path to fail");
        assert!(
            error
                .to_string()
                .contains("arrived on another redirect URI"),
            "{error}"
        );

        let pending = callback
            .wait_for_callback("s2", Some("/callback/server-id"))
            .unwrap();
        let right = http()
            .get(format!("{origin}/callback/server-id?code=abc&state=s2"))
            .send()
            .await
            .unwrap();
        assert_eq!(right.status().as_u16(), 200);
        assert_eq!(pending.await.unwrap().code, "abc");
        callback.close().await;
    }

    #[tokio::test]
    async fn renders_pages_through_renderpage() {
        let pages: Arc<Mutex<Vec<OAuthCallbackPage>>> = Arc::default();
        let recorded = pages.clone();
        let callback = OAuthCallbackServer::listen(OAuthCallbackServerOptions {
            render_page: Some(Arc::new(move |page: &OAuthCallbackPage| {
                recorded.lock().push(page.clone());
                match page {
                    OAuthCallbackPage::Ok => "<p>ok</p>".to_string(),
                    OAuthCallbackPage::Failed { message, .. } => format!("<p>{message}</p>"),
                }
            })),
            ..OAuthCallbackServerOptions::default()
        })
        .await
        .unwrap();
        let denied = callback.wait_for_callback("s1", None).unwrap();
        let failure = http()
            .get(format!(
                "{}?error=access_denied&error_description=Denied&state=s1",
                callback.redirect_url
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(
            content_type(&failure).as_deref(),
            Some("text/html; charset=utf-8")
        );
        let error = denied.await.expect_err("expected the denial to fail");
        assert!(error.to_string().contains("Denied"), "{error}");
        assert_eq!(
            pages.lock().last().cloned(),
            Some(OAuthCallbackPage::Failed {
                message: "Authorization failed. You may close this window.".to_string(),
                details: Some("Denied".to_string()),
            })
        );

        let pending = callback.wait_for_callback("s2", None).unwrap();
        let success = http()
            .get(format!("{}?code=abc&state=s2", callback.redirect_url))
            .send()
            .await
            .unwrap();
        assert_eq!(success.text().await.unwrap(), "<p>ok</p>");
        assert_eq!(pending.await.unwrap().code, "abc");
        callback.close().await;
    }
}

fn base64_url(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// `Date.now()`.
fn pi_mcp_date_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}
