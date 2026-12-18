//! - The server's records are behind a mutex; `AuthorizationServer` reads them with methods.
//! - `recording_store` runs each `with_refresh_lock` call as a tokio task, so `lock_runs` can wait for it.
//! - `respond`, `http` and `fetch` are the response builder, a reqwest client without proxies, and the fetch for the
//!   tests.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use hyper::Response;
use parking_lot::Mutex;
use pi_durable_rs_mcp::auth_provider::McpFetch;
use pi_durable_rs_mcp::oauth::client_settings::RefreshLockTask;
use pi_durable_rs_mcp::oauth::errors::McpOAuthError;
use pi_durable_rs_mcp::oauth::flow::{UrlSearchParams, search_param};
use pi_durable_rs_mcp::oauth::{
    McpOAuthServerStore, McpOAuthState, McpOAuthStateStore, MemoryOAuthStateStore,
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use url::Url;

use crate::helpers::{HttpBody, full_body, listen, read_body};

pub fn respond(
    status: u16,
    headers: &[(&str, &str)],
    body: impl Into<Bytes>,
) -> Response<HttpBody> {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(full_body(body.into())).unwrap()
}

fn json_response(status: u16, body: Value) -> Response<HttpBody> {
    respond(
        status,
        &[("content-type", "application/json")],
        pi_durable_rs_js::stringify(&body),
    )
}

/// A reqwest client without proxies.
pub fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

/// `globalThis.fetch`.
pub fn fetch() -> McpFetch {
    pi_durable_rs_mcp::transports::streamable_http::default_fetch()
}

/// A fetch that records `"<method> <path>"` of each request before sending it with `fetch()`.
pub fn recording_fetch() -> (McpFetch, Arc<Mutex<Vec<String>>>) {
    let requested: Arc<Mutex<Vec<String>>> = Arc::default();
    let recorded = requested.clone();
    let inner = fetch();
    let recording: McpFetch = Arc::new(move |request: reqwest::Request| {
        recorded
            .lock()
            .push(format!("{} {}", request.method(), request.url().path()));
        inner(request)
    });
    (recording, requested)
}

#[derive(Clone, Copy, Debug, Default)]
pub struct AuthorizationServerOptions {
    pub cimd: bool,
    pub iss_parameter: bool,
}

type OnRequest = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

#[derive(Default)]
struct Records {
    registrations: Vec<Map<String, Value>>,
    authorizations: Vec<UrlSearchParams>,
    token_requests: Vec<UrlSearchParams>,
    challenges: HashMap<String, String>,
    refresh_tokens: HashSet<String>,
    stall: HashSet<String>,
    refresh_failure: Option<(String, Option<OnRequest>)>,
    issued: u32,
}

/// Authorization server of an MCP server at `<origin>/mcp`: discovery, dynamic client registration,
/// PKCE, and rotating refresh tokens. Token responses name no scope. `cimd` advertises Client ID
/// Metadata Documents, `iss_parameter` the `iss` parameter of authorization responses. Paths in `stall`
/// never answer. Close it with `close_servers` at the end of the test.
pub async fn start_authorization_server(
    options: AuthorizationServerOptions,
) -> AuthorizationServer {
    let records: Arc<Mutex<Records>> = Arc::default();

    let issue_tokens = |records: &mut Records| {
        records.issued += 1;
        let issued = records.issued;
        records.refresh_tokens.insert(format!("refresh-{issued}"));
        json!({
            "access_token": format!("access-{issued}"),
            "refresh_token": format!("refresh-{issued}"),
            "token_type": "Bearer",
        })
    };

    let server_records = records.clone();
    let origin = listen(Arc::new(move |mut request, origin: String| {
        let records = server_records.clone();
        Box::pin(async move {
            let url = Url::parse(&origin)
                .unwrap()
                .join(&request.uri().to_string())
                .unwrap();
            if records.lock().stall.contains(url.path()) {
                return futures::future::pending().await;
            }
            match url.path() {
                "/.well-known/oauth-protected-resource/mcp" => Ok(json_response(
                    200,
                    json!({ "resource": format!("{origin}/mcp"), "authorization_servers": [origin] }),
                )),
                "/.well-known/oauth-authorization-server" => {
                    let mut metadata = json!({
                        "issuer": origin,
                        "authorization_endpoint": format!("{origin}/authorize"),
                        "token_endpoint": format!("{origin}/token"),
                        "registration_endpoint": format!("{origin}/register"),
                        "response_types_supported": ["code"],
                        "code_challenge_methods_supported": ["S256"],
                        "token_endpoint_auth_methods_supported": ["none"],
                    });
                    if options.cimd {
                        metadata["client_id_metadata_document_supported"] = json!(true);
                    }
                    if options.iss_parameter {
                        metadata["authorization_response_iss_parameter_supported"] = json!(true);
                    }
                    Ok(json_response(200, metadata))
                }
                "/register" => {
                    let body = read_body(&mut request).await;
                    let metadata: Map<String, Value> = serde_json::from_str(&body).unwrap();
                    let mut records = records.lock();
                    records.registrations.push(metadata.clone());
                    let mut response = metadata;
                    response.insert(
                        "client_id".to_string(),
                        json!(format!("client-{}", records.registrations.len())),
                    );
                    Ok(json_response(201, Value::Object(response)))
                }
                "/authorize" => {
                    let params = UrlSearchParams::parse(url.query().unwrap_or(""));
                    let mut records = records.lock();
                    records.authorizations.push(params.clone());
                    let code = format!("code-{}", records.authorizations.len());
                    records.challenges.insert(
                        code.clone(),
                        params.get("code_challenge").unwrap_or("").to_string(),
                    );
                    let mut redirect = Url::parse(params.get("redirect_uri").unwrap_or("")).unwrap();
                    let mut query = UrlSearchParams::parse(redirect.query().unwrap_or(""));
                    query.set("code", &code);
                    query.set("state", params.get("state").unwrap_or(""));
                    if options.iss_parameter {
                        query.set("iss", &origin);
                    }
                    redirect.set_query(Some(&query.to_string()));
                    Ok(respond(302, &[("location", redirect.as_str())], ""))
                }
                "/token" => {
                    let params = UrlSearchParams::parse(&read_body(&mut request).await);
                    let failure = {
                        let mut records = records.lock();
                        records.token_requests.push(params.clone());
                        if params.get("grant_type") == Some("authorization_code") {
                            let code = params.get("code").unwrap_or("").to_string();
                            let verifier = base64_url(&Sha256::digest(
                                params.get("code_verifier").unwrap_or("").as_bytes(),
                            ));
                            if records.challenges.get(&code) != Some(&verifier) {
                                return Ok(json_response(400, json!({ "error": "invalid_grant" })));
                            }
                            records.challenges.remove(&code);
                            return Ok(json_response(200, issue_tokens(&mut records)));
                        }
                        records.refresh_failure.take()
                    };
                    if let Some((error, on_request)) = failure {
                        if let Some(on_request) = on_request {
                            on_request().await;
                        }
                        return Ok(json_response(400, json!({ "error": error })));
                    }
                    let mut records = records.lock();
                    if !records
                        .refresh_tokens
                        .remove(params.get("refresh_token").unwrap_or(""))
                    {
                        return Ok(json_response(400, json!({ "error": "invalid_grant" })));
                    }
                    Ok(json_response(200, issue_tokens(&mut records)))
                }
                _ => Ok(respond(404, &[], "")),
            }
        })
    }))
    .await;
    AuthorizationServer {
        server_url: format!("{origin}/mcp"),
        records,
    }
}

fn base64_url(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

pub struct AuthorizationServer {
    pub server_url: String,
    records: Arc<Mutex<Records>>,
}

impl AuthorizationServer {
    /// Client metadata of dynamic client registrations.
    pub fn registrations(&self) -> Vec<Map<String, Value>> {
        self.records.lock().registrations.clone()
    }

    /// Query parameters of authorization requests.
    pub fn authorizations(&self) -> Vec<UrlSearchParams> {
        self.records.lock().authorizations.clone()
    }

    /// Parameters of token requests.
    pub fn token_requests(&self) -> Vec<UrlSearchParams> {
        self.records.lock().token_requests.clone()
    }

    /// Paths that never answer.
    pub fn stall(&self, path: &str) {
        self.records.lock().stall.insert(path.to_string());
    }

    /// Makes every refresh fail with `invalid_grant`, like a revoked grant.
    pub fn revoke_refresh_tokens(&self) {
        self.records.lock().refresh_tokens.clear();
    }

    /// Answers the next refresh with the OAuth `error`, after running `on_request`.
    pub fn fail_next_refresh(&self, error: &str, on_request: Option<OnRequest>) {
        self.records.lock().refresh_failure = Some((error.to_string(), on_request));
    }
}

/// An in-memory store whose refresh lock only runs `fn`: there is one process.
#[derive(Default)]
pub struct MemoryServerStore(MemoryOAuthStateStore);

#[async_trait]
impl McpOAuthStateStore for MemoryServerStore {
    async fn load(&self) -> Result<Option<McpOAuthState>, McpOAuthError> {
        self.0.load().await
    }

    async fn save(&self, state: McpOAuthState) -> Result<(), McpOAuthError> {
        self.0.save(state).await
    }
}

#[async_trait]
impl McpOAuthServerStore for MemoryServerStore {
    async fn with_refresh_lock_dyn(
        &self,
        task: RefreshLockTask,
    ) -> Result<Box<dyn Any + Send>, McpOAuthError> {
        task.await
    }
}

pub fn memory_store() -> Arc<dyn McpOAuthServerStore> {
    Arc::new(MemoryServerStore::default())
}

/// A save, and whether the refresh lock was held meanwhile.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedSave {
    pub locked: bool,
    pub access_token: Option<String>,
}

type Held = Shared<BoxFuture<'static, ()>>;

/// An in-memory store that records whether each save happened while the refresh lock was held. With
/// `lock_error`, taking the lock fails with it; `hold()` stands for another process holding the lock until
/// the returned function releases it. `lock_runs` are the calls of `with_refresh_lock`.
pub struct RecordingStore {
    memory: MemoryOAuthStateStore,
    lock_error: Option<McpOAuthError>,
    saves: Mutex<Vec<RecordedSave>>,
    lock_runs: Mutex<Vec<Shared<BoxFuture<'static, ()>>>>,
    locked: Arc<AtomicBool>,
    held: Mutex<Option<Held>>,
}

#[async_trait]
impl McpOAuthStateStore for RecordingStore {
    async fn load(&self) -> Result<Option<McpOAuthState>, McpOAuthError> {
        self.memory.load().await
    }

    async fn save(&self, state: McpOAuthState) -> Result<(), McpOAuthError> {
        self.saves.lock().push(RecordedSave {
            locked: self.locked.load(Ordering::SeqCst),
            access_token: state
                .tokens
                .as_ref()
                .map(|tokens| tokens.access_token.clone()),
        });
        self.memory.save(state).await
    }
}

#[async_trait]
impl McpOAuthServerStore for RecordingStore {
    async fn with_refresh_lock_dyn(
        &self,
        task: RefreshLockTask,
    ) -> Result<Box<dyn Any + Send>, McpOAuthError> {
        let held = self.held.lock().clone();
        let lock_error = self.lock_error.clone();
        let locked = self.locked.clone();
        let (done, finished) = tokio::sync::oneshot::channel::<()>();
        let run = tokio::spawn(async move {
            if let Some(held) = held {
                held.await;
            }
            let result = match lock_error {
                Some(error) => Err(error),
                None => {
                    locked.store(true, Ordering::SeqCst);
                    let result = task.await;
                    locked.store(false, Ordering::SeqCst);
                    result
                }
            };
            let _ = done.send(());
            result
        });
        self.lock_runs
            .lock()
            .push(finished.map(|_| ()).boxed().shared());
        run.await
            .unwrap_or_else(|error| Err(McpOAuthError::message(error.to_string())))
    }
}

impl RecordingStore {
    pub fn saves(&self) -> Vec<RecordedSave> {
        self.saves.lock().clone()
    }

    /// Waits for every call of `with_refresh_lock` so far.
    pub async fn lock_runs(&self) {
        let runs = self.lock_runs.lock().clone();
        futures::future::join_all(runs).await;
    }

    pub fn lock_run_count(&self) -> usize {
        self.lock_runs.lock().len()
    }

    /// Another process holds the lock until the returned function releases it.
    pub fn hold(&self) -> impl FnOnce() + use<> {
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        *self.held.lock() = Some(released.map(|_| ()).boxed().shared());
        move || {
            let _ = release.send(());
        }
    }

    pub fn is_locked(&self) -> bool {
        self.locked.load(Ordering::SeqCst)
    }
}

pub fn recording_store(lock_error: Option<McpOAuthError>) -> Arc<RecordingStore> {
    Arc::new(RecordingStore {
        memory: MemoryOAuthStateStore::new(),
        lock_error,
        saves: Mutex::default(),
        lock_runs: Mutex::default(),
        locked: Arc::default(),
        held: Mutex::default(),
    })
}

/// Follows the authorization URL like a browser, up to the redirect back to the application.
pub async fn authorize_in_browser(authorization_url: &str) -> String {
    let response = http().get(authorization_url).send().await.unwrap();
    response
        .headers()
        .get("location")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string()
}

/// `url.searchParams.get(name)` of a URL string.
pub fn query_param(url: &str, name: &str) -> Option<String> {
    search_param(&Url::parse(url).ok()?, name)
}
