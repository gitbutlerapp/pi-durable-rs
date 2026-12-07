//! Port of packages/mcp/src/oauth/callback.ts at upstream 867444aa6.
//!
//! Deviations:
//! - The server is hyper on a tokio listener. A fixed port is bound while no child starts
//!   (`pi_spawn::bind_tcp_listener`), so a child that is starting on another thread holds no copy of a socket that was
//!   on the port (Rust-only, PORTING.md, "Deviations from upstream"; upstream relies on Node running JavaScript on one
//!   thread). `close()` aborts the accept loop and with it every connection,
//!   as `closeAllConnections()` drops them upstream.
//! - `waitForCallback` registers the pending state at once, as upstream's promise executor does, and returns
//!   the future of its result. Its timer is a tokio task.
//! - `OAuthCallbackPage` is an enum: `Ok` is `{ ok: true }`, `Failed` is `{ ok: false, message, details }`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use http_body_util::Full;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio::task::{AbortHandle, JoinHandle, JoinSet};

use crate::oauth::errors::McpOAuthError;
use crate::oauth::flow::search_param;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OAuthCallback {
    pub code: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iss: Option<String>,
}

/// Outcome shown on the browser page after the redirect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OAuthCallbackPage {
    Ok,
    Failed {
        message: String,
        details: Option<String>,
    },
}

/// `renderPage(page)`.
pub type RenderPageFn = Arc<dyn Fn(&OAuthCallbackPage) -> String + Send + Sync>;

#[derive(Clone, Default)]
pub struct OAuthCallbackServerOptions {
    /// Address to listen on. Default: `127.0.0.1`.
    pub host: Option<String>,
    /// Host name in `redirect_url`, for example `localhost` for a client registered with it while
    /// listening on `127.0.0.1`. Default: `host`.
    pub redirect_host: Option<String>,
    pub port: Option<u16>,
    pub path: Option<String>,
    /// More paths that receive the callback, for example a server-specific path of a redirect URI.
    pub extra_paths: Option<Vec<String>>,
    pub timeout_ms: Option<u64>,
    /// Render the browser page as HTML. Default: a plain-text message.
    pub render_page: Option<RenderPageFn>,
}

fn plain_text(page: &OAuthCallbackPage) -> String {
    match page {
        OAuthCallbackPage::Ok => "Authorization complete. You may close this window.".to_string(),
        OAuthCallbackPage::Failed {
            message,
            details: Some(details),
        } if !details.is_empty() => format!("{message}\n\n{details}"),
        OAuthCallbackPage::Failed { message, .. } => message.clone(),
    }
}

type CallbackResult = Result<OAuthCallback, McpOAuthError>;

struct Pending {
    sender: oneshot::Sender<CallbackResult>,
    timer: AbortHandle,
    path: Option<String>,
}

struct Inner {
    redirect_url: String,
    paths: Vec<String>,
    timeout_ms: u64,
    render_page: Option<RenderPageFn>,
    pending: Mutex<HashMap<String, Pending>>,
}

pub struct OAuthCallbackServer {
    pub redirect_url: String,
    inner: Arc<Inner>,
    server: Mutex<Option<JoinHandle<()>>>,
}

struct Reply {
    status: u16,
    page: OAuthCallbackPage,
}

impl OAuthCallbackServer {
    pub async fn listen(
        options: OAuthCallbackServerOptions,
    ) -> Result<OAuthCallbackServer, McpOAuthError> {
        let host = options
            .host
            .clone()
            .unwrap_or_else(|| "127.0.0.1".to_string());
        let redirect_host = options
            .redirect_host
            .clone()
            .unwrap_or_else(|| host.clone());
        let path = options
            .path
            .clone()
            .unwrap_or_else(|| "/callback".to_string());
        let listener = pi_spawn::bind_tcp_listener(&host, options.port.unwrap_or(0))
            .await
            .map_err(McpOAuthError::other)?;
        let port = listener.local_addr().map_err(McpOAuthError::other)?.port();
        let redirect_url = format!(
            "http://{}:{port}{path}",
            if redirect_host.contains(':') {
                format!("[{redirect_host}]")
            } else {
                redirect_host
            }
        );
        let mut paths = vec![path];
        paths.extend(options.extra_paths.clone().unwrap_or_default());
        let inner = Arc::new(Inner {
            redirect_url: redirect_url.clone(),
            paths,
            timeout_ms: options.timeout_ms.unwrap_or(5 * 60_000),
            render_page: options.render_page.clone(),
            pending: Mutex::new(HashMap::new()),
        });
        let server_inner = inner.clone();
        let server = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                while connections.try_join_next().is_some() {}
                let inner = server_inner.clone();
                connections.spawn(async move {
                    let service =
                        service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                            let raw_url = request
                                .uri()
                                .path_and_query()
                                .map(|path| path.as_str().to_string())
                                .unwrap_or_else(|| "/".to_string());
                            let response = inner.respond(&raw_url);
                            async move { Ok::<_, Infallible>(response) }
                        });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Ok(OAuthCallbackServer {
            redirect_url,
            inner,
            server: Mutex::new(Some(server)),
        })
    }

    /// Wait for the authorization response with `state`. With `path`, a response on another path fails, so
    /// a server-specific redirect URI can tell authorization servers apart (RFC 9700 section 4.4.2.2).
    pub fn wait_for_callback(
        &self,
        state: &str,
        path: Option<&str>,
    ) -> Result<BoxFuture<'static, CallbackResult>, McpOAuthError> {
        let mut pending = self.inner.pending.lock();
        if pending.contains_key(state) {
            return Err(McpOAuthError::message("OAuth state is already pending"));
        }
        let (sender, receiver) = oneshot::channel();
        let inner = Arc::downgrade(&self.inner);
        let timer_state = state.to_string();
        let timeout = Duration::from_millis(self.inner.timeout_ms);
        let timer = tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            let entry = inner.pending.lock().remove(&timer_state);
            if let Some(entry) = entry {
                let _ = entry
                    .sender
                    .send(Err(McpOAuthError::message("OAuth callback timed out")));
            }
        })
        .abort_handle();
        pending.insert(
            state.to_string(),
            Pending {
                sender,
                timer,
                path: path.map(str::to_string),
            },
        );
        Ok(Box::pin(async move {
            receiver
                .await
                .unwrap_or_else(|_| Err(McpOAuthError::message("OAuth callback server closed")))
        }))
    }

    pub async fn close(&self) {
        let pending: Vec<Pending> = self
            .inner
            .pending
            .lock()
            .drain()
            .map(|(_, pending)| pending)
            .collect();
        for pending in pending {
            pending.timer.abort();
            let _ = pending
                .sender
                .send(Err(McpOAuthError::message("OAuth callback server closed")));
        }
        // close() only stops accepting new connections and calls back once every connection has ended. A
        // browser may keep a connection open that has not sent a request (a preconnect or a spare keep-alive
        // socket), and Node does not count it as idle. Waiting for it can take minutes. The callback page has
        // been sent by now, so drop them all.
        let server = self.server.lock().take();
        if let Some(server) = server {
            server.abort();
            let _ = server.await;
        }
    }
}

impl Drop for OAuthCallbackServer {
    fn drop(&mut self) {
        if let Some(server) = self.server.lock().take() {
            server.abort();
        }
    }
}

impl Inner {
    fn reply(&self, reply: Reply) -> hyper::Response<Full<Bytes>> {
        let builder = hyper::Response::builder().status(reply.status);
        let response = match &self.render_page {
            Some(render_page) => builder
                .header("content-type", "text/html; charset=utf-8")
                .header("cache-control", "no-store")
                .body(Full::new(Bytes::from(render_page(&reply.page)))),
            None => builder
                .header("content-type", "text/plain; charset=utf-8")
                .body(Full::new(Bytes::from(plain_text(&reply.page)))),
        };
        response.unwrap_or_default()
    }

    fn respond(&self, raw_url: &str) -> hyper::Response<Full<Bytes>> {
        let reply = self.handle(raw_url);
        self.reply(reply)
    }

    fn handle(&self, raw_url: &str) -> Reply {
        let failed = |status: u16, message: &str| Reply {
            status,
            page: OAuthCallbackPage::Failed {
                message: message.to_string(),
                details: None,
            },
        };
        let Ok(url) = url::Url::parse(&self.redirect_url).and_then(|base| base.join(raw_url))
        else {
            return failed(404, "Not found");
        };
        if !self.paths.iter().any(|path| path == url.path()) {
            return failed(404, "Not found");
        }
        let state = search_param(&url, "state").filter(|state| !state.is_empty());
        let pending = state
            .as_ref()
            .and_then(|state| self.pending.lock().remove(state));
        let (Some(state), Some(pending)) = (state, pending) else {
            return failed(400, "Invalid or expired OAuth state");
        };
        pending.timer.abort();
        if let Some(path) = &pending.path
            && url.path() != path
        {
            let _ = pending.sender.send(Err(McpOAuthError::message(
                "The authorization response arrived on another redirect URI",
            )));
            return failed(400, "Unexpected redirect URI");
        }
        if let Some(error) = search_param(&url, "error").filter(|error| !error.is_empty()) {
            let description = search_param(&url, "error_description").unwrap_or(error);
            let _ = pending
                .sender
                .send(Err(McpOAuthError::message(description.clone())));
            return Reply {
                status: 200,
                page: OAuthCallbackPage::Failed {
                    message: "Authorization failed. You may close this window.".to_string(),
                    details: Some(description),
                },
            };
        }
        let Some(code) = search_param(&url, "code").filter(|code| !code.is_empty()) else {
            let _ = pending.sender.send(Err(McpOAuthError::message(
                "OAuth callback did not include an authorization code",
            )));
            return failed(400, "Missing authorization code");
        };
        let iss = search_param(&url, "iss").filter(|iss| !iss.is_empty());
        let _ = pending.sender.send(Ok(OAuthCallback { code, state, iss }));
        Reply {
            status: 200,
            page: OAuthCallbackPage::Ok,
        }
    }
}
