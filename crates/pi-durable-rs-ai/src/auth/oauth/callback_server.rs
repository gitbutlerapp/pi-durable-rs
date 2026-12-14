//! Loopback OAuth redirect handler shared by the browser sign-in flows, and the adapter for an app that catches the
//! redirect itself (`AuthInteraction::catch_redirect`).
//!
//! - The server is hyper on a tokio listener. A port that is taken fails with the `io::Error` of kind
//!   `AddrInUse`. A fixed port is bound while no child starts (`pi_durable_rs_spawn::bind_tcp_listener`), so a child that is
//!   starting on another thread holds no copy of a socket that was on the port.
//! - `wait()` can be awaited any number of times; a rejection is shared, so each
//!   `wait()` returns an `AuthError` that wraps it (same message, `source()` is the original).
//! - Dropping the server closes it, since a dropped handle can no longer be waited on, cancelled or closed.
//! - `close()` drops the listener before it returns, so the port is free at once. Aborting the accept task alone
//!   frees it only when the runtime next runs that task.
//! - `close()` fires the `closing` signal every connection task waits on: a
//!   connection that has not sent a request is dropped at once, and one that has finishes the response it is writing
//!   and then closes, as hyper's `graceful_shutdown` does. Hyper writes the response only after the handler
//!   returns, so dropping such a connection could cut the page off.

use std::convert::Infallible;
use std::error::Error;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use url::Url;

use crate::auth::types::{
    AuthError, AuthPrompt, AuthPromptKind, AuthRedirectAccepts, AuthRedirectRequest,
    ProviderAuthInteraction, auth_error,
};
use crate::utils::oauth_page::{oauth_error_html, oauth_success_html};
use pi_durable_rs_js::abort::{AbortController, AbortListenerId, AbortOnDrop, AbortSignal};

/// `complete` of `OAuthCallbackServerOptions`: gets the code and the `redirect_uri` the token request repeats.
pub type OAuthCallbackCompleteFn<T> =
    Arc<dyn Fn(String, String) -> BoxFuture<'static, Result<T, AuthError>> + Send + Sync>;

pub struct OAuthCallbackServerOptions<T> {
    /// Provider name used on the browser page, for example `OpenAI`.
    pub provider_name: String,
    /// Address to listen on.
    pub host: String,
    /// Port to listen on; `0` picks a free port.
    pub port: u16,
    pub path: String,
    /// Host in `redirectUri` when it differs from `host`, for example `localhost`.
    pub redirect_host: Option<String>,
    /// Expected `state` parameter. Omit when the provider does not send one.
    pub state: Option<String>,
    /// Finishes the sign-in with the received code and the `redirect_uri` the token request repeats, before the
    /// browser page is sent, so the page can show exchange failures. Pass
    /// `Arc::new(|code, _redirect_uri| async move { Ok(code) }.boxed())` to exchange the code later.
    pub complete: OAuthCallbackCompleteFn<T>,
    pub signal: Option<AbortSignal>,
    pub timeout_ms: Option<u64>,
}

type SharedError = Arc<dyn Error + Send + Sync>;
type WaitResult<T> = Result<Option<T>, SharedError>;

struct State<T> {
    claimed: bool,
    settled: bool,
    result: Option<WaitResult<T>>,
    timer: Option<JoinHandle<()>>,
    abort_listener: Option<AbortListenerId>,
}

struct Inner<T> {
    provider_name: String,
    redirect_uri: String,
    expected_state: Option<String>,
    complete: OAuthCallbackCompleteFn<T>,
    signal: Option<AbortSignal>,
    state: Mutex<State<T>>,
    settled: Notify,
    /// The accept loop, or the task that waits for the app's redirect; `close()` aborts it.
    task: Mutex<Option<JoinHandle<()>>>,
    source: Source,
}

/// Where the redirect arrives.
enum Source {
    /// At the callback server's listener.
    Loopback(Arc<Loopback>),
    /// At the app, which catches it.
    App {
        /// Aborted once the wait settles or closes, so the app stops catching.
        stop: AbortController,
    },
}

/// A callback server's listener, shared by the accept task and `close()`.
struct Loopback {
    /// `close()` takes it out to stop listening.
    listener: Mutex<Option<TcpListener>>,
    /// Set by `close()`: every connection closes.
    closing: watch::Sender<bool>,
    /// The callback route.
    path: String,
}

impl<T> Inner<T> {
    fn finish(&self, result: WaitResult<T>) {
        {
            let mut state = self.state.lock();
            if state.settled {
                return;
            }
            state.settled = true;
            if let Some(timer) = state.timer.take() {
                timer.abort();
            }
            if let (Some(signal), Some(listener)) = (&self.signal, state.abort_listener.take()) {
                signal.remove_abort_listener(listener);
            }
            state.result = Some(result);
        }
        self.settled.notify_waiters();
        match &self.source {
            Source::Loopback(_) => {}
            Source::App { stop } => stop.abort(None),
        }
    }

    fn fail(&self, message: String) {
        self.finish(Err(Arc::new(crate::auth::types::AuthMessageError(message))));
    }

    fn abort_task(&self) {
        if let Some(task) = self.task.lock().take() {
            task.abort();
        }
    }
}

pub struct OAuthCallbackServer<T> {
    pub redirect_uri: String,
    inner: Arc<Inner<T>>,
}

impl<T: Clone> OAuthCallbackServer<T> {
    /// Resolves with the result of `complete`, or `undefined` after `cancel()`. Rejects when the provider
    /// redirects with an error, `complete` fails, the signal aborts, or the timeout elapses.
    pub async fn wait(&self) -> Result<Option<T>, AuthError> {
        loop {
            let notified = self.inner.settled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(result) = &self.inner.state.lock().result {
                return result.clone().map_err(|error| Box::new(error) as AuthError);
            }
            notified.await;
        }
    }
}

impl<T> OAuthCallbackServer<T> {
    /// Stop waiting for the browser unless a callback is already being completed.
    pub fn cancel(&self) {
        if !self.inner.state.lock().claimed {
            self.inner.finish(Ok(None));
        }
    }

    /// Stop waiting: a `wait()` that has not settled rejects. The callback server frees its port before this returns
    /// and drops its connections; for a redirect the app catches, the app stops catching.
    pub fn close(&self) {
        let inner = &self.inner;
        match &inner.source {
            Source::Loopback(loopback) => {
                inner.fail("OAuth callback server closed".into());
                drop(loopback.listener.lock().take());
                inner.abort_task();
                // Closing the listener only stops accepting new connections. A browser may keep a connection open
                // that has not sent a request (a preconnect or a spare keep-alive socket). It stays attached to
                // this server, so the callback of a later login on the same port can arrive here and fail with
                // "State mismatch.". The callback page has been sent by now, so drop them all.
                loopback.closing.send_replace(true);
            }
            Source::App { .. } => {
                let cancelled = inner.signal.as_ref().is_some_and(AbortSignal::aborted);
                let message = if cancelled {
                    "Login cancelled"
                } else {
                    "OAuth redirect closed"
                };
                inner.fail(message.into());
                inner.abort_task();
            }
        }
    }
}

impl<T> Drop for OAuthCallbackServer<T> {
    fn drop(&mut self) {
        self.close();
    }
}

fn send_page(status: u16, html: String) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(html)));
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    let headers = response.headers_mut();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(
        http::header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-store"),
    );
    response
}

fn search_param(url: &Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

async fn handle_request<T>(
    inner: Arc<Inner<T>>,
    path: &str,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let provider_name = &inner.provider_name;
    let target = request
        .uri()
        .path_and_query()
        .map(|path| path.as_str())
        .unwrap_or("/");
    let base = Url::parse("http://localhost").expect("a valid base URL");
    let Ok(url) = base.join(target) else {
        return send_page(404, oauth_error_html("Callback route not found.", None));
    };
    if request.method() != Method::GET || url.path() != path {
        return send_page(404, oauth_error_html("Callback route not found.", None));
    }
    if let Some(expected) = &inner.expected_state
        && search_param(&url, "state").as_ref() != Some(expected)
    {
        return send_page(400, oauth_error_html("State mismatch.", None));
    }
    // Claim the callback under the lock; the lock is never held across the `complete` await.
    let claimed = {
        let mut state = inner.state.lock();
        if state.claimed || state.settled {
            Err(send_page(
                409,
                oauth_error_html("This sign-in has already been handled.", None),
            ))
        } else if let Some(error) = search_param(&url, "error").filter(|error| !error.is_empty()) {
            Ok(Err(search_param(&url, "error_description").unwrap_or(error)))
        } else if let Some(code) = search_param(&url, "code").filter(|code| !code.is_empty()) {
            state.claimed = true;
            Ok(Ok(code))
        } else {
            Err(send_page(
                400,
                oauth_error_html("Missing authorization code.", None),
            ))
        }
    };
    let code = match claimed {
        Err(page) => return page,
        Ok(Err(description)) => {
            let page = send_page(
                400,
                oauth_error_html(
                    &format!("{provider_name} authorization failed."),
                    Some(&description),
                ),
            );
            inner.fail(format!(
                "{provider_name} authorization failed: {description}"
            ));
            return page;
        }
        Ok(Ok(code)) => code,
    };
    match (inner.complete)(code, inner.redirect_uri.clone()).await {
        Ok(value) => {
            let page = send_page(
                200,
                oauth_success_html(&format!(
                    "Signed in to {provider_name}. You may now close this page."
                )),
            );
            inner.finish(Ok(Some(value)));
            page
        }
        Err(failure) => {
            let page = send_page(
                502,
                oauth_error_html(
                    &format!("{provider_name} sign-in failed."),
                    Some(&failure.to_string()),
                ),
            );
            inner.finish(Err(Arc::from(failure)));
            page
        }
    }
}

async fn accept_loop<T: Send + 'static>(loopback: Arc<Loopback>, inner: Weak<Inner<T>>) {
    loop {
        let accepted = std::future::poll_fn(|cx| match loopback.listener.lock().as_ref() {
            Some(listener) => listener.poll_accept(cx).map(Some),
            None => Poll::Ready(None),
        })
        .await;
        let Some(accepted) = accepted else {
            return;
        };
        let Some(server) = inner.upgrade() else {
            return;
        };
        match accepted {
            Ok((stream, _)) => {
                let mut closing = loopback.closing.subscribe();
                let loopback = loopback.clone();
                tokio::spawn(async move {
                    // Whether the connection has sent a request: closing drops one that has not at once.
                    let requested = Arc::new(AtomicBool::new(false));
                    let service = service_fn({
                        let requested = requested.clone();
                        move |request| {
                            requested.store(true, Ordering::SeqCst);
                            let server = server.clone();
                            let loopback = loopback.clone();
                            async move {
                                Ok::<_, Infallible>(
                                    handle_request(server, &loopback.path, request).await,
                                )
                            }
                        }
                    });
                    let connection =
                        http1::Builder::new().serve_connection(TokioIo::new(stream), service);
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = connection.as_mut() => return,
                        _ = closing.wait_for(|closing| *closing) => {}
                    }
                    if !requested.load(Ordering::SeqCst) {
                        return;
                    }
                    // The response under way is written, then the connection closes.
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                });
            }
            Err(error) => server.finish(Err(Arc::new(error))),
        }
    }
}

pub async fn start_oauth_callback_server<T: Send + 'static>(
    options: OAuthCallbackServerOptions<T>,
) -> Result<OAuthCallbackServer<T>, AuthError> {
    let signal = options.signal.clone();
    if signal.as_ref().is_some_and(AbortSignal::aborted) {
        return Err(auth_error("Login cancelled"));
    }

    let listener = pi_durable_rs_spawn::bind_tcp_listener(&options.host, options.port).await?;
    let port = listener.local_addr()?.port();
    let loopback = Arc::new(Loopback {
        listener: Mutex::new(Some(listener)),
        closing: watch::channel(false).0,
        path: options.path.clone(),
    });
    let redirect_host = options.redirect_host.as_deref().unwrap_or(&options.host);
    let redirect_host = if redirect_host.contains(':') {
        format!("[{redirect_host}]")
    } else {
        redirect_host.to_owned()
    };
    let redirect_uri = format!("http://{redirect_host}:{port}{}", options.path);

    let inner = Arc::new(Inner {
        provider_name: options.provider_name.clone(),
        redirect_uri: redirect_uri.clone(),
        expected_state: options.state.clone(),
        complete: options.complete.clone(),
        signal: signal.clone(),
        state: Mutex::new(State {
            claimed: false,
            settled: false,
            result: None,
            timer: None,
            abort_listener: None,
        }),
        settled: Notify::new(),
        task: Mutex::new(None),
        source: Source::Loopback(loopback.clone()),
    });
    *inner.task.lock() = Some(tokio::spawn(accept_loop(loopback, Arc::downgrade(&inner))));

    if let Some(signal) = &signal {
        let weak = Arc::downgrade(&inner);
        let listener = signal.add_abort_listener(move || {
            if let Some(inner) = weak.upgrade() {
                inner.fail("Login cancelled".into());
            }
        });
        inner.state.lock().abort_listener = Some(listener);
    }
    if let Some(timeout_ms) = options.timeout_ms {
        let weak = Arc::downgrade(&inner);
        let provider_name = options.provider_name.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
            if let Some(inner) = weak.upgrade() {
                inner.fail(format!("{provider_name} sign-in timed out"));
            }
        });
        let mut state = inner.state.lock();
        if state.settled {
            timer.abort();
        } else {
            state.timer = Some(timer);
        }
    }
    Ok(OAuthCallbackServer {
        redirect_uri,
        inner,
    })
}

/// The options of [`catch_oauth_redirect_in_app`].
pub struct AppOAuthRedirectOptions<T> {
    /// Provider name used in error messages, for example `Radius`.
    pub provider_name: String,
    /// The addresses the provider accepts to send the browser back to; the app picks one of them.
    pub accepts: AuthRedirectAccepts,
    /// Expected `state` parameter. Omit when the provider does not send one.
    pub state: Option<String>,
    /// As the callback server's `complete`, with the app's redirect URI.
    pub complete: OAuthCallbackCompleteFn<T>,
}

/// Ask the app to catch the browser's redirect (`AuthInteraction::catch_redirect`). Resolves `None` when the app has
/// no catcher or cannot catch this request; the flow then starts its own callback server. The result behaves as a
/// callback server, so `wait_for_callback_or_manual_input` races it against the pasted redirect URL. The request's
/// signal aborts once the flow no longer waits: the redirect was handled, the code was pasted, or the login ended.
pub async fn catch_oauth_redirect_in_app<T: Send + 'static>(
    interaction: &ProviderAuthInteraction,
    options: AppOAuthRedirectOptions<T>,
) -> Result<Option<OAuthCallbackServer<T>>, AuthError> {
    let Some(catch_redirect) = &interaction.catch_redirect else {
        return Ok(None);
    };
    let stop = AbortController::new();
    let signal = AbortSignal::any(&[interaction.signal.clone(), stop.signal().clone()]);
    let request = AuthRedirectRequest {
        accepts: options.accepts,
        state: options.state.clone(),
        signal,
    };
    let Some(redirect) = catch_redirect(request).await? else {
        stop.abort(None);
        return Ok(None);
    };

    let inner = Arc::new(Inner {
        provider_name: options.provider_name,
        redirect_uri: redirect.uri.clone(),
        expected_state: options.state,
        complete: options.complete,
        signal: Some(interaction.signal.clone()),
        state: Mutex::new(State {
            claimed: false,
            settled: false,
            result: None,
            timer: None,
            abort_listener: None,
        }),
        settled: Notify::new(),
        task: Mutex::new(None),
        source: Source::App { stop },
    });
    let weak = Arc::downgrade(&inner);
    let listener = interaction.signal.add_abort_listener_or_run(move || {
        if let Some(inner) = weak.upgrade() {
            inner.fail("Login cancelled".into());
        }
    });
    inner.state.lock().abort_listener = listener;

    let weak = Arc::downgrade(&inner);
    let caught = tokio::spawn(async move {
        let address = redirect.wait().await;
        let Some(inner) = weak.upgrade() else {
            return;
        };
        let address = match address {
            Ok(address) => address,
            Err(error) => return inner.finish(Err(Arc::from(error))),
        };
        {
            let mut state = inner.state.lock();
            if state.settled {
                return;
            }
            state.claimed = true;
        }
        let code = authorization_code_from_redirect(
            &address,
            &inner.provider_name,
            inner.expected_state.as_deref(),
        );
        let result = match code {
            Ok(code) => (inner.complete)(code, inner.redirect_uri.clone()).await,
            Err(error) => Err(error),
        };
        inner.finish(result.map(Some).map_err(Arc::from));
    });
    *inner.task.lock() = Some(caught);

    Ok(Some(OAuthCallbackServer {
        redirect_uri: inner.redirect_uri.clone(),
        inner,
    }))
}

/// The authorization code in the address the browser was sent back to, caught by the app or pasted by the user.
/// Fails when the address carries another `state` than `state` (when given), the provider's `error`, or no code.
pub fn authorization_code_from_redirect(
    address: &str,
    provider_name: &str,
    state: Option<&str>,
) -> Result<String, AuthError> {
    let Ok(url) = Url::parse(pi_durable_rs_js::trim(address)) else {
        return Err(auth_error(
            "Expected the full address from the browser's address bar",
        ));
    };
    if let Some(state) = state
        && search_param(&url, "state").as_deref() != Some(state)
    {
        return Err(auth_error("State mismatch"));
    }
    if let Some(error) = search_param(&url, "error").filter(|error| !error.is_empty()) {
        let description = search_param(&url, "error_description").unwrap_or(error);
        return Err(auth_error(format!(
            "{provider_name} authorization failed: {description}"
        )));
    }
    match search_param(&url, "code").filter(|code| !code.is_empty()) {
        Some(code) => Ok(code),
        None => Err(auth_error("Missing authorization code")),
    }
}

/// The `prompt` argument of `wait_for_callback_or_manual_input`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManualInputPrompt {
    pub message: String,
    pub placeholder: String,
}

/// What `wait_for_callback_or_manual_input` resolves with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallbackOrManualInput<T> {
    Callback { value: T },
    Manual { input: String },
}

/// Wait for the browser callback, or for the user to paste the code or redirect URL when the browser
/// cannot reach the loopback server (for example over SSH). Without a callback server only the manual
/// prompt is used.
pub async fn wait_for_callback_or_manual_input<T: Clone>(
    interaction: &ProviderAuthInteraction,
    callback: Option<&OAuthCallbackServer<T>>,
    prompt: ManualInputPrompt,
) -> Result<CallbackOrManualInput<T>, AuthError> {
    // Aborts the manual prompt when the wait ends or is dropped.
    let manual_abort = AbortOnDrop::new();
    let manual = interaction.prompt(AuthPrompt {
        signal: Some(manual_abort.signal().clone()),
        kind: AuthPromptKind::ManualCode {
            message: prompt.message,
            placeholder: Some(prompt.placeholder),
        },
    });
    tokio::pin!(manual);
    let Some(callback) = callback else {
        let input = manual.await?;
        return Ok(CallbackOrManualInput::Manual { input });
    };

    let mut manual_result: Option<Result<String, AuthError>> = None;
    let wait = callback.wait();
    tokio::pin!(wait);
    let value = loop {
        tokio::select! {
            result = &mut manual, if manual_result.is_none() => {
                callback.cancel();
                manual_result = Some(result);
            }
            value = &mut wait => break value?,
        }
    };
    let manual_input = match manual_result {
        Some(Err(error)) => return Err(error),
        Some(Ok(input)) => Some(input),
        None => None,
    };
    if let Some(value) = value {
        return Ok(CallbackOrManualInput::Callback { value });
    }
    let input = match manual_input {
        Some(input) => input,
        None => manual.await?,
    };
    Ok(CallbackOrManualInput::Manual { input })
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[tokio::test]
    async fn close_frees_the_port_before_it_returns() {
        let server = start_oauth_callback_server(OAuthCallbackServerOptions {
            provider_name: "Test".into(),
            host: "127.0.0.1".into(),
            port: 0,
            path: "/callback".into(),
            redirect_host: None,
            state: None,
            complete: Arc::new(|code, _| async move { Ok(code) }.boxed()),
            signal: None,
            timeout_ms: None,
        })
        .await
        .unwrap();
        let port = Url::parse(&server.redirect_uri).unwrap().port().unwrap();
        server.close();
        // No await between close() and bind, so the accept task has not run since.
        std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    }

    #[tokio::test]
    async fn dropping_the_wait_aborts_the_manual_prompt() {
        let manual_signal: Arc<Mutex<Option<AbortSignal>>> = Arc::new(Mutex::new(None));
        let seen = manual_signal.clone();
        let interaction = ProviderAuthInteraction {
            signal: pi_durable_rs_js::abort::AbortController::new()
                .signal()
                .clone(),
            prompt: Arc::new(move |prompt: AuthPrompt| {
                *seen.lock() = prompt.signal.clone();
                futures::future::pending().boxed()
            }),
            notify: Arc::new(|_| {}),
            catch_redirect: None,
        };
        let wait = wait_for_callback_or_manual_input::<String>(
            &interaction,
            None,
            ManualInputPrompt {
                message: "paste".into(),
                placeholder: "http://localhost/callback".into(),
            },
        );
        // The wait never completes: the prompt stays pending. The timeout drops it after its first poll.
        let timed_out = tokio::time::timeout(Duration::from_millis(10), wait).await;
        assert!(timed_out.is_err());
        let signal = manual_signal
            .lock()
            .clone()
            .expect("the prompt got a signal");
        assert!(signal.aborted());
    }
}
