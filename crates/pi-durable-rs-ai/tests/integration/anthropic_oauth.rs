//! `stub_global_fetch` installs a fake that sees each `reqwest::Request` the flow sends. Every case takes a lock first,
//! so the cases that bind port 53692 never overlap. `native_fetch` is a reqwest client of the test's own.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs_ai::auth::oauth::anthropic::anthropic_oauth;
use pi_durable_rs_ai::auth::types::{
    AuthEvent, AuthPrompt, AuthPromptFn, AuthPromptKind, OAuthCredential, ProviderAuthInteraction,
    auth_error,
};
use pi_durable_rs_ai::types::{FetchFunction, stub_global_fetch};
use pi_durable_rs_js::abort::{AbortController, AbortSignal};
use serde_json::{Value, json};

fn never_aborted_signal() -> AbortSignal {
    AbortController::new().signal().clone()
}

/// One case of this file at a time.
static SEQUENTIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn json_response(body: Value, status: u16) -> reqwest::Response {
    http::Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(pi_durable_rs_js::stringify(&body))
        .unwrap()
        .into()
}

fn get_url(request: &reqwest::Request) -> String {
    request.url().to_string()
}

fn get_json_body(request: &reqwest::Request) -> Value {
    let body = request
        .body()
        .and_then(|body| body.as_bytes())
        .expect("Expected string request body");
    serde_json::from_slice(body).unwrap()
}

fn body_text(body: &Value, key: &str) -> Option<String> {
    body.get(key).and_then(Value::as_str).map(str::to_owned)
}

/// A fetch stub that counts its calls.
fn fetch_mock(
    calls: &Arc<AtomicUsize>,
    respond: impl Fn(&reqwest::Request) -> reqwest::Response + Send + Sync + 'static,
) -> FetchFunction {
    let calls = calls.clone();
    let respond = Arc::new(respond);
    Arc::new(move |request| {
        calls.fetch_add(1, Ordering::SeqCst);
        let response = respond(&request);
        async move { Ok(response) }.boxed()
    })
}

fn interaction(
    notify: impl Fn(AuthEvent) + Send + Sync + 'static,
    prompt: AuthPromptFn,
) -> ProviderAuthInteraction {
    ProviderAuthInteraction {
        signal: never_aborted_signal(),
        prompt,
        notify: Arc::new(notify),
        catch_redirect: None,
    }
}

fn search_param(url: &str, name: &str) -> Option<String> {
    url::Url::parse(url)
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn auth_url_recorder(auth_url: &Arc<Mutex<String>>) -> impl Fn(AuthEvent) + Send + Sync + 'static {
    let auth_url = auth_url.clone();
    move |event| {
        if let AuthEvent::AuthUrl { url, .. } = event {
            *auth_url.lock() = url;
        }
    }
}

fn token_response(access: &str, refresh: &str) -> reqwest::Response {
    json_response(
        json!({ "access_token": access, "refresh_token": refresh, "expires_in": 3600 }),
        200,
    )
}

mod anthropic_oauth {
    use super::*;

    #[tokio::test]
    async fn keeps_the_localhost_redirect_uri_for_manual_callback_login() {
        let _sequential = SEQUENTIAL.lock().await;
        let auth_url = Arc::new(Mutex::new(String::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        let fetch_auth_url = auth_url.clone();
        let _stub = stub_global_fetch(fetch_mock(&calls, move |request| {
            assert_eq!(
                get_url(request),
                "https://platform.claude.com/v1/oauth/token"
            );
            assert_eq!(request.method(), reqwest::Method::POST);
            let body = get_json_body(request);
            assert_eq!(
                body_text(&body, "grant_type").as_deref(),
                Some("authorization_code")
            );
            assert_eq!(body_text(&body, "code").as_deref(), Some("manual-code"));
            // The callback port is 53692 unless another socket holds it, such as another test process's: compare
            // with the redirect_uri the auth URL announced.
            let redirect_uri = body_text(&body, "redirect_uri").unwrap_or_default();
            assert_eq!(
                Some(redirect_uri.clone()),
                search_param(&fetch_auth_url.lock(), "redirect_uri")
            );
            assert!(
                regex::Regex::new(r"^http://localhost:\d+/callback$")
                    .unwrap()
                    .is_match(&redirect_uri),
                "{redirect_uri}"
            );
            token_response("access-token", "refresh-token")
        }));

        let prompt_auth_url = auth_url.clone();
        let credentials = anthropic_oauth()
            .login(
                interaction(
                    auth_url_recorder(&auth_url),
                    Arc::new(move |prompt: AuthPrompt| {
                        let auth_url = prompt_auth_url.lock().clone();
                        async move {
                            match prompt.kind {
                                AuthPromptKind::Select { .. } => Ok("browser".to_owned()),
                                AuthPromptKind::ManualCode { .. } => {
                                    let (Some(state), Some(redirect_uri)) = (
                                        search_param(&auth_url, "state"),
                                        search_param(&auth_url, "redirect_uri"),
                                    ) else {
                                        return Err(auth_error(
                                            "Missing OAuth state or redirect_uri in auth URL",
                                        ));
                                    };
                                    Ok(format!("{redirect_uri}?code=manual-code&state={state}"))
                                }
                                other => Err(auth_error(format!("Unexpected prompt: {other:?}"))),
                            }
                        }
                        .boxed()
                    }),
                ),
                None,
            )
            .await
            .unwrap();

        assert_eq!(credentials.access, "access-token");
        assert_eq!(credentials.refresh, "refresh-token");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn offers_browser_login_first_as_the_default_and_an_app_ignoring_it_uses_the_selected_copy_code_flow()
     {
        let _sequential = SEQUENTIAL.lock().await;
        let select_prompts = Arc::new(Mutex::new(Vec::<Value>::new()));
        let auth_url = Arc::new(Mutex::new(String::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        let fetch_auth_url = auth_url.clone();
        let _stub = stub_global_fetch(fetch_mock(&calls, move |request| {
            assert_eq!(
                get_url(request),
                "https://platform.claude.com/v1/oauth/token"
            );
            let body = get_json_body(request);
            assert_eq!(
                body_text(&body, "grant_type").as_deref(),
                Some("authorization_code")
            );
            assert_eq!(body_text(&body, "code").as_deref(), Some("copied-code"));
            assert_eq!(
                body_text(&body, "state"),
                search_param(&fetch_auth_url.lock(), "state")
            );
            assert_eq!(
                body_text(&body, "redirect_uri").as_deref(),
                Some("https://platform.claude.com/oauth/code/callback")
            );
            token_response("access-token", "refresh-token")
        }));

        let prompt_auth_url = auth_url.clone();
        let prompt_selects = select_prompts.clone();
        let credentials = anthropic_oauth()
            .login(
                interaction(
                    auth_url_recorder(&auth_url),
                    Arc::new(move |prompt: AuthPrompt| {
                        let auth_url = prompt_auth_url.lock().clone();
                        let select_prompts = prompt_selects.clone();
                        async move {
                            match prompt.kind {
                                kind @ AuthPromptKind::Select { .. } => {
                                    select_prompts
                                        .lock()
                                        .push(serde_json::to_value(&kind).unwrap());
                                    Ok("copy_code".to_owned())
                                }
                                AuthPromptKind::ManualCode { .. } => Ok(format!(
                                    "copied-code#{}",
                                    search_param(&auth_url, "state").unwrap_or_default()
                                )),
                                other => Err(auth_error(format!("Unexpected prompt: {other:?}"))),
                            }
                        }
                        .boxed()
                    }),
                ),
                None,
            )
            .await
            .unwrap();

        assert_eq!(credentials.access, "access-token");
        assert_eq!(credentials.refresh, "refresh-token");
        assert_eq!(
            search_param(&auth_url.lock(), "redirect_uri").as_deref(),
            Some("https://platform.claude.com/oauth/code/callback")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *select_prompts.lock(),
            vec![json!({
                "type": "select",
                "message": "Select Anthropic login method:",
                "options": [
                    { "id": "browser", "label": "Browser login (default)" },
                    { "id": "copy_code", "label": "Copy code login (headless)" },
                ],
                "default": "browser",
            })]
        );
    }

    #[tokio::test]
    async fn cancels_when_anthropic_login_method_selection_is_cancelled() {
        let _sequential = SEQUENTIAL.lock().await;
        let error = anthropic_oauth()
            .login(
                interaction(
                    |_| {},
                    Arc::new(|_| async { Err(auth_error("Login cancelled")) }.boxed()),
                ),
                None,
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Login cancelled"), "{error}");
    }

    #[tokio::test]
    async fn omits_scope_from_refresh_token_requests() {
        let _sequential = SEQUENTIAL.lock().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let _stub = stub_global_fetch(fetch_mock(&calls, |request| {
            assert_eq!(
                get_url(request),
                "https://platform.claude.com/v1/oauth/token"
            );
            assert_eq!(request.method(), reqwest::Method::POST);
            let body = get_json_body(request);
            assert_eq!(
                body_text(&body, "grant_type").as_deref(),
                Some("refresh_token")
            );
            assert!(body_text(&body, "client_id").is_some_and(|id| !id.is_empty()));
            assert_eq!(
                body_text(&body, "refresh_token").as_deref(),
                Some("refresh-token")
            );
            assert!(body.get("scope").is_none());
            token_response("new-access-token", "new-refresh-token")
        }));

        let credentials = anthropic_oauth()
            .refresh(
                OAuthCredential {
                    access: "old-access-token".into(),
                    refresh: "refresh-token".into(),
                    expires: 0.0,
                    ..OAuthCredential::default()
                },
                never_aborted_signal(),
            )
            .await
            .unwrap();

        assert_eq!(credentials.access, "new-access-token");
        assert_eq!(credentials.refresh, "new-refresh-token");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn anthropicoauth_login_resolves_through_the_manual_code_prompt_and_aborts_it_after_settling()
     {
        let _sequential = SEQUENTIAL.lock().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let fetch: FetchFunction = Arc::new(move |request| {
            calls.fetch_add(1, Ordering::SeqCst);
            let url = get_url(&request);
            async move {
                if url.contains("/oauth/token") {
                    return Ok(token_response("access", "refresh"));
                }
                Err(auth_error(format!("Unexpected fetch: {url}")))
            }
            .boxed()
        });
        let _stub = stub_global_fetch(fetch);

        let events = Arc::new(Mutex::new(Vec::<AuthEvent>::new()));
        let prompts = Arc::new(Mutex::new(Vec::<AuthPromptKind>::new()));
        let manual_signal = Arc::new(Mutex::new(None::<AbortSignal>));

        let notify_events = events.clone();
        let prompt_list = prompts.clone();
        let prompt_signal = manual_signal.clone();
        let credential = anthropic_oauth()
            .login(
                interaction(
                    move |event| notify_events.lock().push(event),
                    Arc::new(move |prompt: AuthPrompt| {
                        prompt_list.lock().push(prompt.kind.clone());
                        let result = match prompt.kind {
                            AuthPromptKind::Select { .. } => Ok("browser".to_owned()),
                            AuthPromptKind::ManualCode { .. } => {
                                *prompt_signal.lock() = prompt.signal;
                                Ok("the-code".to_owned())
                            }
                            other => Err(auth_error(format!("Unexpected prompt: {other:?}"))),
                        };
                        async move { result }.boxed()
                    }),
                ),
                None,
            )
            .await
            .unwrap();

        // `credential.type` is "oauth": the flow returns an `OAuthCredential`.
        assert_eq!(credential.access, "access");
        assert!(
            events
                .lock()
                .iter()
                .any(|event| matches!(event, AuthEvent::AuthUrl { .. }))
        );
        assert!(
            prompts
                .lock()
                .iter()
                .any(|prompt| matches!(prompt, AuthPromptKind::ManualCode { .. }))
        );
        // the prompt's signal is aborted once login settles, so UIs can dismiss it
        assert_eq!(
            manual_signal.lock().as_ref().map(AbortSignal::aborted),
            Some(true)
        );
    }

    #[tokio::test]
    async fn completes_login_through_the_browser_callback_and_shows_the_sign_in_page() {
        let _sequential = SEQUENTIAL.lock().await;
        let login = login_through_browser_callback().await;

        assert_eq!(login.credential.access, "access");
        assert_eq!(login.exchanged_code.as_deref(), Some("browser-code"));
        assert_eq!(
            login.exchanged_redirect_uri.as_deref(),
            Some(login.redirect_uri.as_str())
        );
        assert_eq!(login.page_status, Some(200));
        assert!(
            login
                .page_text
                .as_deref()
                .unwrap_or_default()
                .contains("Signed in to Anthropic."),
            "{:?}",
            login.page_text
        );
    }

    // #10571
    #[tokio::test]
    async fn falls_back_to_a_free_callback_port_when_the_preferred_port_cannot_be_bound() {
        let _sequential = SEQUENTIAL.lock().await;
        let blocker = listen(53692).await;
        let login = login_through_browser_callback().await;
        let redirect_uri = url::Url::parse(&login.redirect_uri).unwrap();

        assert_eq!(redirect_uri.host_str(), Some("localhost"));
        assert_eq!(redirect_uri.path(), "/callback");
        assert_ne!(redirect_uri.port(), Some(53692));
        assert_eq!(login.credential.access, "access");
        assert_eq!(
            login.exchanged_redirect_uri.as_deref(),
            Some(login.redirect_uri.as_str())
        );
        assert_eq!(login.page_status, Some(200));
        drop(blocker);
    }
}

/// Occupies `port`. Other test processes on this machine may run this file at the same time and hold the port
/// already, which blocks it just as well, so a taken port is not an error here.
async fn listen(port: u16) -> Option<tokio::net::TcpListener> {
    tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .ok()
}

struct BrowserCallbackLogin {
    credential: OAuthCredential,
    redirect_uri: String,
    exchanged_code: Option<String>,
    exchanged_redirect_uri: Option<String>,
    page_status: Option<u16>,
    page_text: Option<String>,
}

async fn login_through_browser_callback() -> BrowserCallbackLogin {
    let exchanged = Arc::new(Mutex::new((None::<String>, None::<String>)));
    let fetch_exchanged = exchanged.clone();
    let native_fetch = reqwest::Client::builder().no_proxy().build().unwrap();
    let stub_native_fetch = native_fetch.clone();
    let _stub = stub_global_fetch(Arc::new(move |request| {
        if get_url(&request) != "https://platform.claude.com/v1/oauth/token" {
            let native_fetch = stub_native_fetch.clone();
            return async move { Ok(native_fetch.execute(request).await?) }.boxed();
        }
        let body = get_json_body(&request);
        *fetch_exchanged.lock() = (body_text(&body, "code"), body_text(&body, "redirect_uri"));
        async { Ok(token_response("access", "refresh")) }.boxed()
    }));

    let redirect_uri = Arc::new(Mutex::new(String::new()));
    type CallbackPage = tokio::task::JoinHandle<Result<(u16, String), reqwest::Error>>;
    let callback_page = Arc::new(Mutex::new(None::<CallbackPage>));
    let notify_redirect_uri = redirect_uri.clone();
    let notify_callback_page = callback_page.clone();
    let credential = anthropic_oauth()
        .login(
            interaction(
                move |event| {
                    let AuthEvent::AuthUrl { url, .. } = event else {
                        return;
                    };
                    let uri = search_param(&url, "redirect_uri").unwrap_or_default();
                    *notify_redirect_uri.lock() = uri.clone();
                    let mut callback_url = url::Url::parse(&uri).unwrap();
                    callback_url.set_host(Some("127.0.0.1")).unwrap();
                    let search = url::form_urlencoded::Serializer::new(String::new())
                        .append_pair("code", "browser-code")
                        .append_pair("state", &search_param(&url, "state").unwrap_or_default())
                        .finish();
                    callback_url.set_query(Some(&search));
                    let native_fetch = native_fetch.clone();
                    *notify_callback_page.lock() = Some(tokio::spawn(async move {
                        let page = native_fetch.get(callback_url).send().await?;
                        let status = page.status().as_u16();
                        Ok((status, page.text().await?))
                    }));
                },
                Arc::new(|prompt: AuthPrompt| {
                    async move {
                        if let AuthPromptKind::Select { .. } = prompt.kind {
                            return Ok("browser".to_owned());
                        }
                        match prompt.signal {
                            Some(signal) => signal.wait().await,
                            None => std::future::pending().await,
                        }
                        Err(auth_error("aborted"))
                    }
                    .boxed()
                }),
            ),
            None,
        )
        .await
        .unwrap();
    let page_task = callback_page.lock().take();
    let page = match page_task {
        Some(page) => Some(page.await.unwrap().unwrap()),
        None => None,
    };
    let (exchanged_code, exchanged_redirect_uri) = exchanged.lock().clone();
    let redirect_uri = redirect_uri.lock().clone();
    BrowserCallbackLogin {
        credential,
        redirect_uri,
        exchanged_code,
        exchanged_redirect_uri,
        page_status: page.as_ref().map(|(status, _)| *status),
        page_text: page.map(|(_, text)| text),
    }
}
