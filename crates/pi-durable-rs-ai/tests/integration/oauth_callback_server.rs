//! `native_fetch` is a reqwest client without proxies. Each server closes when the test drops it. The cases that send
//! requests hold the target's environment lock (`crate::env_lock`): reqwest resolves `localhost` with `getaddrinfo`,
//! which reads the C environment that other modules change.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs_ai::auth::oauth::callback_server::{
    CallbackOrManualInput, ManualInputPrompt, OAuthCallbackServer, OAuthCallbackServerOptions,
    start_oauth_callback_server, wait_for_callback_or_manual_input,
};
use pi_durable_rs_ai::auth::types::{AuthError, AuthPrompt, ProviderAuthInteraction, auth_error};
use pi_durable_rs_js::abort::{AbortController, AbortSignal};

async fn native_fetch(url: &str) -> reqwest::Response {
    client().get(url).send().await.unwrap()
}

fn client() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

fn callback_url(redirect_uri: &str, params: &[(&str, &str)]) -> String {
    let mut url = url::Url::parse(redirect_uri).unwrap();
    for (key, value) in params {
        url.query_pairs_mut().append_pair(key, value);
    }
    url.to_string()
}

struct Page {
    status: u16,
    content_type: Option<String>,
    body: String,
}

async fn page(response: reqwest::Response) -> Page {
    Page {
        status: response.status().as_u16(),
        content_type: response
            .headers()
            .get("content-type")
            .map(|value| value.to_str().unwrap().to_owned()),
        body: response.text().await.unwrap(),
    }
}

type PromptFn =
    Arc<dyn Fn(AuthPrompt) -> BoxFuture<'static, Result<String, AuthError>> + Send + Sync>;

fn interaction(prompt: PromptFn, signal: Option<AbortSignal>) -> ProviderAuthInteraction {
    ProviderAuthInteraction {
        signal: signal.unwrap_or_else(|| AbortController::new().signal().clone()),
        notify: Arc::new(|_| {}),
        prompt,
        catch_redirect: None,
    }
}

type OnPrompt = Arc<dyn Fn(&AuthPrompt) + Send + Sync>;

/// A manual prompt that stays open until its signal aborts.
fn pending_prompt(on_prompt: Option<OnPrompt>) -> PromptFn {
    Arc::new(move |prompt: AuthPrompt| {
        if let Some(on_prompt) = &on_prompt {
            on_prompt(&prompt);
        }
        async move {
            match prompt.signal {
                Some(signal) => {
                    signal.wait().await;
                    Err(auth_error("prompt aborted"))
                }
                None => std::future::pending().await,
            }
        }
        .boxed()
    })
}

fn returning(input: &'static str) -> PromptFn {
    Arc::new(move |_| async move { Ok(input.to_owned()) }.boxed())
}

fn identity_options() -> OAuthCallbackServerOptions<String> {
    OAuthCallbackServerOptions {
        provider_name: "Example".into(),
        host: "127.0.0.1".into(),
        port: 0,
        path: "/callback".into(),
        redirect_host: None,
        state: None,
        complete: Arc::new(|code, _| async move { Ok(code) }.boxed()),
        signal: None,
        timeout_ms: None,
    }
}

mod oauth_callback_server {
    use super::*;

    fn options() -> OAuthCallbackServerOptions<String> {
        OAuthCallbackServerOptions {
            state: Some("expected-state".into()),
            complete: Arc::new(|code, _| async move { Ok(format!("completed:{code}")) }.boxed()),
            ..identity_options()
        }
    }

    async fn start(options: OAuthCallbackServerOptions<String>) -> OAuthCallbackServer<String> {
        start_oauth_callback_server(options).await.unwrap()
    }

    #[tokio::test]
    async fn ignores_stray_requests_and_resolves_with_the_completed_code() {
        let _env = crate::env_lock::lock_env_async().await;
        let server = start(options()).await;
        assert!(
            regex::Regex::new(r"^http://127\.0\.0\.1:\d+/callback$")
                .unwrap()
                .is_match(&server.redirect_uri)
        );

        let other = url::Url::parse(&server.redirect_uri)
            .unwrap()
            .join("/other")
            .unwrap();
        let wrong_path = page(native_fetch(other.as_str()).await).await;
        assert_eq!(wrong_path.status, 404);
        let wrong_state = page(
            native_fetch(&callback_url(
                &server.redirect_uri,
                &[("code", "c"), ("state", "other")],
            ))
            .await,
        )
        .await;
        assert_eq!(wrong_state.status, 400);
        assert_eq!(
            wrong_state.content_type.as_deref(),
            Some("text/html; charset=utf-8")
        );
        assert!(wrong_state.body.contains("State mismatch."));
        let post = client()
            .post(callback_url(
                &server.redirect_uri,
                &[("code", "c"), ("state", "expected-state")],
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(post.status().as_u16(), 404);
        let missing_code = page(
            native_fetch(&callback_url(
                &server.redirect_uri,
                &[("state", "expected-state")],
            ))
            .await,
        )
        .await;
        assert_eq!(missing_code.status, 400);

        let success = page(
            native_fetch(&callback_url(
                &server.redirect_uri,
                &[("code", "the-code"), ("state", "expected-state")],
            ))
            .await,
        )
        .await;
        assert_eq!(success.status, 200);
        assert_eq!(
            success.content_type.as_deref(),
            Some("text/html; charset=utf-8")
        );
        assert!(success.body.contains("Authentication successful"));
        assert!(success.body.contains("Signed in to Example."));
        assert!(success.body.contains(r##"fill="#F09082""##));
        assert!(success.body.contains(r##"fill="#4D9ABF""##));
        assert!(success.body.contains(r##"fill="#F1BE58""##));
        assert_eq!(
            server.wait().await.unwrap().as_deref(),
            Some("completed:the-code")
        );
    }

    #[tokio::test]
    async fn uses_the_redirect_host_and_skips_the_state_check_when_none_is_expected() {
        let _env = crate::env_lock::lock_env_async().await;
        let server = start(OAuthCallbackServerOptions {
            redirect_host: Some("localhost".into()),
            state: None,
            ..options()
        })
        .await;
        assert!(
            regex::Regex::new(r"^http://localhost:\d+/callback$")
                .unwrap()
                .is_match(&server.redirect_uri)
        );
        let response =
            native_fetch(&callback_url(&server.redirect_uri, &[("code", "no-state")])).await;
        assert_eq!(response.status().as_u16(), 200);
        assert_eq!(
            server.wait().await.unwrap().as_deref(),
            Some("completed:no-state")
        );
    }

    #[tokio::test]
    async fn shows_completion_failures_on_the_page_and_rejects_the_wait() {
        let _env = crate::env_lock::lock_env_async().await;
        let server = start(OAuthCallbackServerOptions {
            complete: Arc::new(|_, _| async { Err(auth_error("token exchange failed")) }.boxed()),
            ..options()
        })
        .await;
        let failure = page(
            native_fetch(&callback_url(
                &server.redirect_uri,
                &[("code", "c"), ("state", "expected-state")],
            ))
            .await,
        )
        .await;
        assert_eq!(failure.status, 502);
        assert!(failure.body.contains("Example sign-in failed."));
        assert!(failure.body.contains("token exchange failed"));
        let error = server.wait().await.unwrap_err();
        assert!(error.to_string().contains("token exchange failed"));
    }

    #[tokio::test]
    async fn rejects_the_wait_when_the_provider_redirects_with_an_error() {
        let _env = crate::env_lock::lock_env_async().await;
        let server = start(options()).await;
        let failure = page(
            native_fetch(&callback_url(
                &server.redirect_uri,
                &[
                    ("error", "access_denied"),
                    ("error_description", "User denied access"),
                    ("state", "expected-state"),
                ],
            ))
            .await,
        )
        .await;
        assert_eq!(failure.status, 400);
        assert!(failure.body.contains("User denied access"));
        let error = server.wait().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Example authorization failed: User denied access")
        );
    }

    #[tokio::test]
    async fn completes_only_the_first_callback() {
        let _env = crate::env_lock::lock_env_async().await;
        let finish_exchange: Arc<Mutex<Option<tokio::sync::oneshot::Sender<String>>>> =
            Arc::new(Mutex::new(None));
        let slot = finish_exchange.clone();
        let server = start(OAuthCallbackServerOptions {
            complete: Arc::new(move |_, _| {
                let (resolve, value) = tokio::sync::oneshot::channel();
                *slot.lock() = Some(resolve);
                async move { Ok(value.await.unwrap()) }.boxed()
            }),
            ..options()
        })
        .await;
        let url = callback_url(
            &server.redirect_uri,
            &[("code", "c"), ("state", "expected-state")],
        );
        let first = tokio::spawn({
            let url = url.clone();
            async move { native_fetch(&url).await.status().as_u16() }
        });
        while finish_exchange.lock().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let second = native_fetch(&url).await;
        assert_eq!(second.status().as_u16(), 409);
        // A claimed callback keeps completing even when the caller switches to manual input.
        server.cancel();
        finish_exchange
            .lock()
            .take()
            .unwrap()
            .send("done".into())
            .unwrap();
        assert_eq!(first.await.unwrap(), 200);
        assert_eq!(server.wait().await.unwrap().as_deref(), Some("done"));
    }

    #[tokio::test]
    async fn resolves_with_undefined_after_cancel() {
        let _env = crate::env_lock::lock_env_async().await;
        let server = start(options()).await;
        server.cancel();
        assert_eq!(server.wait().await.unwrap(), None);
        let late = native_fetch(&callback_url(
            &server.redirect_uri,
            &[("code", "c"), ("state", "expected-state")],
        ))
        .await;
        assert_eq!(late.status().as_u16(), 409);
    }

    #[tokio::test]
    async fn rejects_the_wait_on_abort_and_on_timeout() {
        let controller = pi_durable_rs_js::abort::AbortController::new();
        let aborted = start(OAuthCallbackServerOptions {
            signal: Some(controller.signal().clone()),
            ..options()
        })
        .await;
        controller.abort(None);
        assert!(
            aborted
                .wait()
                .await
                .unwrap_err()
                .to_string()
                .contains("Login cancelled")
        );

        let timed_out = start(OAuthCallbackServerOptions {
            timeout_ms: Some(10),
            ..options()
        })
        .await;
        assert!(
            timed_out
                .wait()
                .await
                .unwrap_err()
                .to_string()
                .contains("Example sign-in timed out")
        );

        let already_aborted = pi_durable_rs_js::abort::AbortController::new();
        already_aborted.abort(None);
        let error = start_oauth_callback_server(OAuthCallbackServerOptions {
            signal: Some(already_aborted.signal().clone()),
            ..options()
        })
        .await
        .err()
        .unwrap();
        assert!(error.to_string().contains("Login cancelled"));
    }

    #[tokio::test]
    async fn fails_instead_of_picking_another_port_when_the_requested_port_is_taken() {
        let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = blocker.local_addr().unwrap();
        let error = start_oauth_callback_server(OAuthCallbackServerOptions {
            port: address.port(),
            ..options()
        })
        .await
        .err()
        .unwrap();
        let error = error.downcast::<std::io::Error>().unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
        drop(blocker);
    }

    // #12724
    #[tokio::test]
    async fn closes_a_browser_s_unused_connection_so_a_later_login_on_the_same_port_gets_its_callback()
     {
        use tokio::io::AsyncReadExt;

        let _env = crate::env_lock::lock_env_async().await;
        let first = Arc::new(
            start(OAuthCallbackServerOptions {
                state: Some("state-1".into()),
                ..options()
            })
            .await,
        );
        let port = url::Url::parse(&first.redirect_uri)
            .unwrap()
            .port()
            .unwrap();
        let mut spare = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let wait = tokio::spawn({
            let first = first.clone();
            async move {
                let result = first.wait().await;
                first.close();
                result
            }
        });
        let response = page(
            native_fetch(&callback_url(
                &first.redirect_uri,
                &[("code", "first"), ("state", "state-1")],
            ))
            .await,
        )
        .await;
        // close() runs as soon as wait() settles; the page must still arrive in full.
        assert_eq!(response.status, 200);
        assert!(response.body.contains("Signed in to Example."));
        assert_eq!(
            wait.await.unwrap().unwrap().as_deref(),
            Some("completed:first")
        );
        let closed = async {
            let mut buffer = [0u8; 1];
            // A read that ends (0 bytes) or fails: the server dropped the connection.
            let _ = spare.read(&mut buffer).await;
            "closed"
        };
        let timeout = async {
            tokio::time::sleep(std::time::Duration::from_millis(2000)).await;
            "still open"
        };
        let outcome = tokio::select! {
            outcome = closed => outcome,
            outcome = timeout => outcome,
        };
        assert_eq!(outcome, "closed");

        let second = start(OAuthCallbackServerOptions {
            port,
            state: Some("state-2".into()),
            ..options()
        })
        .await;
        native_fetch(&callback_url(
            &second.redirect_uri,
            &[("code", "second"), ("state", "state-2")],
        ))
        .await;
        assert_eq!(
            second.wait().await.unwrap().as_deref(),
            Some("completed:second")
        );
    }
}

mod waitforcallbackormanualinput {
    use super::*;

    #[tokio::test]
    async fn returns_the_browser_callback_and_aborts_the_manual_prompt() {
        let _env = crate::env_lock::lock_env_async().await;
        let manual_signal: Arc<Mutex<Option<AbortSignal>>> = Arc::new(Mutex::new(None));
        let seen = manual_signal.clone();
        let server = start_oauth_callback_server(identity_options())
            .await
            .unwrap();
        let interaction = interaction(
            pending_prompt(Some(Arc::new(move |prompt: &AuthPrompt| {
                *seen.lock() = prompt.signal.clone();
            }))),
            None,
        );
        let result = wait_for_callback_or_manual_input(
            &interaction,
            Some(&server),
            ManualInputPrompt {
                message: "paste".into(),
                placeholder: server.redirect_uri.clone(),
            },
        );
        let url = callback_url(&server.redirect_uri, &[("code", "from-browser")]);
        let (result, _) = tokio::join!(result, native_fetch(&url));
        assert_eq!(
            result.unwrap(),
            CallbackOrManualInput::Callback {
                value: "from-browser".into()
            }
        );
        assert_eq!(
            manual_signal.lock().as_ref().map(AbortSignal::aborted),
            Some(true)
        );
        server.close();
    }

    #[tokio::test]
    async fn returns_pasted_input_and_stops_waiting_for_the_browser() {
        let server = start_oauth_callback_server(identity_options())
            .await
            .unwrap();
        let result = wait_for_callback_or_manual_input(
            &interaction(returning("pasted"), None),
            Some(&server),
            ManualInputPrompt {
                message: "paste".into(),
                placeholder: server.redirect_uri.clone(),
            },
        )
        .await;
        assert_eq!(
            result.unwrap(),
            CallbackOrManualInput::Manual {
                input: "pasted".into()
            }
        );
        server.close();
    }

    #[tokio::test]
    async fn uses_only_the_manual_prompt_without_a_callback_server() {
        let result = wait_for_callback_or_manual_input::<String>(
            &interaction(returning("pasted"), None),
            None,
            ManualInputPrompt {
                message: "paste".into(),
                placeholder: "http://localhost/callback".into(),
            },
        )
        .await;
        assert_eq!(
            result.unwrap(),
            CallbackOrManualInput::Manual {
                input: "pasted".into()
            }
        );
    }

    #[tokio::test]
    async fn propagates_manual_prompt_failures() {
        let server = start_oauth_callback_server(identity_options())
            .await
            .unwrap();
        let result = wait_for_callback_or_manual_input(
            &interaction(
                Arc::new(|_| async { Err(auth_error("prompt cancelled")) }.boxed()),
                None,
            ),
            Some(&server),
            ManualInputPrompt {
                message: "paste".into(),
                placeholder: server.redirect_uri.clone(),
            },
        )
        .await;
        assert!(result.unwrap_err().to_string().contains("prompt cancelled"));
        server.close();
    }
}

mod catch_oauth_redirect_in_app {
    use pi_durable_rs_ai::auth::oauth::callback_server::{
        AppOAuthRedirectOptions, catch_oauth_redirect_in_app,
    };
    use pi_durable_rs_ai::auth::types::{AuthRedirect, AuthRedirectAccepts, AuthRedirectRequest};
    use tokio::sync::oneshot;

    use super::*;

    const APP_URI: &str = "http://127.0.0.1:8080/auth/callback";

    /// An app catcher on [`APP_URI`]: records each request, and `deliver` sends the browser's redirect to the flow.
    struct AppCatcher {
        requests: Arc<Mutex<Vec<AuthRedirectRequest>>>,
        deliver: Mutex<Option<oneshot::Sender<Result<String, String>>>>,
    }

    impl AppCatcher {
        /// The catcher and an interaction using it; `catch` false declines every request.
        fn new(catch: bool, signal: Option<AbortSignal>) -> (Arc<Self>, ProviderAuthInteraction) {
            let (deliver, caught) = oneshot::channel::<Result<String, String>>();
            let caught = caught.shared();
            let app = Arc::new(Self {
                requests: Arc::default(),
                deliver: Mutex::new(Some(deliver)),
            });
            let requests = app.requests.clone();
            let interaction = ProviderAuthInteraction {
                catch_redirect: Some(Arc::new(move |request: AuthRedirectRequest| {
                    requests.lock().push(request);
                    let caught = caught.clone();
                    let redirect = catch.then(|| AuthRedirect {
                        uri: APP_URI.to_owned(),
                        wait: Arc::new(move || {
                            let caught = caught.clone();
                            async move {
                                match caught.await {
                                    Ok(Ok(address)) => Ok(address),
                                    Ok(Err(message)) => Err(auth_error(message)),
                                    Err(_) => std::future::pending().await,
                                }
                            }
                            .boxed()
                        }),
                    });
                    async move { Ok(redirect) }.boxed()
                })),
                ..interaction(pending_prompt(None), signal)
            };
            (app, interaction)
        }

        fn deliver(&self, address: Result<String, String>) {
            let _ = self.deliver.lock().take().unwrap().send(address);
        }

        /// Sends the browser back with `params`.
        fn redirect(&self, params: &[(&str, &str)]) {
            self.deliver(Ok(callback_url(APP_URI, params)));
        }

        fn request_signal(&self) -> AbortSignal {
            self.requests.lock()[0].signal.clone()
        }
    }

    /// Completes with the code and the redirect URI it got.
    fn options() -> AppOAuthRedirectOptions<String> {
        AppOAuthRedirectOptions {
            provider_name: "Example".into(),
            accepts: AuthRedirectAccepts::Loopback { path: None },
            state: Some("expected-state".into()),
            complete: Arc::new(|code, redirect_uri| {
                async move { Ok(format!("{code} via {redirect_uri}")) }.boxed()
            }),
        }
    }

    async fn caught(app_interaction: &ProviderAuthInteraction) -> OAuthCallbackServer<String> {
        catch_oauth_redirect_in_app(app_interaction, options())
            .await
            .unwrap()
            .expect("the app catches the redirect")
    }

    async fn wait_error(server: &OAuthCallbackServer<String>) -> String {
        server.wait().await.unwrap_err().to_string()
    }

    #[tokio::test]
    async fn resolves_none_without_a_catcher() {
        let interaction = interaction(pending_prompt(None), None);
        let server = catch_oauth_redirect_in_app(&interaction, options())
            .await
            .unwrap();
        assert!(server.is_none());
    }

    #[tokio::test]
    async fn resolves_none_and_stops_the_request_when_the_app_declines() {
        let (app, interaction) = AppCatcher::new(false, None);
        let server = catch_oauth_redirect_in_app(&interaction, options())
            .await
            .unwrap();
        assert!(server.is_none());
        assert!(app.request_signal().aborted());
    }

    #[tokio::test]
    async fn completes_the_caught_redirect_with_the_apps_redirect_uri() {
        let (app, interaction) = AppCatcher::new(true, None);
        let server = caught(&interaction).await;
        assert_eq!(server.redirect_uri, APP_URI);
        {
            let requests = app.requests.lock();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].accepts,
                AuthRedirectAccepts::Loopback { path: None }
            );
            assert_eq!(requests[0].state.as_deref(), Some("expected-state"));
        }
        assert!(!app.request_signal().aborted());
        app.redirect(&[("code", "app-code"), ("state", "expected-state")]);
        assert_eq!(
            server.wait().await.unwrap().as_deref(),
            Some(format!("app-code via {APP_URI}").as_str())
        );
        assert!(app.request_signal().aborted());
    }

    #[tokio::test]
    async fn refuses_a_caught_redirect_with_another_state() {
        let (app, interaction) = AppCatcher::new(true, None);
        let server = caught(&interaction).await;
        app.redirect(&[("code", "app-code"), ("state", "other")]);
        assert_eq!(wait_error(&server).await, "State mismatch");
    }

    #[tokio::test]
    async fn rejects_with_the_providers_error() {
        let (app, interaction) = AppCatcher::new(true, None);
        let server = caught(&interaction).await;
        app.redirect(&[
            ("error", "access_denied"),
            ("error_description", "User denied access"),
            ("state", "expected-state"),
        ]);
        assert_eq!(
            wait_error(&server).await,
            "Example authorization failed: User denied access"
        );
    }

    #[tokio::test]
    async fn rejects_when_the_app_can_no_longer_catch_it() {
        let (app, interaction) = AppCatcher::new(true, None);
        let server = caught(&interaction).await;
        app.deliver(Err("app server stopped".into()));
        assert_eq!(wait_error(&server).await, "app server stopped");
    }

    #[tokio::test]
    async fn resolves_none_after_cancel_and_stops_the_request() {
        let (app, interaction) = AppCatcher::new(true, None);
        let server = caught(&interaction).await;
        server.cancel();
        assert_eq!(server.wait().await.unwrap(), None);
        assert!(app.request_signal().aborted());
    }

    #[tokio::test]
    async fn rejects_when_closed() {
        let (app, interaction) = AppCatcher::new(true, None);
        let server = caught(&interaction).await;
        server.close();
        assert_eq!(wait_error(&server).await, "OAuth redirect closed");
        assert!(app.request_signal().aborted());
    }

    #[tokio::test]
    async fn rejects_when_the_login_is_cancelled() {
        let controller = AbortController::new();
        let (app, interaction) = AppCatcher::new(true, Some(controller.signal().clone()));
        let server = caught(&interaction).await;
        controller.abort(None);
        assert_eq!(wait_error(&server).await, "Login cancelled");
        assert!(app.request_signal().aborted());
    }

    #[tokio::test]
    async fn races_against_the_pasted_redirect_url() {
        let (app, mut interaction) = AppCatcher::new(true, None);
        let server = caught(&interaction).await;
        interaction.prompt = returning("http://127.0.0.1:8080/auth/callback?code=pasted");
        let result = wait_for_callback_or_manual_input(
            &interaction,
            Some(&server),
            ManualInputPrompt {
                message: "Paste".into(),
                placeholder: APP_URI.into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            result,
            CallbackOrManualInput::Manual {
                input: "http://127.0.0.1:8080/auth/callback?code=pasted".into()
            }
        );
        assert!(app.request_signal().aborted());
    }
}

mod authorization_code_from_redirect {
    use pi_durable_rs_ai::auth::oauth::callback_server::authorization_code_from_redirect;

    fn code(address: &str, state: Option<&str>) -> Result<String, String> {
        authorization_code_from_redirect(address, "Example", state)
            .map_err(|error| error.to_string())
    }

    #[test]
    fn reads_the_code_of_a_trimmed_address() {
        assert_eq!(
            code(" http://localhost:1/cb?code=abc&state=s \n", Some("s")),
            Ok("abc".to_owned())
        );
    }

    #[test]
    fn skips_the_state_check_when_none_is_expected() {
        assert_eq!(
            code("http://localhost:1/cb?code=abc", None),
            Ok("abc".to_owned())
        );
    }

    #[test]
    fn refuses_another_state() {
        assert_eq!(
            code("http://localhost:1/cb?code=abc&state=other", Some("s")),
            Err("State mismatch".to_owned())
        );
    }

    #[test]
    fn reports_the_providers_error_without_a_description() {
        assert_eq!(
            code("http://localhost:1/cb?error=access_denied", None),
            Err("Example authorization failed: access_denied".to_owned())
        );
    }

    #[test]
    fn refuses_an_address_without_a_code() {
        assert_eq!(
            code("http://localhost:1/cb?code=", None),
            Err("Missing authorization code".to_owned())
        );
    }

    #[test]
    fn refuses_what_is_not_an_address() {
        assert_eq!(
            code("abc", None),
            Err("Expected the full address from the browser's address bar".to_owned())
        );
    }
}
