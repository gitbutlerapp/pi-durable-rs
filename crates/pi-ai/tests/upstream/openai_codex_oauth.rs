//! Port of packages/ai/test/openai-codex-oauth.test.ts at upstream 0b251093e.
//!
//! `vi.stubGlobal("fetch", ...)` is `stub_global_fetch`; the fake sees each `reqwest::Request` the flow sends.
//! vitest's fake timers are tokio's paused clock, and poll times are milliseconds since the case's start. The flow
//! reads `Date.now()` from the wall clock, which the paused clock does not move, so the device code case checks
//! `expires` against the wall clock around the login instead of the fake start time plus 5000 ms.
//! `console.error` has no Rust spy: the refresh failure case checks the error, and the flow has no output to stderr.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::auth::oauth::openai_codex::openai_codex_oauth;
use pi_ai::auth::types::{
    AuthError, AuthEvent, AuthPrompt, AuthPromptKind, LoginOptions, OAuthCredential,
    ProviderAuthInteraction, auth_error,
};
use pi_ai::types::{FetchFunction, stub_global_fetch};
use pi_js::abort::{AbortController, AbortSignal};
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tokio::time::Instant;

fn never_aborted_signal() -> AbortSignal {
    AbortController::new().signal().clone()
}

fn json_response(body: Value, status: u16) -> reqwest::Response {
    http::Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(pi_js::stringify(&body))
        .unwrap()
        .into()
}

fn get_url(request: &reqwest::Request) -> String {
    request.url().to_string()
}

fn body_text(request: &reqwest::Request) -> String {
    let bytes = request
        .body()
        .and_then(|body| body.as_bytes())
        .unwrap_or_default();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn json_body(request: &reqwest::Request) -> Value {
    serde_json::from_str(&body_text(request)).unwrap()
}

fn form_body(request: &reqwest::Request) -> Vec<(String, String)> {
    url::form_urlencoded::parse(body_text(request).as_bytes())
        .into_owned()
        .collect()
}

fn form_param(params: &[(String, String)], name: &str) -> Option<String> {
    params
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.clone())
}

fn content_type(request: &reqwest::Request) -> Option<&str> {
    request
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
}

fn search_param(url: &str, name: &str) -> Option<String> {
    url::Url::parse(url)
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn create_access_token(account_id: &str) -> String {
    let header = STANDARD.encode(pi_js::stringify(&json!({ "alg": "none" })));
    let payload = STANDARD.encode(pi_js::stringify(&json!({
        "https://api.openai.com/auth": {
            "chatgpt_account_id": account_id,
        },
    })));
    format!("{header}.{payload}.signature")
}

fn device_auth_pending_response() -> reqwest::Response {
    json_response(
        json!({
            "error": {
                "message": "Device authorization is pending. Please try again.",
                "type": "invalid_request_error",
                "param": null,
                "code": "deviceauth_authorization_pending",
            },
        }),
        403,
    )
}

/// A fetch stub from a synchronous handler; `Err` is a thrown error.
fn fetch_mock(
    respond: impl Fn(&reqwest::Request) -> Result<reqwest::Response, AuthError> + Send + Sync + 'static,
) -> FetchFunction {
    let respond = Arc::new(respond);
    Arc::new(move |request| {
        let response = respond(&request);
        async move { response }.boxed()
    })
}

/// The `device_code` event without its `type`.
#[derive(Clone, Debug, PartialEq)]
struct DeviceInfo {
    user_code: String,
    verification_uri: String,
    interval_seconds: Option<f64>,
    expires_in_seconds: Option<f64>,
}

fn device_info(event: AuthEvent) -> Option<DeviceInfo> {
    match event {
        AuthEvent::DeviceCode {
            user_code,
            verification_uri,
            interval_seconds,
            expires_in_seconds,
            ..
        } => Some(DeviceInfo {
            user_code,
            verification_uri,
            interval_seconds,
            expires_in_seconds,
        }),
        _ => None,
    }
}

type LoginResult = Result<OAuthCredential, AuthError>;

fn login_openai_codex_device_code_for_test(
    on_device_code: impl Fn(DeviceInfo) + Send + Sync + 'static,
    signal: Option<AbortSignal>,
) -> JoinHandle<LoginResult> {
    let login = openai_codex_oauth().login(
        ProviderAuthInteraction {
            signal: signal.unwrap_or_else(never_aborted_signal),
            prompt: Arc::new(|prompt: AuthPrompt| {
                async move {
                    match prompt.kind {
                        AuthPromptKind::Select { .. } => Ok("device_code".to_owned()),
                        other => Err(auth_error(format!("Unexpected prompt: {other:?}"))),
                    }
                }
                .boxed()
            }),
            notify: Arc::new(move |event| {
                if let Some(info) = device_info(event) {
                    on_device_code(info);
                }
            }),
        },
        None,
    );
    tokio::spawn(login)
}

/// Let spawned tasks run until they wait on a timer, as a JavaScript promise runs its synchronous part at once.
async fn run_pending_tasks() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

/// `vi.advanceTimersByTimeAsync(ms)`: move the paused clock and let woken tasks run.
async fn advance_timers_by_time(ms: u64) {
    run_pending_tasks().await;
    tokio::time::advance(Duration::from_millis(ms)).await;
    run_pending_tasks().await;
}

type PollTimes = Arc<Mutex<Vec<u64>>>;

fn record(poll_times: &PollTimes, start: Instant) {
    poll_times.lock().push(start.elapsed().as_millis() as u64);
}

fn date_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

fn account_id(credential: &OAuthCredential) -> Option<&str> {
    credential.extra.get("accountId").and_then(Value::as_str)
}

/// The response for the device code request every device code case starts with.
fn user_code_response(user_code: &str, interval: &str) -> reqwest::Response {
    json_response(
        json!({
            "device_auth_id": "device-auth-id",
            "user_code": user_code,
            "interval": interval,
        }),
        200,
    )
}

fn device_token_success_response() -> reqwest::Response {
    json_response(
        json!({
            "authorization_code": "oauth-code",
            "code_challenge": "device-code-challenge",
            "code_verifier": "device-code-verifier",
        }),
        200,
    )
}

fn token_response(access: &str, refresh: &str) -> reqwest::Response {
    json_response(
        json!({ "access_token": access, "refresh_token": refresh, "expires_in": 3600 }),
        200,
    )
}

const USER_CODE_URL: &str = "https://auth.openai.com/api/accounts/deviceauth/usercode";
const DEVICE_TOKEN_URL: &str = "https://auth.openai.com/api/accounts/deviceauth/token";
const TOKEN_URL: &str = "https://auth.openai.com/oauth/token";

fn assert_user_code_request(request: &reqwest::Request) {
    assert_eq!(
        json_body(request),
        json!({ "client_id": "app_EMoamEEZ73f0CkXaXp7hrann" })
    );
}

mod openai_codex_oauth {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn logs_in_with_the_openai_codex_device_code_flow() {
        let start = Instant::now();
        let access_token = create_access_token("account-123");
        let device_infos = Arc::new(Mutex::new(Vec::<DeviceInfo>::new()));
        let poll_times: PollTimes = Arc::default();
        let poll_responses = Mutex::new(vec![
            device_auth_pending_response(),
            device_token_success_response(),
        ]);

        let fetch_poll_times = poll_times.clone();
        let fetch_access_token = access_token.clone();
        let _stub = stub_global_fetch(fetch_mock(move |request| {
            let url = get_url(request);

            if url == USER_CODE_URL {
                assert_eq!(request.method(), reqwest::Method::POST);
                assert_eq!(content_type(request), Some("application/json"));
                assert_user_code_request(request);
                return Ok(user_code_response("ABCD-1234", "5"));
            }

            if url == DEVICE_TOKEN_URL {
                record(&fetch_poll_times, start);
                assert_eq!(request.method(), reqwest::Method::POST);
                assert_eq!(content_type(request), Some("application/json"));
                assert_eq!(
                    json_body(request),
                    json!({ "device_auth_id": "device-auth-id", "user_code": "ABCD-1234" })
                );
                let mut responses = poll_responses.lock();
                if responses.is_empty() {
                    return Err(auth_error("Unexpected extra device auth poll"));
                }
                return Ok(responses.remove(0));
            }

            if url == TOKEN_URL {
                assert_eq!(request.method(), reqwest::Method::POST);
                assert_eq!(
                    content_type(request),
                    Some("application/x-www-form-urlencoded")
                );
                let params = form_body(request);
                assert_eq!(
                    form_param(&params, "grant_type").as_deref(),
                    Some("authorization_code")
                );
                assert_eq!(
                    form_param(&params, "client_id").as_deref(),
                    Some("app_EMoamEEZ73f0CkXaXp7hrann")
                );
                assert_eq!(form_param(&params, "code").as_deref(), Some("oauth-code"));
                assert_eq!(
                    form_param(&params, "redirect_uri").as_deref(),
                    Some("https://auth.openai.com/deviceauth/callback")
                );
                assert_eq!(
                    form_param(&params, "code_verifier").as_deref(),
                    Some("device-code-verifier")
                );
                return Ok(token_response(&fetch_access_token, "refresh-token"));
            }

            Err(auth_error(format!("Unexpected fetch URL: {url}")))
        }));

        let wall_clock_before = date_now();
        let notify_infos = device_infos.clone();
        let credentials = login_openai_codex_device_code_for_test(
            move |info| notify_infos.lock().push(info),
            None,
        );

        for _ in 0..5 {
            if !poll_times.lock().is_empty() {
                break;
            }
            advance_timers_by_time(0).await;
        }
        assert_eq!(
            *device_infos.lock(),
            vec![DeviceInfo {
                user_code: "ABCD-1234".into(),
                verification_uri: "https://auth.openai.com/codex/device".into(),
                interval_seconds: Some(5.0),
                expires_in_seconds: Some(900.0),
            }]
        );
        assert_eq!(*poll_times.lock(), vec![0]);

        advance_timers_by_time(4999).await;
        assert_eq!(*poll_times.lock(), vec![0]);

        advance_timers_by_time(1).await;
        let credential = credentials.await.unwrap().unwrap();
        let wall_clock_after = date_now();
        assert_eq!(credential.access, access_token);
        assert_eq!(credential.refresh, "refresh-token");
        assert!(
            credential.expires >= wall_clock_before + 3600.0 * 1000.0
                && credential.expires <= wall_clock_after + 3600.0 * 1000.0,
            "expires {} is not one hour after the login",
            credential.expires
        );
        assert_eq!(account_id(&credential), Some("account-123"));
        assert_eq!(*poll_times.lock(), vec![0, 5000]);
    }

    #[tokio::test]
    async fn offers_browser_login_first_and_uses_the_selected_openai_codex_device_code_flow() {
        let access_token = create_access_token("account-456");
        let select_prompts = Arc::new(Mutex::new(Vec::<Value>::new()));
        let device_infos = Arc::new(Mutex::new(Vec::<DeviceInfo>::new()));

        let fetch_access_token = access_token.clone();
        let _stub = stub_global_fetch(fetch_mock(move |request| {
            let url = get_url(request);
            if url == USER_CODE_URL {
                assert_user_code_request(request);
                return Ok(user_code_response("WXYZ-7890", "5"));
            }
            if url == DEVICE_TOKEN_URL {
                return Ok(device_token_success_response());
            }
            if url == TOKEN_URL {
                return Ok(token_response(&fetch_access_token, "refresh-token"));
            }
            Err(auth_error(format!("Unexpected fetch URL: {url}")))
        }));

        let prompt_selects = select_prompts.clone();
        let notify_infos = device_infos.clone();
        let credential = openai_codex_oauth()
            .login(
                ProviderAuthInteraction {
                    signal: never_aborted_signal(),
                    prompt: Arc::new(move |prompt: AuthPrompt| {
                        let result = match prompt.kind {
                            kind @ AuthPromptKind::Select { .. } => {
                                prompt_selects
                                    .lock()
                                    .push(serde_json::to_value(&kind).unwrap());
                                Ok("device_code".to_owned())
                            }
                            _ => Err(auth_error("Text prompt should not be used")),
                        };
                        async move { result }.boxed()
                    }),
                    notify: Arc::new(move |event| {
                        if let AuthEvent::AuthUrl { .. } = event {
                            panic!("Browser login should not start");
                        }
                        if let Some(info) = device_info(event) {
                            notify_infos.lock().push(info);
                        }
                    }),
                },
                None,
            )
            .await
            .unwrap();
        // `credential.type` is "oauth": the flow returns an `OAuthCredential`.
        assert_eq!(credential.access, access_token);
        assert_eq!(credential.refresh, "refresh-token");
        assert_eq!(account_id(&credential), Some("account-456"));

        assert_eq!(
            *select_prompts.lock(),
            vec![json!({
                "type": "select",
                "message": "Select OpenAI Codex login method:",
                "options": [
                    { "id": "browser", "label": "Browser login (default)" },
                    { "id": "device_code", "label": "Device code login (headless)" },
                ],
            })]
        );
        assert_eq!(
            *device_infos.lock(),
            vec![DeviceInfo {
                user_code: "WXYZ-7890".into(),
                verification_uri: "https://auth.openai.com/codex/device".into(),
                interval_seconds: Some(5.0),
                expires_in_seconds: Some(900.0),
            }]
        );
    }

    #[tokio::test]
    async fn cancels_when_openai_codex_login_method_selection_is_cancelled() {
        let error = openai_codex_oauth()
            .login(
                ProviderAuthInteraction {
                    signal: never_aborted_signal(),
                    prompt: Arc::new(|_| async { Err(auth_error("Login cancelled")) }.boxed()),
                    notify: Arc::new(|_| {}),
                },
                None,
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Login cancelled"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn cancels_the_openai_codex_device_code_flow_while_waiting() {
        let start = Instant::now();
        let controller = AbortController::new();
        let poll_times: PollTimes = Arc::default();

        let fetch_poll_times = poll_times.clone();
        let _stub = stub_global_fetch(fetch_mock(move |request| {
            let url = get_url(request);
            if url == USER_CODE_URL {
                assert_user_code_request(request);
                return Ok(user_code_response("ABCD-1234", "5"));
            }
            if url == DEVICE_TOKEN_URL {
                record(&fetch_poll_times, start);
                return Ok(device_auth_pending_response());
            }
            Err(auth_error(format!("Unexpected fetch URL: {url}")))
        }));

        let credentials =
            login_openai_codex_device_code_for_test(|_| {}, Some(controller.signal().clone()));

        for _ in 0..5 {
            if !poll_times.lock().is_empty() {
                break;
            }
            advance_timers_by_time(0).await;
        }
        assert_eq!(poll_times.lock().len(), 1);

        controller.abort(None);
        let rejection = credentials
            .await
            .unwrap()
            .expect_err("Expected login to fail");
        assert_eq!(rejection.to_string(), "Login cancelled");
    }

    #[tokio::test(start_paused = true)]
    async fn times_out_the_openai_codex_device_code_flow_after_15_minutes() {
        let start = Instant::now();
        let poll_times: PollTimes = Arc::default();

        let fetch_poll_times = poll_times.clone();
        let _stub = stub_global_fetch(fetch_mock(move |request| {
            let url = get_url(request);
            if url == USER_CODE_URL {
                assert_user_code_request(request);
                return Ok(user_code_response("ABCD-1234", "60"));
            }
            if url == DEVICE_TOKEN_URL {
                record(&fetch_poll_times, start);
                return Ok(device_auth_pending_response());
            }
            Err(auth_error(format!("Unexpected fetch URL: {url}")))
        }));

        let credentials = login_openai_codex_device_code_for_test(|_| {}, None);

        for _ in 0..5 {
            if !poll_times.lock().is_empty() {
                break;
            }
            advance_timers_by_time(0).await;
        }
        assert_eq!(poll_times.lock().len(), 1);

        advance_timers_by_time(15 * 60 * 1000).await;
        let rejection = credentials
            .await
            .unwrap()
            .expect_err("Expected login to fail");
        assert_eq!(rejection.to_string(), "Device flow timed out");
    }

    #[tokio::test(start_paused = true)]
    async fn treats_openai_codex_device_auth_403_and_404_responses_as_pending() {
        let start = Instant::now();
        let access_token = create_access_token("account-403-404");
        let poll_times: PollTimes = Arc::default();
        let not_ready: reqwest::Response = http::Response::builder()
            .status(404)
            .header("Content-Type", "text/plain")
            .body("not ready".to_owned())
            .unwrap()
            .into();
        let poll_responses = Mutex::new(vec![
            json_response(
                json!({ "error": "access_denied", "error_description": "denied" }),
                403,
            ),
            not_ready,
            device_token_success_response(),
        ]);

        let fetch_poll_times = poll_times.clone();
        let fetch_access_token = access_token.clone();
        let _stub = stub_global_fetch(fetch_mock(move |request| {
            let url = get_url(request);
            if url == USER_CODE_URL {
                return Ok(user_code_response("ABCD-1234", "1"));
            }
            if url == DEVICE_TOKEN_URL {
                record(&fetch_poll_times, start);
                let mut responses = poll_responses.lock();
                if responses.is_empty() {
                    return Err(auth_error("Unexpected extra device auth poll"));
                }
                return Ok(responses.remove(0));
            }
            if url == TOKEN_URL {
                return Ok(token_response(&fetch_access_token, "refresh-token"));
            }
            Err(auth_error(format!("Unexpected fetch URL: {url}")))
        }));

        let credentials = login_openai_codex_device_code_for_test(|_| {}, None);

        for _ in 0..5 {
            if !poll_times.lock().is_empty() {
                break;
            }
            advance_timers_by_time(0).await;
        }
        advance_timers_by_time(1000).await;
        advance_timers_by_time(1000).await;

        let credential = credentials.await.unwrap().unwrap();
        assert_eq!(credential.access, access_token);
        assert_eq!(credential.refresh, "refresh-token");
        assert_eq!(account_id(&credential), Some("account-403-404"));
        assert_eq!(poll_times.lock().len(), 3);
    }

    #[tokio::test]
    async fn includes_the_response_body_in_openai_codex_device_auth_poll_failures() {
        let _stub = stub_global_fetch(fetch_mock(|request| {
            let url = get_url(request);
            if url == USER_CODE_URL {
                return Ok(user_code_response("ABCD-1234", "5"));
            }
            if url == DEVICE_TOKEN_URL {
                return Ok(json_response(
                    json!({ "error": "server_error", "error_description": "try again later" }),
                    500,
                ));
            }
            Err(auth_error(format!("Unexpected fetch URL: {url}")))
        }));

        let error = login_openai_codex_device_code_for_test(|_| {}, None)
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            error.to_string().contains(
                r#"OpenAI Codex device auth failed with status 500: {"error":"server_error","error_description":"try again later"}"#
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn does_not_write_token_refresh_failures_to_stderr() {
        let _stub = stub_global_fetch(fetch_mock(|_| {
            Ok(json_response(
                json!({
                    "error": {
                        "message": "Could not validate your token. Please try signing in again.",
                        "type": "invalid_request_error",
                    },
                }),
                401,
            ))
        }));

        let error = openai_codex_oauth()
            .refresh(
                OAuthCredential {
                    access: "invalid-access-token".into(),
                    refresh: "invalid-refresh-token".into(),
                    expires: 0.0,
                    ..OAuthCredential::default()
                },
                never_aborted_signal(),
            )
            .await
            .unwrap_err();
        let pattern = regex::Regex::new(
            r"OpenAI Codex token refresh failed \(401\).*Could not validate your token",
        )
        .unwrap();
        assert!(pattern.is_match(&error.to_string()), "{error}");
        // `expect(consoleError).not.toHaveBeenCalled()`: the flow writes nothing to stderr.
    }

    #[tokio::test]
    async fn uses_the_app_s_agent_name_as_the_browser_login_originator() {
        let _stub = stub_global_fetch(fetch_mock(|_| {
            Ok(token_response(&create_access_token("acct"), "refresh"))
        }));

        let auth_url = Arc::new(Mutex::new(String::new()));
        let notify_auth_url = auth_url.clone();
        let prompt_auth_url = auth_url.clone();
        openai_codex_oauth()
            .login(
                ProviderAuthInteraction {
                    signal: never_aborted_signal(),
                    notify: Arc::new(move |event| {
                        if let AuthEvent::AuthUrl { url, .. } = event {
                            *notify_auth_url.lock() = url;
                        }
                    }),
                    prompt: pasted_redirect_prompt(prompt_auth_url),
                },
                Some(LoginOptions {
                    agent_name: Some("my-app".into()),
                    ..LoginOptions::default()
                }),
            )
            .await
            .unwrap();

        assert_eq!(
            search_param(&auth_url.lock(), "originator").as_deref(),
            Some("my-app")
        );
    }

    #[tokio::test]
    async fn falls_back_to_the_pasted_redirect_url_when_the_fixed_callback_port_is_taken() {
        // Port 1455 is registered with OpenAI; the Codex CLI may hold it. Occupy it unless it already is.
        let blocker = tokio::net::TcpListener::bind(("127.0.0.1", 1455))
            .await
            .ok();
        let exchange_body = Arc::new(Mutex::new(None::<Vec<(String, String)>>));
        let fetch_exchange_body = exchange_body.clone();
        let _stub = stub_global_fetch(fetch_mock(move |request| {
            assert_eq!(get_url(request), TOKEN_URL);
            *fetch_exchange_body.lock() = Some(form_body(request));
            Ok(token_response(&create_access_token("acct"), "refresh"))
        }));

        let auth_url = Arc::new(Mutex::new(String::new()));
        let notify_auth_url = auth_url.clone();
        let credential = openai_codex_oauth()
            .login(
                ProviderAuthInteraction {
                    signal: never_aborted_signal(),
                    notify: Arc::new(move |event| {
                        if let AuthEvent::AuthUrl { url, .. } = event {
                            *notify_auth_url.lock() = url;
                        }
                    }),
                    prompt: pasted_redirect_prompt(auth_url.clone()),
                },
                None,
            )
            .await
            .unwrap();

        assert_eq!(account_id(&credential), Some("acct"));
        let exchange_body = exchange_body.lock().clone().unwrap_or_default();
        assert_eq!(
            form_param(&exchange_body, "code").as_deref(),
            Some("pasted-code")
        );
        assert_eq!(
            form_param(&exchange_body, "redirect_uri").as_deref(),
            Some("http://localhost:1455/auth/callback")
        );
        drop(blocker);
    }
}

/// The prompt of the browser login cases: "browser" for the method, then the redirect URL with the auth URL's state.
fn pasted_redirect_prompt(auth_url: Arc<Mutex<String>>) -> pi_ai::auth::types::AuthPromptFn {
    Arc::new(move |prompt: AuthPrompt| {
        let auth_url = auth_url.lock().clone();
        async move {
            match prompt.kind {
                AuthPromptKind::Select { .. } => Ok("browser".to_owned()),
                AuthPromptKind::ManualCode { .. } => {
                    let state = search_param(&auth_url, "state").unwrap_or_default();
                    Ok(format!(
                        "http://localhost:1455/auth/callback?code=pasted-code&state={state}"
                    ))
                }
                other => Err(auth_error(format!("Unexpected prompt: {other:?}"))),
            }
        }
        .boxed()
    })
}
