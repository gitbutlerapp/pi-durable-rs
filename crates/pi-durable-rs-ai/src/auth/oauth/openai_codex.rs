//! OpenAI Codex (ChatGPT OAuth) flow
//!
//! - Requests go through `crate::types::global_fetch()`. A request reads its whole body under the request's signal, so a
//!   response is its status, status text and body text. The status text is undici's `response.statusText`
//!   (`response_status_text`): the server's own HTTP/1 reason phrase, or `""` for HTTP/2 and a response a custom
//!   `fetch` builds.
//! - `create_state` draws its random bytes from `rand` and never fails.
//! - `atob` is a forgiving base64 decode whose bytes become one character each, as JavaScript's `atob` returns a
//!   binary string.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
use futures::FutureExt;
use serde_json::{Value, json};

use crate::auth::oauth::callback_server::{
    CallbackOrManualInput, ManualInputPrompt, OAuthCallbackServerOptions,
    start_oauth_callback_server, wait_for_callback_or_manual_input,
};
use crate::auth::oauth::device_code::{
    OAuthDeviceCodePollOptions, OAuthDeviceCodePollResult, poll_oauth_device_code_flow,
};
use crate::auth::oauth::pkce::generate_pkce;
use crate::auth::types::{
    AuthError, AuthEvent, AuthPrompt, AuthPromptKind, AuthSelectOption, CredentialKeyOrder,
    LoginOptions, ModelAuth, OAuthAuth, OAuthCredential, ProviderAuthInteraction, auth_error,
    race_with_signal,
};
use crate::types::global_fetch;
use crate::utils::error_body::response_status_text;
use crate::utils::provider_env::get_provider_env_value;
use pi_durable_rs_js::abort::AbortSignal;

const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
macro_rules! auth_base_url {
    () => {
        "https://auth.openai.com"
    };
}
const AUTHORIZE_URL: &str = concat!(auth_base_url!(), "/oauth/authorize");
const TOKEN_URL: &str = concat!(auth_base_url!(), "/oauth/token");
const REDIRECT_URI: &str = "http://localhost:1455/auth/callback";
const DEVICE_USER_CODE_URL: &str = concat!(auth_base_url!(), "/api/accounts/deviceauth/usercode");
const DEVICE_TOKEN_URL: &str = concat!(auth_base_url!(), "/api/accounts/deviceauth/token");
const DEVICE_VERIFICATION_URI: &str = concat!(auth_base_url!(), "/codex/device");
const DEVICE_REDIRECT_URI: &str = concat!(auth_base_url!(), "/deviceauth/callback");
const DEVICE_CODE_TIMEOUT_SECONDS: f64 = 15.0 * 60.0;
const OPENAI_CODEX_BROWSER_LOGIN_METHOD: &str = "browser";
const OPENAI_CODEX_DEVICE_CODE_LOGIN_METHOD: &str = "device_code";
const SCOPE: &str = "openid profile email offline_access";
const JWT_CLAIM_PATH: &str = "https://api.openai.com/auth";

#[derive(Clone, Debug)]
struct OAuthToken {
    access: String,
    refresh: String,
    expires: f64,
}

#[derive(Clone, Copy)]
enum TokenOperation {
    Exchange,
    Refresh,
}

impl TokenOperation {
    fn as_str(self) -> &'static str {
        match self {
            TokenOperation::Exchange => "exchange",
            TokenOperation::Refresh => "refresh",
        }
    }
}

fn get_callback_host() -> String {
    get_provider_env_value("PI_OAUTH_CALLBACK_HOST", None).unwrap_or_else(|| "127.0.0.1".into())
}

#[derive(Clone, Debug)]
struct DeviceAuthInfo {
    device_auth_id: String,
    user_code: String,
    interval_seconds: f64,
}

#[derive(Clone, Debug)]
struct DeviceTokenSuccess {
    authorization_code: String,
    code_verifier: String,
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
}

fn create_state() -> String {
    let mut bytes = [0u8; 16];
    rand::fill(&mut bytes);
    hex::encode(bytes)
}

#[derive(Default)]
struct AuthorizationInput {
    code: Option<String>,
    state: Option<String>,
}

fn search_param(pairs: url::form_urlencoded::Parse<'_>, name: &str) -> Option<String> {
    pairs
        .into_iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn parse_authorization_input(input: &str) -> AuthorizationInput {
    let value = pi_durable_rs_js::trim(input);
    if value.is_empty() {
        return AuthorizationInput::default();
    }

    if let Ok(url) = url::Url::parse(value) {
        return AuthorizationInput {
            code: search_param(url.query_pairs(), "code"),
            state: search_param(url.query_pairs(), "state"),
        };
    }

    if value.contains('#') {
        let mut parts = value.split('#');
        return AuthorizationInput {
            code: parts.next().map(str::to_owned),
            state: parts.next().map(str::to_owned),
        };
    }

    if value.contains("code=") {
        let query = value.strip_prefix('?').unwrap_or(value);
        return AuthorizationInput {
            code: search_param(url::form_urlencoded::parse(query.as_bytes()), "code"),
            state: search_param(url::form_urlencoded::parse(query.as_bytes()), "state"),
        };
    }

    AuthorizationInput {
        code: Some(value.to_owned()),
        state: None,
    }
}

/// `atob`: forgiving base64 with optional padding, one character per decoded byte.
fn atob(value: &str) -> Option<String> {
    const FORGIVING: GeneralPurpose = GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
    );
    let compact: String = value.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    let bytes = FORGIVING.decode(compact).ok()?;
    Some(bytes.into_iter().map(char::from).collect())
}

/// The payload nests as deep as `JSON.parse` reads, so it is held in a `DropDeep`.
fn decode_jwt(token: &str) -> Option<pi_durable_rs_js::DropDeep> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    let decoded = atob(parts[1])?;
    pi_durable_rs_js::json_parse(&decoded)
        .ok()
        .map(pi_durable_rs_js::DropDeep)
}

/// A response with its body read: what the flow uses of a `Response`.
struct BufferedResponse {
    status: u16,
    ok: bool,
    status_text: String,
    body: Result<String, String>,
}

fn json_request(url: &str, body: &Value) -> Result<reqwest::Request, AuthError> {
    request(url, "application/json", pi_durable_rs_js::stringify(body))
}

fn form_request(url: &str, pairs: &[(&str, &str)]) -> Result<reqwest::Request, AuthError> {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    request(url, "application/x-www-form-urlencoded", body)
}

fn request(url: &str, content_type: &str, body: String) -> Result<reqwest::Request, AuthError> {
    let mut request = reqwest::Request::new(reqwest::Method::POST, url.parse()?);
    request.headers_mut().insert(
        reqwest::header::CONTENT_TYPE,
        reqwest::header::HeaderValue::from_str(content_type)?,
    );
    *request.body_mut() = Some(body.into());
    Ok(request)
}

async fn fetch(
    request: reqwest::Request,
    signal: &AbortSignal,
) -> Result<BufferedResponse, AuthError> {
    let fetch = global_fetch();
    race_with_signal(
        async move {
            let response = fetch(request).await?;
            let status = response.status();
            let status_text = response_status_text(&response);
            let body = response.text().await.map_err(|error| error.to_string());
            Ok::<_, AuthError>(BufferedResponse {
                status: status.as_u16(),
                ok: status.is_success(),
                status_text,
                body,
            })
        },
        signal,
    )
    .await
}

async fn fetch_with_login_cancellation(
    request: reqwest::Request,
    signal: &AbortSignal,
) -> Result<BufferedResponse, AuthError> {
    fetch(request, signal).await.map_err(|error| {
        if signal.aborted() {
            auth_error("Login cancelled")
        } else {
            error
        }
    })
}

/// `await response.json()`.
fn response_json(response: &BufferedResponse) -> Result<Value, AuthError> {
    let body = response
        .body
        .as_ref()
        .map_err(|error| auth_error(error.clone()))?;
    Ok(pi_durable_rs_js::from_str(body)?)
}

/// `await response.text().catch(() => "")`.
fn response_text(response: &BufferedResponse) -> String {
    response.body.clone().unwrap_or_default()
}

fn non_empty_str<'a>(json: &'a Value, key: &str) -> Option<&'a str> {
    json.get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

fn read_token_response(
    response: BufferedResponse,
    operation: TokenOperation,
) -> Result<OAuthToken, AuthError> {
    let operation = operation.as_str();
    if !response.ok {
        let text = response_text(&response);
        return Err(auth_error(format!(
            "OpenAI Codex token {operation} failed ({}): {}",
            response.status,
            if text.is_empty() {
                &response.status_text
            } else {
                &text
            }
        )));
    }

    let json = response_json(&response)?;
    let (Some(access), Some(refresh), Some(expires_in)) = (
        non_empty_str(&json, "access_token"),
        non_empty_str(&json, "refresh_token"),
        json.get("expires_in").and_then(Value::as_f64),
    ) else {
        return Err(auth_error(format!(
            "OpenAI Codex token {operation} response missing fields: {}",
            pi_durable_rs_js::stringify(&json)
        )));
    };

    Ok(OAuthToken {
        access: access.to_owned(),
        refresh: refresh.to_owned(),
        expires: now_ms() + expires_in * 1000.0,
    })
}

async fn exchange_authorization_code(
    code: &str,
    verifier: &str,
    redirect_uri: &str,
    signal: &AbortSignal,
) -> Result<OAuthToken, AuthError> {
    let response = fetch_with_login_cancellation(
        form_request(
            TOKEN_URL,
            &[
                ("grant_type", "authorization_code"),
                ("client_id", CLIENT_ID),
                ("code", code),
                ("code_verifier", verifier),
                ("redirect_uri", redirect_uri),
            ],
        )?,
        signal,
    )
    .await?;

    read_token_response(response, TokenOperation::Exchange)
}

async fn refresh_access_token(
    refresh_token: &str,
    signal: &AbortSignal,
) -> Result<OAuthToken, AuthError> {
    let response = fetch(
        form_request(
            TOKEN_URL,
            &[
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
                ("client_id", CLIENT_ID),
            ],
        )?,
        signal,
    )
    .await
    .map_err(|error| auth_error(format!("OpenAI Codex token refresh error: {error}")))?;

    read_token_response(response, TokenOperation::Refresh)
}

async fn start_openai_codex_device_auth(signal: &AbortSignal) -> Result<DeviceAuthInfo, AuthError> {
    let response = fetch_with_login_cancellation(
        json_request(DEVICE_USER_CODE_URL, &json!({ "client_id": CLIENT_ID }))?,
        signal,
    )
    .await?;

    if !response.ok {
        if response.status == 404 {
            return Err(auth_error(
                "OpenAI Codex device code login is not enabled for this server. Use browser login or verify the server URL.",
            ));
        }
        let response_body = response_text(&response);
        return Err(auth_error(format!(
            "OpenAI Codex device code request failed with status {}{}",
            response.status,
            if response_body.is_empty() {
                String::new()
            } else {
                format!(": {response_body}")
            }
        )));
    }

    let json = response_json(&response)?;
    let interval_seconds = match json.get("interval") {
        Some(Value::String(interval)) => Some(pi_durable_rs_js::string_to_number(
            pi_durable_rs_js::trim(interval),
        )),
        Some(interval) => interval.as_f64(),
        None => None,
    };
    match (
        non_empty_str(&json, "device_auth_id"),
        non_empty_str(&json, "user_code"),
        interval_seconds,
    ) {
        (Some(device_auth_id), Some(user_code), Some(interval_seconds))
            if interval_seconds.is_finite() && interval_seconds >= 0.0 =>
        {
            Ok(DeviceAuthInfo {
                device_auth_id: device_auth_id.to_owned(),
                user_code: user_code.to_owned(),
                interval_seconds,
            })
        }
        _ => Err(auth_error(format!(
            "Invalid OpenAI Codex device code response: {}",
            pi_durable_rs_js::stringify(&json)
        ))),
    }
}

async fn poll_openai_codex_device_auth(
    device: &DeviceAuthInfo,
    signal: &AbortSignal,
) -> Result<DeviceTokenSuccess, AuthError> {
    let device = device.clone();
    let poll_signal = signal.clone();
    poll_oauth_device_code_flow(OAuthDeviceCodePollOptions {
        interval_seconds: Some(device.interval_seconds),
        expires_in_seconds: Some(DEVICE_CODE_TIMEOUT_SECONDS),
        wait_before_first_poll: false,
        signal: signal.clone(),
        poll: Box::new(move || {
            let device = device.clone();
            let signal = poll_signal.clone();
            async move {
                let response = fetch_with_login_cancellation(
                    json_request(
                        DEVICE_TOKEN_URL,
                        &json!({
                            "device_auth_id": device.device_auth_id,
                            "user_code": device.user_code,
                        }),
                    )?,
                    &signal,
                )
                .await?;

                if response.ok {
                    let json = response_json(&response)?;
                    let (Some(authorization_code), Some(code_verifier)) = (
                        non_empty_str(&json, "authorization_code"),
                        non_empty_str(&json, "code_verifier"),
                    ) else {
                        return Ok(OAuthDeviceCodePollResult::Failed {
                            message: format!(
                                "Invalid OpenAI Codex device auth token response: {}",
                                pi_durable_rs_js::stringify(&json)
                            ),
                        });
                    };
                    return Ok(OAuthDeviceCodePollResult::Complete {
                        value: DeviceTokenSuccess {
                            authorization_code: authorization_code.to_owned(),
                            code_verifier: code_verifier.to_owned(),
                        },
                    });
                }

                if response.status == 403 || response.status == 404 {
                    return Ok(OAuthDeviceCodePollResult::Pending);
                }

                let response_body = response_text(&response);
                let error_code = pi_durable_rs_js::json_parse(&response_body)
                    .ok()
                    .map(pi_durable_rs_js::DropDeep)
                    .and_then(|json| match json.get("error") {
                        Some(Value::Object(error)) => {
                            error.get("code").and_then(Value::as_str).map(str::to_owned)
                        }
                        Some(Value::String(error)) => Some(error.clone()),
                        _ => None,
                    });

                match error_code.as_deref() {
                    Some("deviceauth_authorization_pending") => {
                        return Ok(OAuthDeviceCodePollResult::Pending);
                    }
                    Some("slow_down") => {
                        return Ok(OAuthDeviceCodePollResult::SlowDown {
                            interval_seconds: None,
                        });
                    }
                    _ => {}
                }

                Ok(OAuthDeviceCodePollResult::Failed {
                    message: format!(
                        "OpenAI Codex device auth failed with status {}{}",
                        response.status,
                        if response_body.is_empty() {
                            String::new()
                        } else {
                            format!(": {response_body}")
                        }
                    ),
                })
            }
            .boxed()
        }),
    })
    .await
}

struct AuthorizationFlow {
    verifier: String,
    state: String,
    url: String,
}

async fn create_authorization_flow(originator: Option<&str>) -> AuthorizationFlow {
    let originator = originator.unwrap_or("pi");
    let pkce = generate_pkce().await;
    let state = create_state();

    let mut url = url::Url::parse(AUTHORIZE_URL).expect("a valid authorize URL");
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", CLIENT_ID)
        .append_pair("redirect_uri", REDIRECT_URI)
        .append_pair("scope", SCOPE)
        .append_pair("code_challenge", &pkce.challenge)
        .append_pair("code_challenge_method", "S256")
        .append_pair("state", &state)
        .append_pair("id_token_add_organizations", "true")
        .append_pair("codex_cli_simplified_flow", "true")
        .append_pair("originator", originator);

    AuthorizationFlow {
        verifier: pkce.verifier,
        state,
        url: url.to_string(),
    }
}

fn get_account_id(access_token: &str) -> Option<String> {
    let payload = decode_jwt(access_token)?;
    payload
        .get(JWT_CLAIM_PATH)?
        .get("chatgpt_account_id")?
        .as_str()
        .filter(|account_id| !account_id.is_empty())
        .map(str::to_owned)
}

fn credentials_from_token(token: OAuthToken) -> Result<OAuthCredential, AuthError> {
    let Some(account_id) = get_account_id(&token.access) else {
        return Err(auth_error("Failed to extract accountId from token"));
    };

    let mut credential = OAuthCredential {
        access: token.access,
        refresh: token.refresh,
        expires: token.expires,
        // `{ type: "oauth", access, refresh, expires, accountId }`, the key order auth.json gets.
        key_order: CredentialKeyOrder::new(["type", "access", "refresh", "expires", "accountId"]),
        ..OAuthCredential::default()
    };
    credential
        .extra
        .insert("accountId".into(), Value::String(account_id));
    Ok(credential)
}

async fn exchange_authorization_code_for_credentials(
    code: &str,
    verifier: &str,
    redirect_uri: &str,
    signal: &AbortSignal,
) -> Result<OAuthCredential, AuthError> {
    credentials_from_token(exchange_authorization_code(code, verifier, redirect_uri, signal).await?)
}

async fn login_openai_codex_device_code(
    interaction: ProviderAuthInteraction,
) -> Result<OAuthCredential, AuthError> {
    let device = start_openai_codex_device_auth(&interaction.signal).await?;
    interaction.notify(AuthEvent::DeviceCode {
        user_code: device.user_code.clone(),
        verification_uri: DEVICE_VERIFICATION_URI.into(),
        verification_uri_complete: None,
        open_browser_on_confirm: None,
        copy_code_on_confirm: None,
        interval_seconds: Some(device.interval_seconds),
        expires_in_seconds: Some(DEVICE_CODE_TIMEOUT_SECONDS),
    });
    let code = poll_openai_codex_device_auth(&device, &interaction.signal).await?;
    exchange_authorization_code_for_credentials(
        &code.authorization_code,
        &code.code_verifier,
        DEVICE_REDIRECT_URI,
        &interaction.signal,
    )
    .await
}

async fn login_openai_codex(
    interaction: ProviderAuthInteraction,
    options: Option<LoginOptions>,
) -> Result<OAuthCredential, AuthError> {
    let agent_name = options.and_then(|options| options.agent_name);
    let flow = create_authorization_flow(agent_name.as_deref()).await;
    // Port 1455 is shared with the Codex CLI; when it is taken, fall back to the pasted redirect URL.
    let callback = start_oauth_callback_server(OAuthCallbackServerOptions {
        provider_name: "OpenAI".into(),
        host: get_callback_host(),
        port: 1455,
        path: "/auth/callback".into(),
        redirect_host: None,
        state: Some(flow.state.clone()),
        complete: Arc::new(|code, _| async move { Ok(code) }.boxed()),
        signal: Some(interaction.signal.clone()),
        timeout_ms: None,
    })
    .await
    .ok();

    interaction.notify(AuthEvent::AuthUrl {
        url: flow.url.clone(),
        instructions: Some("A browser window should open. Complete login to finish.".into()),
    });

    let result = async {
        let result = wait_for_callback_or_manual_input(
            &interaction,
            callback.as_ref(),
            ManualInputPrompt {
                message: "Complete login in your browser, or paste the authorization code / redirect URL here:"
                    .into(),
                placeholder: REDIRECT_URI.into(),
            },
        )
        .await?;
        let code = match result {
            CallbackOrManualInput::Callback { value } => Some(value),
            CallbackOrManualInput::Manual { input } => {
                let parsed = parse_authorization_input(&input);
                if let Some(state) = parsed.state.as_ref().filter(|state| !state.is_empty())
                    && *state != flow.state
                {
                    return Err(auth_error("State mismatch"));
                }
                parsed.code
            }
        };

        let Some(code) = code.filter(|code| !code.is_empty()) else {
            return Err(auth_error("Missing authorization code"));
        };
        exchange_authorization_code_for_credentials(&code, &flow.verifier, REDIRECT_URI, &interaction.signal)
            .await
    }
    .await;
    if let Some(callback) = &callback {
        callback.close();
    }
    result
}

/// Refresh OpenAI Codex OAuth token
async fn refresh_openai_codex_token(
    refresh_token: &str,
    signal: &AbortSignal,
) -> Result<OAuthCredential, AuthError> {
    credentials_from_token(refresh_access_token(refresh_token, signal).await?)
}

/// `openaiCodexOAuth`.
pub fn openai_codex_oauth() -> OAuthAuth {
    OAuthAuth {
        name: "OpenAI (ChatGPT Plus/Pro)".into(),
        is_subscription: Some(true),
        login_label: None,
        signed_in_label: None,

        login: Arc::new(|interaction, options| {
            async move {
                let method = interaction
                    .prompt(AuthPrompt {
                        signal: None,
                        kind: AuthPromptKind::Select {
                            message: "Select OpenAI Codex login method:".into(),
                            options: vec![
                                AuthSelectOption {
                                    id: OPENAI_CODEX_BROWSER_LOGIN_METHOD.into(),
                                    label: "Browser login (default)".into(),
                                    description: None,
                                },
                                AuthSelectOption {
                                    id: OPENAI_CODEX_DEVICE_CODE_LOGIN_METHOD.into(),
                                    label: "Device code login (headless)".into(),
                                    description: None,
                                },
                            ],
                            default: Some(OPENAI_CODEX_BROWSER_LOGIN_METHOD.into()),
                        },
                    })
                    .await?;

                if method == OPENAI_CODEX_DEVICE_CODE_LOGIN_METHOD {
                    return login_openai_codex_device_code(interaction).await;
                }
                if method != OPENAI_CODEX_BROWSER_LOGIN_METHOD {
                    return Err(auth_error(format!(
                        "Unknown OpenAI Codex login method: {method}"
                    )));
                }

                login_openai_codex(interaction, options).await
            }
            .boxed()
        }),

        refresh: Arc::new(|credential, signal| {
            async move { refresh_openai_codex_token(&credential.refresh, &signal).await }.boxed()
        }),

        to_auth: Arc::new(|credential| {
            async move {
                Ok(ModelAuth {
                    api_key: Some(credential.access),
                    ..ModelAuth::default()
                })
            }
            .boxed()
        }),
    }
}

#[cfg(test)]
mod tests {
    use base64::engine::general_purpose;

    use super::*;

    #[test]
    fn reads_the_account_id_from_the_access_token() {
        let payload = general_purpose::STANDARD_NO_PAD
            .encode(r#"{"https://api.openai.com/auth":{"chatgpt_account_id":"acct"}}"#);
        assert_eq!(
            get_account_id(&format!("h.{payload}.s")).as_deref(),
            Some("acct")
        );
        assert_eq!(get_account_id("not-a-jwt"), None);
        assert_eq!(create_state().len(), 32);
    }

    #[test]
    fn authorization_input_trims_as_javascript_does() {
        // `String.prototype.trim` strips U+FEFF and keeps U+0085, unlike `str::trim`.
        let blank = parse_authorization_input(" \u{feff} ");
        assert_eq!((blank.code, blank.state), (None, None));
        let bom = parse_authorization_input("\u{feff}c#s\u{feff}");
        assert_eq!(
            (bom.code.as_deref(), bom.state.as_deref()),
            (Some("c"), Some("s"))
        );
        let nel = parse_authorization_input("\u{85}c\u{85}");
        assert_eq!(
            (nel.code.as_deref(), nel.state),
            (Some("\u{85}c\u{85}"), None)
        );
    }

    /// The error a token refresh fails with when `fetch` resolves to `response`.
    async fn refresh_error_with(
        response: impl Fn() -> reqwest::Response + Send + Sync + 'static,
    ) -> String {
        let _stub = crate::types::stub_global_fetch(Arc::new(move |_| {
            let response = response();
            Box::pin(async move { Ok(response) })
        }));
        refresh_access_token(
            "refresh",
            pi_durable_rs_js::abort::AbortController::new().signal(),
        )
        .await
        .unwrap_err()
        .to_string()
    }

    /// The error a token refresh fails with when the token endpoint answers with the raw HTTP `response`.
    async fn refresh_error_from_server(response: &'static str) -> String {
        let base_url = crate::utils::error_body::raw_http_server(response);
        let _stub = crate::types::stub_global_fetch(Arc::new(move |mut request| {
            let base_url = base_url.clone();
            Box::pin(async move {
                *request.url_mut() = base_url.parse().unwrap();
                Ok(reqwest::Client::new().execute(request).await?)
            })
        }));
        refresh_access_token(
            "refresh",
            pi_durable_rs_js::abort::AbortController::new().signal(),
        )
        .await
        .unwrap_err()
        .to_string()
    }

    // Under Node 24 with undici, `statusText` is the server's reason phrase as sent, `""` when the
    // status line has none, and `""` for `new Response("", { status: 401 })`.
    #[tokio::test]
    async fn token_failure_without_a_body_shows_undici_s_status_text() {
        assert_eq!(
            refresh_error_from_server("HTTP/1.1 401 Token Expired\r\ncontent-length: 0\r\n\r\n")
                .await,
            "OpenAI Codex token refresh failed (401): Token Expired"
        );
        assert_eq!(
            refresh_error_from_server("HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n")
                .await,
            "OpenAI Codex token refresh failed (401): Unauthorized"
        );
        assert_eq!(
            refresh_error_from_server("HTTP/1.1 401 \r\ncontent-length: 0\r\n\r\n").await,
            "OpenAI Codex token refresh failed (401): "
        );
        assert_eq!(
            refresh_error_with(|| http::Response::builder()
                .status(401)
                .body("")
                .unwrap()
                .into())
            .await,
            "OpenAI Codex token refresh failed (401): "
        );
    }
}
