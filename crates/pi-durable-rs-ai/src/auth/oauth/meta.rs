//! Meta Model API OAuth flow
//!
//! RFC 8628 device authorization grant against <https://auth.meta.com> (JSON
//! responses). Meta splits identity from API access: the resulting identity
//! token is not accepted for inference, so it is exchanged for a Model API
//! key via the Muse Code key-mint endpoint (minted keys live about a day).
//! The identity token is stored as `refresh` and the minted key as `access`,
//! so the standard OAuth scheduler re-mints the key when it expires with no
//! bespoke renewal machinery. The identity token itself is not renewable
//! (auth.meta.com answers grant_type=refresh_token with 404 and issues no
//! refresh_token), so a 401/403 from mint means the session is dead and the
//! user must sign in again.
//!
//! `fetch` is `crate::types::global_fetch()`. A request's signal races the request and the body read.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use serde_json::Value;

use crate::auth::oauth::device_code::{
    OAuthDeviceCodePollOptions, OAuthDeviceCodePollResult, poll_oauth_device_code_flow,
};
use crate::auth::oauth::trusted_url::trusted_http_url;
use crate::auth::resolve::timeout_signal;
use crate::auth::types::{
    AuthError, AuthEvent, ModelAuth, OAuthAuth, OAuthCredential, ProviderAuthInteraction,
    auth_error, race_with_signal,
};
use crate::types::global_fetch;
use pi_durable_rs_js::abort::AbortSignal;

// Muse Code CLI client id.
const CLIENT_ID: &str = "1031625952748946";
macro_rules! auth_host {
    () => {
        "https://auth.meta.com"
    };
}
const DEVICE_AUTHORIZATION_URL: &str = concat!(auth_host!(), "/oidc/device/authorization/");
const DEVICE_TOKEN_URL: &str = concat!(auth_host!(), "/oidc/device/token/");
const API_KEY_MINT_URL: &str = "https://api.meta.ai/muse-code/key";
const API_KEY_LIFETIME_MS: f64 = 24.0 * 60.0 * 60.0 * 1000.0;
const REQUEST_TIMEOUT_MS: u64 = 30 * 1000;

#[derive(Clone, Debug)]
struct DeviceAuthorization {
    device_code: String,
    user_code: String,
    verification_uri: String,
    interval_seconds: Option<f64>,
    expires_in_seconds: Option<f64>,
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
}

fn request_signal(signal: &AbortSignal) -> AbortSignal {
    AbortSignal::any(&[timeout_signal(REQUEST_TIMEOUT_MS), signal.clone()])
}

/// A response's status and its JSON body when that is an object or an array (`typeof json === "object"`), else
/// `None`. An array has none of the members the flow reads. `json` is the server's, which nests as deep as
/// `JSON.parse` reads, so it is held in a `DropDeep`.
struct JsonResponse {
    status: u16,
    ok: bool,
    json: Option<pi_durable_rs_js::DropDeep>,
}

async fn post(
    url: &str,
    headers: &[(&str, String)],
    body: String,
    signal: &AbortSignal,
) -> Result<JsonResponse, AuthError> {
    let signal = request_signal(signal);
    let mut request = reqwest::Request::new(reqwest::Method::POST, url.parse()?);
    for (name, value) in headers {
        request.headers_mut().insert(
            reqwest::header::HeaderName::from_bytes(name.as_bytes())?,
            reqwest::header::HeaderValue::from_str(value)?,
        );
    }
    *request.body_mut() = Some(body.into());
    let fetch = global_fetch();
    race_with_signal(
        async move {
            let response = fetch(request).await?;
            let status = response.status();
            Ok(JsonResponse {
                status: status.as_u16(),
                ok: status.is_success(),
                json: read_json(response).await,
            })
        },
        &signal,
    )
    .await
}

async fn read_json(response: reqwest::Response) -> Option<pi_durable_rs_js::DropDeep> {
    let text = response.text().await.ok()?;
    match pi_durable_rs_js::json_parse(&text).ok()? {
        json @ (Value::Object(_) | Value::Array(_)) => Some(pi_durable_rs_js::DropDeep(json)),
        _ => None,
    }
}

fn form(pairs: &[(&str, &str)]) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

fn error_detail(json: Option<&Value>) -> String {
    for key in ["error_description", "detail", "message", "error"] {
        if let Some(Value::String(value)) = json.and_then(|json| json.get(key))
            && !pi_durable_rs_js::trim(value).is_empty()
        {
            return format!(": {}", pi_durable_rs_js::trim(value));
        }
    }
    String::new()
}

fn positive_number(value: Option<&Value>) -> Option<f64> {
    value
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value > 0.0)
}

fn non_empty_string(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::String(value)) if !value.is_empty() => Some(value.clone()),
        _ => None,
    }
}

/// `JSON.stringify(json)`, which throws `RangeError: Maximum call stack size exceeded` for a body nested past the
/// stack.
fn json_text(json: Option<&Value>) -> Result<String, pi_durable_rs_js::StackOverflow> {
    match json {
        Some(json) => pi_durable_rs_js::try_stringify(json),
        None => Ok("null".into()),
    }
}

fn form_headers() -> Vec<(&'static str, String)> {
    vec![
        ("content-type", "application/x-www-form-urlencoded".into()),
        ("accept", "application/json".into()),
    ]
}

async fn start_device_authorization(
    signal: &AbortSignal,
) -> Result<DeviceAuthorization, AuthError> {
    let response = post(
        DEVICE_AUTHORIZATION_URL,
        &form_headers(),
        form(&[("client_id", CLIENT_ID)]),
        signal,
    )
    .await?;
    let json = response.json.as_deref();
    if !response.ok {
        return Err(auth_error(format!(
            "Meta device authorization failed with status {}{}",
            response.status,
            error_detail(json)
        )));
    }
    let device_code = non_empty_string(json.and_then(|json| json.get("device_code")));
    let user_code = non_empty_string(json.and_then(|json| json.get("user_code")));
    let verification_uri =
        trusted_http_url(json.and_then(|json| json.get("verification_uri_complete")))
            .or_else(|| trusted_http_url(json.and_then(|json| json.get("verification_uri"))));
    let (Some(device_code), Some(user_code), Some(verification_uri)) =
        (device_code, user_code, verification_uri)
    else {
        return Err(auth_error(format!(
            "Invalid Meta device authorization response: {}",
            json_text(json)?
        )));
    };
    Ok(DeviceAuthorization {
        device_code,
        user_code,
        verification_uri,
        interval_seconds: positive_number(json.and_then(|json| json.get("interval"))),
        expires_in_seconds: positive_number(json.and_then(|json| json.get("expires_in"))),
    })
}

async fn poll_for_identity_token(
    device: &DeviceAuthorization,
    signal: &AbortSignal,
) -> Result<String, AuthError> {
    let device_code = device.device_code.clone();
    let poll_signal = signal.clone();
    poll_oauth_device_code_flow(OAuthDeviceCodePollOptions {
        interval_seconds: device.interval_seconds,
        expires_in_seconds: device.expires_in_seconds,
        wait_before_first_poll: true,
        signal: signal.clone(),
        poll: Box::new(move || {
            let device_code = device_code.clone();
            let signal = poll_signal.clone();
            async move {
                let response = post(
                    DEVICE_TOKEN_URL,
                    &form_headers(),
                    form(&[
                        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                        ("device_code", &device_code),
                        ("client_id", CLIENT_ID),
                    ]),
                    &signal,
                )
                .await?;
                let json = response.json.as_deref();
                if response.ok
                    && let Some(access_token) =
                        non_empty_string(json.and_then(|json| json.get("access_token")))
                {
                    return Ok(OAuthDeviceCodePollResult::Complete {
                        value: access_token,
                    });
                }
                let error = json
                    .and_then(|json| json.get("error"))
                    .and_then(Value::as_str);
                Ok(match error {
                    Some("authorization_pending") => OAuthDeviceCodePollResult::Pending,
                    Some("slow_down") => OAuthDeviceCodePollResult::SlowDown {
                        interval_seconds: positive_number(
                            json.and_then(|json| json.get("interval")),
                        ),
                    },
                    Some("access_denied") => OAuthDeviceCodePollResult::Failed {
                        message: "Meta login was denied.".into(),
                    },
                    Some("expired_token") => OAuthDeviceCodePollResult::Failed {
                        message: "Meta device authorization expired. Please restart login.".into(),
                    },
                    _ => OAuthDeviceCodePollResult::Failed {
                        message: format!(
                            "Meta device token request failed with status {}{}",
                            response.status,
                            error_detail(json)
                        ),
                    },
                })
            }
            .boxed()
        }),
    })
    .await
}

/// Exchange an identity token for a Model API key. Keys are valid for about a day.
async fn mint_api_key(
    identity_token: String,
    signal: &AbortSignal,
) -> Result<OAuthCredential, AuthError> {
    let response = post(
        API_KEY_MINT_URL,
        &[
            ("accept", "application/json".into()),
            ("authorization", format!("Bearer {identity_token}")),
            ("content-type", "application/json".into()),
            ("x-api-version", "1.0.0".into()),
        ],
        "{}".into(),
        signal,
    )
    .await?;
    let json = response.json.as_deref();
    if response.status == 401 || response.status == 403 {
        // Identity token is not renewable (see file header); only a fresh device flow helps.
        return Err(auth_error(format!(
            "Meta session expired (status {}). Run `/login meta` to sign in again.{}",
            response.status,
            error_detail(json)
        )));
    }
    if !response.ok {
        return Err(auth_error(format!(
            "Meta API key mint failed with status {}{}",
            response.status,
            error_detail(json)
        )));
    }
    let Some(api_key) = non_empty_string(json.and_then(|json| json.get("api_key"))) else {
        let action_url = trusted_http_url(json.and_then(|json| json.get("action_url")));
        return Err(auth_error(format!(
            "Meta did not issue an API key.{}",
            action_url
                .map(|url| format!(" Complete setup at {url}"))
                .unwrap_or_default()
        )));
    };
    Ok(OAuthCredential {
        refresh: identity_token,
        access: api_key,
        expires: now_ms() + API_KEY_LIFETIME_MS,
        ..OAuthCredential::default()
    })
}

async fn login_meta(interaction: ProviderAuthInteraction) -> Result<OAuthCredential, AuthError> {
    let result = async {
        let device = start_device_authorization(&interaction.signal).await?;
        interaction.notify(AuthEvent::DeviceCode {
            user_code: device.user_code.clone(),
            verification_uri: device.verification_uri.clone(),
            verification_uri_complete: None,
            open_browser_on_confirm: None,
            copy_code_on_confirm: None,
            interval_seconds: device.interval_seconds,
            expires_in_seconds: device.expires_in_seconds,
        });
        let identity_token = poll_for_identity_token(&device, &interaction.signal).await?;
        interaction.notify(AuthEvent::Progress {
            message: "Enabling Meta Model API access...".into(),
        });
        mint_api_key(identity_token, &interaction.signal).await
    }
    .await;
    // An in-flight fetch rejects with a DOMException on abort; the login UI matches on this message.
    result.map_err(|error| {
        if interaction.signal.aborted() {
            auth_error("Login cancelled")
        } else {
            error
        }
    })
}

/// `metaOAuth`.
pub fn meta_oauth() -> OAuthAuth {
    OAuthAuth {
        name: "Meta (Muse subscription)".into(),
        is_subscription: Some(true),
        login_label: Some("Sign in with Meta".into()),
        signed_in_label: None,

        login: Arc::new(|interaction, _| login_meta(interaction).boxed()),

        refresh: Arc::new(|credential, signal| {
            async move { mint_api_key(credential.refresh, &signal).await }.boxed()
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
    use serde_json::json;

    use super::*;

    #[test]
    fn error_detail_takes_the_first_non_blank_field() {
        let json = json!({ "error": "bad", "message": "  " , "detail": " why " });
        assert_eq!(error_detail(Some(&json)), ": why");
        assert_eq!(error_detail(Some(&json!(["error"]))), "");
        assert_eq!(error_detail(None), "");
        // `String.prototype.trim` strips U+FEFF and keeps U+0085, unlike `str::trim`.
        let json = json!({ "error": "\u{85}", "message": " \u{feff} ", "detail": "x" });
        assert_eq!(error_detail(Some(&json)), ": x");
        assert_eq!(
            error_detail(Some(&json!({ "error": "\u{85}" }))),
            ": \u{85}"
        );
        assert_eq!(positive_number(Some(&json!(5))), Some(5.0));
        assert_eq!(positive_number(Some(&json!(0))), None);
        assert_eq!(positive_number(Some(&json!("5"))), None);
    }

    async fn read(body: &'static str) -> Option<pi_durable_rs_js::DropDeep> {
        read_json(reqwest::Response::from(http::Response::new(body))).await
    }

    #[tokio::test]
    async fn keeps_object_and_array_bodies_as_json_text_writes_them() {
        let array = read("[1,\"a\"]").await;
        assert_eq!(json_text(array.as_deref()), Ok("[1,\"a\"]".to_string()));
        let object = read("{\"error\":\"x\"}").await;
        assert_eq!(
            json_text(object.as_deref()),
            Ok("{\"error\":\"x\"}".to_string())
        );
        assert!(read("5").await.is_none());
        assert!(read("null").await.is_none());
        assert!(read("not json").await.is_none());
        assert_eq!(json_text(None), Ok("null".to_string()));
    }

    #[test]
    fn json_text_of_a_body_nested_past_the_stack_is_a_range_error() {
        let mut deep = json!([]);
        for _ in 0..pi_durable_rs_js::MAX_DEPTH {
            deep = Value::Array(vec![deep]);
        }
        assert_eq!(json_text(Some(&deep)), Err(pi_durable_rs_js::StackOverflow));
        pi_durable_rs_js::drop_deep(deep);
    }

    #[tokio::test]
    async fn to_auth_uses_the_minted_key() {
        let auth = meta_oauth()
            .to_auth(OAuthCredential {
                access: "key".into(),
                ..OAuthCredential::default()
            })
            .await
            .unwrap();
        assert_eq!(auth.api_key.as_deref(), Some("key"));
    }
}
