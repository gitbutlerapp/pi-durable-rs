//! Port of packages/ai/src/auth/oauth/anthropic.ts at upstream 0b251093e.
//!
//! Anthropic OAuth flow (Claude Pro/Max)
//!
//! NOTE: This module uses Node.js http.createServer for the OAuth callback server.
//! It is only intended for CLI use, not browser environments.
//!
//! Deviations:
//! - `fetch` is `crate::types::global_fetch()`; the request signal races the request and the body read.
//! - `formatErrorDetails` prints `Error: <message>` and the `source()` chain as `cause=`; Rust errors have no
//!   name, `code`, `errno` or stack.

use std::error::Error;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures::FutureExt;
use serde_json::{Value, json};

use crate::auth::oauth::callback_server::{
    CallbackOrManualInput, ManualInputPrompt, OAuthCallbackServer, OAuthCallbackServerOptions,
    start_oauth_callback_server, wait_for_callback_or_manual_input,
};
use crate::auth::oauth::pkce::generate_pkce;
use crate::auth::resolve::timeout_signal;
use crate::auth::types::{
    AuthError, AuthEvent, AuthPrompt, AuthPromptKind, AuthSelectOption, ModelAuth, OAuthAuth,
    OAuthCredential, ProviderAuthInteraction, auth_error, race_with_signal,
};
use crate::types::global_fetch;
use crate::utils::provider_env::get_provider_env_value;
use pi_js::abort::AbortSignal;

fn decode(s: &str) -> String {
    String::from_utf8(STANDARD.decode(s).unwrap_or_default()).unwrap_or_default()
}

static CLIENT_ID: LazyLock<String> =
    LazyLock::new(|| decode("OWQxYzI1MGEtZTYxYi00NGQ5LTg4ZWQtNTk0NGQxOTYyZjVl"));
const AUTHORIZE_URL: &str = "https://claude.ai/oauth/authorize";
const TOKEN_URL: &str = "https://platform.claude.com/v1/oauth/token";
static CALLBACK_HOST: LazyLock<String> = LazyLock::new(|| {
    get_provider_env_value("PI_OAUTH_CALLBACK_HOST", None).unwrap_or_else(|| "127.0.0.1".into())
});
// Preferred so the port can be forwarded into containers or over SSH. Anthropic accepts any loopback port,
// so login falls back to a free port when this one cannot be bound (#10571).
const CALLBACK_PORT: u16 = 53692;
const CALLBACK_PATH: &str = "/callback";
static REDIRECT_URI: LazyLock<String> =
    LazyLock::new(|| format!("http://localhost:{CALLBACK_PORT}{CALLBACK_PATH}"));
const COPY_CODE_REDIRECT_URI: &str = "https://platform.claude.com/oauth/code/callback";
const ANTHROPIC_BROWSER_LOGIN_METHOD: &str = "browser";
const ANTHROPIC_COPY_CODE_LOGIN_METHOD: &str = "copy_code";
const SCOPES: &str = "org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload";

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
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
    let value = pi_js::trim(input);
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

fn format_error_details(error: &(dyn Error + 'static)) -> String {
    let mut details = vec![format!("Error: {error}")];
    if let Some(cause) = error.source() {
        details.push(format!("cause={}", format_error_details(cause)));
    }
    details.join("; ")
}

async fn post_json(url: &str, body: Value, signal: &AbortSignal) -> Result<String, AuthError> {
    let signal = AbortSignal::any(&[signal.clone(), timeout_signal(30_000)]);
    let mut request = reqwest::Request::new(reqwest::Method::POST, url.parse()?);
    let headers = request.headers_mut();
    headers.insert(
        reqwest::header::CONTENT_TYPE,
        reqwest::header::HeaderValue::from_static("application/json"),
    );
    headers.insert(
        reqwest::header::ACCEPT,
        reqwest::header::HeaderValue::from_static("application/json"),
    );
    *request.body_mut() = Some(pi_js::stringify(&body).into());
    let fetch = global_fetch();
    let (status, ok, response_body) = race_with_signal(
        async move {
            let response = fetch(request).await?;
            let status = response.status();
            let text = response.text().await?;
            Ok::<_, AuthError>((status.as_u16(), status.is_success(), text))
        },
        &signal,
    )
    .await?;

    if !ok {
        return Err(auth_error(format!(
            "HTTP request failed. status={status}; url={url}; body={response_body}"
        )));
    }

    Ok(response_body)
}

/// The fields of a token response; JSON without them leaves them empty, as upstream's unchecked cast does.
fn credential_from_token_response(data: &Value) -> OAuthCredential {
    let text = |key: &str| {
        data.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let expires_in = data
        .get("expires_in")
        .and_then(Value::as_f64)
        .unwrap_or(f64::NAN);
    OAuthCredential {
        refresh: text("refresh_token"),
        access: text("access_token"),
        expires: now_ms() + expires_in * 1000.0 - 5.0 * 60.0 * 1000.0,
        ..OAuthCredential::default()
    }
}

async fn exchange_authorization_code(
    code: &str,
    state: &str,
    verifier: &str,
    redirect_uri: &str,
    signal: &AbortSignal,
) -> Result<OAuthCredential, AuthError> {
    let response_body = post_json(
        TOKEN_URL,
        json!({
            "grant_type": "authorization_code",
            "client_id": *CLIENT_ID,
            "code": code,
            "state": state,
            "redirect_uri": redirect_uri,
            "code_verifier": verifier,
        }),
        signal,
    )
    .await
    .map_err(|error| {
        auth_error(format!(
            "Token exchange request failed. url={TOKEN_URL}; redirect_uri={redirect_uri}; response_type=authorization_code; details={}",
            format_error_details(error.as_ref())
        ))
    })?;

    // The server's JSON nests as deep as `JSON.parse` reads; dropped without recursion.
    let token_data = pi_js::DropDeep(pi_js::json_parse(&response_body).map_err(|error| {
        auth_error(format!(
            "Token exchange returned invalid JSON. url={TOKEN_URL}; body={response_body}; details={}",
            format_error_details(&error)
        ))
    })?);

    Ok(credential_from_token_response(&token_data))
}

fn authorize_url(redirect_uri: &str, challenge: &str, verifier: &str) -> String {
    let auth_params = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs([
            ("code", "true"),
            ("client_id", CLIENT_ID.as_str()),
            ("response_type", "code"),
            ("redirect_uri", redirect_uri),
            ("scope", SCOPES),
            ("code_challenge", challenge),
            ("code_challenge_method", "S256"),
            ("state", verifier),
        ])
        .finish();
    format!("{AUTHORIZE_URL}?{auth_params}")
}

async fn login_anthropic(
    interaction: ProviderAuthInteraction,
) -> Result<OAuthCredential, AuthError> {
    let pkce = generate_pkce().await;
    let verifier = pkce.verifier.clone();
    let start_callback_server = |port: u16| {
        let verifier = verifier.clone();
        let signal = interaction.signal.clone();
        start_oauth_callback_server(OAuthCallbackServerOptions {
            provider_name: "Anthropic".into(),
            host: CALLBACK_HOST.clone(),
            port,
            path: CALLBACK_PATH.into(),
            redirect_host: Some("localhost".into()),
            state: Some(verifier),
            complete: Arc::new(|code| async move { Ok(code) }.boxed()),
            signal: Some(signal),
            timeout_ms: None,
        })
    };
    // Without a callback server, login continues with the pasted redirect URL.
    let callback: Option<OAuthCallbackServer<String>> =
        match start_callback_server(CALLBACK_PORT).await {
            Ok(server) => Some(server),
            Err(_) => start_callback_server(0).await.ok(),
        };
    let redirect_uri = callback
        .as_ref()
        .map(|callback| callback.redirect_uri.clone())
        .unwrap_or_else(|| REDIRECT_URI.clone());

    let result = async {
        interaction.notify(AuthEvent::AuthUrl {
            url: authorize_url(&redirect_uri, &pkce.challenge, &verifier),
            instructions: Some(
                "Complete login in your browser. If the browser is on another machine, paste the final redirect URL here."
                    .into(),
            ),
        });

        let result = wait_for_callback_or_manual_input(
            &interaction,
            callback.as_ref(),
            ManualInputPrompt {
                message: "Complete login in your browser, or paste the authorization code / redirect URL here:"
                    .into(),
                placeholder: redirect_uri.clone(),
            },
        )
        .await?;
        let mut state = verifier.clone();
        let code = match result {
            CallbackOrManualInput::Callback { value } => Some(value),
            CallbackOrManualInput::Manual { input } => {
                let parsed = parse_authorization_input(&input);
                if let Some(parsed_state) = parsed.state.as_ref().filter(|state| !state.is_empty())
                    && *parsed_state != verifier
                {
                    return Err(auth_error("OAuth state mismatch"));
                }
                if let Some(parsed_state) = parsed.state {
                    state = parsed_state;
                }
                parsed.code
            }
        };

        let Some(code) = code.filter(|code| !code.is_empty()) else {
            return Err(auth_error("Missing authorization code"));
        };
        interaction.notify(AuthEvent::Progress {
            message: "Exchanging authorization code for tokens...".into(),
        });
        exchange_authorization_code(&code, &state, &verifier, &redirect_uri, &interaction.signal).await
    }
    .await;
    if let Some(callback) = &callback {
        callback.close();
    }
    result
}

async fn login_anthropic_copy_code(
    interaction: ProviderAuthInteraction,
) -> Result<OAuthCredential, AuthError> {
    let pkce = generate_pkce().await;
    interaction.notify(AuthEvent::AuthUrl {
        url: authorize_url(COPY_CODE_REDIRECT_URI, &pkce.challenge, &pkce.verifier),
        instructions: Some(
            "Complete login in your browser, then copy the code Anthropic shows and paste it here."
                .into(),
        ),
    });

    let input = interaction
        .prompt(AuthPrompt {
            signal: Some(interaction.signal.clone()),
            kind: AuthPromptKind::ManualCode {
                message: "Paste the code Anthropic shows after you sign in:".into(),
                placeholder: Some("code#state".into()),
            },
        })
        .await?;
    let parsed = parse_authorization_input(&input);
    if let Some(state) = parsed.state.as_ref().filter(|state| !state.is_empty())
        && *state != pkce.verifier
    {
        return Err(auth_error("OAuth state mismatch"));
    }
    let Some(code) = parsed.code.filter(|code| !code.is_empty()) else {
        return Err(auth_error("Missing authorization code"));
    };
    interaction.notify(AuthEvent::Progress {
        message: "Exchanging authorization code for tokens...".into(),
    });
    exchange_authorization_code(
        &code,
        parsed.state.as_deref().unwrap_or(&pkce.verifier),
        &pkce.verifier,
        COPY_CODE_REDIRECT_URI,
        &interaction.signal,
    )
    .await
}

/// Refresh Anthropic OAuth token
async fn refresh_anthropic_token(
    refresh_token: &str,
    signal: &AbortSignal,
) -> Result<OAuthCredential, AuthError> {
    let response_body = post_json(
        TOKEN_URL,
        json!({
            "grant_type": "refresh_token",
            "client_id": *CLIENT_ID,
            "refresh_token": refresh_token,
        }),
        signal,
    )
    .await
    .map_err(|error| {
        auth_error(format!(
            "Anthropic token refresh request failed. url={TOKEN_URL}; details={}",
            format_error_details(error.as_ref())
        ))
    })?;

    let data = pi_js::DropDeep(pi_js::json_parse(&response_body).map_err(|error| {
        auth_error(format!(
            "Anthropic token refresh returned invalid JSON. url={TOKEN_URL}; body={response_body}; details={}",
            format_error_details(&error)
        ))
    })?);

    Ok(credential_from_token_response(&data))
}

/// `anthropicOAuth`.
pub fn anthropic_oauth() -> OAuthAuth {
    OAuthAuth {
        name: "Anthropic (Claude Pro/Max)".into(),
        is_subscription: Some(true),
        login_label: None,

        login: Arc::new(|interaction, _| {
            async move {
                let method = interaction
                    .prompt(AuthPrompt {
                        signal: None,
                        kind: AuthPromptKind::Select {
                            message: "Select Anthropic login method:".into(),
                            options: vec![
                                AuthSelectOption {
                                    id: ANTHROPIC_BROWSER_LOGIN_METHOD.into(),
                                    label: "Browser login (default)".into(),
                                    description: None,
                                },
                                AuthSelectOption {
                                    id: ANTHROPIC_COPY_CODE_LOGIN_METHOD.into(),
                                    label: "Copy code login (headless)".into(),
                                    description: None,
                                },
                            ],
                        },
                    })
                    .await?;

                if method == ANTHROPIC_COPY_CODE_LOGIN_METHOD {
                    return login_anthropic_copy_code(interaction).await;
                }
                if method != ANTHROPIC_BROWSER_LOGIN_METHOD {
                    return Err(auth_error(format!(
                        "Unknown Anthropic login method: {method}"
                    )));
                }

                login_anthropic(interaction).await
            }
            .boxed()
        }),

        refresh: Arc::new(|credential, signal| {
            async move { refresh_anthropic_token(&credential.refresh, &signal).await }.boxed()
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
    use super::*;

    #[test]
    fn parses_pasted_codes_urls_and_queries() {
        let url = parse_authorization_input(" http://localhost:53692/callback?code=c&state=s ");
        assert_eq!(
            (url.code.as_deref(), url.state.as_deref()),
            (Some("c"), Some("s"))
        );
        let hash = parse_authorization_input("c#s#x");
        assert_eq!(
            (hash.code.as_deref(), hash.state.as_deref()),
            (Some("c"), Some("s"))
        );
        let query = parse_authorization_input("code=c&state=s");
        assert_eq!(
            (query.code.as_deref(), query.state.as_deref()),
            (Some("c"), Some("s"))
        );
        let bare = parse_authorization_input("c");
        assert_eq!((bare.code.as_deref(), bare.state), (Some("c"), None));
        assert!(parse_authorization_input("  ").code.is_none());
        // `String.prototype.trim` strips U+FEFF and keeps U+0085, unlike `str::trim`.
        assert!(parse_authorization_input(" \u{feff} ").code.is_none());
        let bom = parse_authorization_input("\u{feff}c\u{feff}");
        assert_eq!((bom.code.as_deref(), bom.state), (Some("c"), None));
        let nel = parse_authorization_input("\u{85}c");
        assert_eq!((nel.code.as_deref(), nel.state), (Some("\u{85}c"), None));
        assert_eq!(CLIENT_ID.as_str(), "9d1c250a-e61b-44d9-88ed-5944d1962f5e");
    }
}
