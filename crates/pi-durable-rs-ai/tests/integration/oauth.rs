//! Test helper for resolving API keys from ~/.pi/agent/auth.json
//!
//! Supports both API key and OAuth credentials.
//! OAuth tokens are automatically refreshed if expired and saved back to auth.json.
//!
//! Only tests that need credentials call it, and those are ignored (`credentials: ...`). The OAuth flows come from
//! `auth/oauth/load.rs` for the two built-in providers with OAuth, anthropic and openai-codex.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use pi_durable_rs_ai::auth::oauth::load::{load_anthropic_oauth, load_openai_codex_oauth};
use pi_durable_rs_ai::auth::types::{OAuthAuth, OAuthCredential};
use pi_durable_rs_js::abort::AbortController;
use serde_json::{Map, Value};

fn auth_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();
    PathBuf::from(home)
        .join(".pi")
        .join("agent")
        .join("auth.json")
}

type AuthStorage = Map<String, Value>;

fn load_auth_storage() -> AuthStorage {
    let path = auth_path();
    if !path.exists() {
        return AuthStorage::new();
    }
    std::fs::read_to_string(&path)
        .ok()
        .and_then(|content| serde_json::from_str::<Value>(&content).ok())
        .and_then(|value| match value {
            Value::Object(storage) => Some(storage),
            _ => None,
        })
        .unwrap_or_default()
}

fn save_auth_storage(storage: &AuthStorage) -> std::io::Result<()> {
    let path = auth_path();
    let config_dir = path.parent().expect("auth.json has a parent directory");
    if !config_dir.exists() {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(config_dir)?;
    }
    std::fs::write(
        &path,
        pi_durable_rs_js::stringify_pretty(&Value::Object(storage.clone()), 2),
    )?;
    #[cfg(unix)]
    std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
    Ok(())
}

/// The OAuth flow of the built-in provider `provider`.
async fn builtin_oauth(provider: &str) -> Option<OAuthAuth> {
    match provider {
        "anthropic" => load_anthropic_oauth().await.ok(),
        "openai-codex" => load_openai_codex_oauth().await.ok(),
        _ => None,
    }
}

fn date_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
}

/// Resolve API key for a provider from ~/.pi/agent/auth.json
///
/// For API key credentials, returns the key directly.
/// For OAuth credentials, returns the access token (refreshing if expired and saving back).
pub async fn resolve_api_key(provider: &str) -> Option<String> {
    let mut storage = load_auth_storage();
    let entry = storage.get(provider)?.clone();

    match entry.get("type").and_then(Value::as_str) {
        Some("api_key") => entry.get("key").and_then(Value::as_str).map(str::to_owned),
        Some("oauth") => {
            let oauth = builtin_oauth(provider).await?;
            let mut credential: OAuthCredential = serde_json::from_value(entry).ok()?;
            if date_now() >= credential.expires {
                match oauth
                    .refresh(credential, AbortController::new().signal().clone())
                    .await
                {
                    Ok(refreshed) => credential = refreshed,
                    Err(error) => {
                        println!(
                            "{}",
                            pi_durable_rs_js::stringify(&Value::String(error.to_string()))
                        );
                        return None;
                    }
                }
            }
            let mut stored = Map::new();
            stored.insert("type".into(), Value::String("oauth".into()));
            if let Value::Object(fields) = serde_json::to_value(&credential).ok()? {
                stored.extend(fields);
            }
            storage.insert(provider.to_owned(), Value::Object(stored));
            save_auth_storage(&storage).ok()?;
            oauth.to_auth(credential).await.ok()?.api_key
        }
        _ => None,
    }
}
