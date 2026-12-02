//! Port of packages/ai/src/auth/context.ts at upstream 0b251093e.
//!
//! Upstream imports `node:fs` and `node:os` dynamically so browser bundles do not resolve them; Rust reads the
//! process environment with `std::env` and checks files with `tokio::fs`. The home directory is `$HOME`, as Node's
//! `os.homedir()` reads it on Unix.

use std::sync::Arc;

use crate::auth::types::AuthContext;

fn get_process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// `value.trim().length > 0 ? value : undefined`, with JavaScript's `trim`.
fn non_blank(value: String) -> Option<String> {
    (!pi_js::trim(&value).is_empty()).then_some(value)
}

fn homedir() -> String {
    std::env::var("HOME").unwrap_or_default()
}

struct DefaultProviderAuthContext;

#[async_trait::async_trait]
impl AuthContext for DefaultProviderAuthContext {
    async fn env(&self, name: &str) -> Option<String> {
        get_process_env(name).and_then(non_blank)
    }

    async fn file_exists(&self, path: &str) -> bool {
        let mut resolved = path.to_owned();
        if let Some(rest) = resolved.strip_prefix('~') {
            resolved = format!("{}{rest}", homedir());
        }
        tokio::fs::metadata(&resolved).await.is_ok()
    }
}

/// Default auth context: env vars from `process.env` (undefined in browsers),
/// file existence via node:fs (always false in browsers).
pub fn default_provider_auth_context() -> Arc<dyn AuthContext> {
    Arc::new(DefaultProviderAuthContext)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reads_non_blank_env_values_and_checks_files() {
        let ctx = default_provider_auth_context();
        assert_eq!(ctx.env("PI_AI_AUTH_CONTEXT_TEST_UNSET").await, None);
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("present");
        std::fs::write(&file, "x").unwrap();
        assert!(ctx.file_exists(file.to_str().unwrap()).await);
        assert!(
            !ctx.file_exists(dir.path().join("missing").to_str().unwrap())
                .await
        );
        assert!(!ctx.file_exists("~/pi-ai-auth-context-test-missing").await);
    }

    #[test]
    fn blank_values_are_blank_as_javascript_trims_them() {
        // `String.prototype.trim` strips U+FEFF and keeps U+0085, unlike `str::trim`.
        assert_eq!(non_blank(" \u{feff} ".to_owned()), None);
        assert_eq!(non_blank("\u{85}".to_owned()).as_deref(), Some("\u{85}"));
        assert_eq!(non_blank(" key ".to_owned()).as_deref(), Some(" key "));
    }
}
