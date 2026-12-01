//! Port of packages/ai/src/auth/oauth/load.ts at upstream 0b251093e.
//!
//! Rust has no dynamic import, so each loader calls its flow module's constructor. `registerBundledOAuthFlowLoaders`
//! stays: a host can supply flows that win over the built-in ones, as Bun binaries do upstream.
//!
//! The flows of openai-chatgpt.ts, github-copilot.ts, openrouter.ts, kimi-coding.ts, xai.ts and radius.ts come in
//! phase 7 (sync/paths.toml). Until then their loaders reject with "<flow> OAuth is not ported yet", unless a host
//! registered bundled loaders.

use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;

use crate::auth::oauth::{anthropic, meta, openai_codex};
use crate::auth::types::{AuthError, OAuthAuth, auth_error};

/// A loader of one flow: `() => OAuthAuth | Promise<OAuthAuth>`.
pub type OAuthFlowLoader =
    Arc<dyn Fn() -> BoxFuture<'static, Result<OAuthAuth, AuthError>> + Send + Sync>;

/// The options of the Radius flow loader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RadiusOAuthOptions {
    pub name: String,
    pub gateway: String,
}

/// `(options: { name: string; gateway: string }) => OAuthAuth | Promise<OAuthAuth>`.
pub type RadiusOAuthFlowLoader = Arc<
    dyn Fn(RadiusOAuthOptions) -> BoxFuture<'static, Result<OAuthAuth, AuthError>> + Send + Sync,
>;

#[derive(Clone)]
pub struct OAuthFlowLoaders {
    pub anthropic: OAuthFlowLoader,
    pub openai_codex: OAuthFlowLoader,
    pub openai_chatgpt: OAuthFlowLoader,
    pub github_copilot: OAuthFlowLoader,
    pub openrouter: OAuthFlowLoader,
    pub kimi_coding: OAuthFlowLoader,
    pub meta: OAuthFlowLoader,
    pub xai: OAuthFlowLoader,
    pub radius: RadiusOAuthFlowLoader,
}

static BUNDLED_LOADERS: RwLock<Option<OAuthFlowLoaders>> = RwLock::new(None);

/// Registers statically bundled OAuth flows for standalone Bun binaries.
pub fn register_bundled_oauth_flow_loaders(loaders: OAuthFlowLoaders) {
    *BUNDLED_LOADERS.write() = Some(loaders);
}

fn bundled_loaders() -> Option<OAuthFlowLoaders> {
    BUNDLED_LOADERS.read().clone()
}

fn not_ported(flow: &str) -> AuthError {
    auth_error(format!("{flow} OAuth is not ported yet"))
}

pub async fn load_anthropic_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.anthropic)().await;
    }
    Ok(anthropic::anthropic_oauth())
}

pub async fn load_openai_codex_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.openai_codex)().await;
    }
    Ok(openai_codex::openai_codex_oauth())
}

pub async fn load_openai_chatgpt_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.openai_chatgpt)().await;
    }
    Err(not_ported("OpenAI ChatGPT"))
}

pub async fn load_github_copilot_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.github_copilot)().await;
    }
    Err(not_ported("GitHub Copilot"))
}

pub async fn load_openrouter_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.openrouter)().await;
    }
    Err(not_ported("OpenRouter"))
}

pub async fn load_kimi_coding_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.kimi_coding)().await;
    }
    Err(not_ported("Kimi Coding"))
}

pub async fn load_meta_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.meta)().await;
    }
    Ok(meta::meta_oauth())
}

pub async fn load_xai_oauth() -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.xai)().await;
    }
    Err(not_ported("xAI"))
}

pub async fn load_radius_oauth(options: RadiusOAuthOptions) -> Result<OAuthAuth, AuthError> {
    if let Some(loaders) = bundled_loaders() {
        return (loaders.radius)(options).await;
    }
    Err(not_ported("Radius"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn loads_the_ported_flows() {
        assert_eq!(
            load_meta_oauth().await.unwrap().name,
            "Meta (Muse subscription)"
        );
        assert_eq!(
            load_xai_oauth().await.unwrap_err().to_string(),
            "xAI OAuth is not ported yet"
        );
    }
}
