//! Port of packages/ai/src/index.ts at upstream 0b251093e.
//!
//! Core only, side-effect free: no generated catalogs, no provider factories,
//! no api-registry, no OAuth implementations, no compat. Provider factories
//! live under `providers::*`, API implementations under `api::*`.
//!
//! Not ported:
//! - The type re-exports of the API option types (`AnthropicOptions`, `OpenAICodexResponsesOptions`, ...): their
//!   API modules are ported by their own tasks, phase 7 for most, and export them from there.
//! - The extension OAuth type re-exports of compat/extension-oauth-types.ts: phase 7 (see `oauth.rs`).
//!
//! Deviations:
//! - api/lazy.ts is a JavaScript lazy-loading shim that sync/paths.toml leaves out; `lazyStream` and
//!   `LazyStreamObserver` live in `utils::event_stream`, which this file re-exports.
//! - Re-exports that would bring two items of the same name into the crate root name their items instead of `*`.

pub mod api;
pub mod auth;
pub mod cache_warming;
pub mod env_api_keys;
pub mod image_models;
pub mod images;
pub mod images_api_registry;
pub mod legacy_api_aliases;
pub mod model_catalog;
pub mod models;
pub mod models_store;
pub mod oauth;
pub mod providers;
pub mod session_resources;
pub mod telemetry;
pub mod types;
pub mod utils;

pub use crate::auth::context::*;
pub use crate::auth::credential_store::*;
pub use crate::auth::helpers::*;
pub use crate::auth::types::*;
pub use crate::cache_warming::*;
pub use crate::models::*;
pub use crate::models_store::*;
#[allow(unused_imports, reason = "the file is a stub until its task ports it")]
pub use crate::providers::faux::*;
pub use crate::session_resources::*;
pub use crate::types::*;
pub use crate::utils::diagnostics::*;
pub use crate::utils::event_stream::*;
pub use crate::utils::identity::*;
pub use crate::utils::json_parse::*;
pub use crate::utils::overflow::*;
#[allow(unused_imports, reason = "the file is a stub until its task ports it")]
pub use crate::utils::retry::*;
pub use crate::utils::streaming_json::*;
pub use crate::utils::string_enum::*;
pub use crate::utils::text::{content_text, get_system_message_text, render_system_message_update};
pub use crate::utils::transcript::*;
pub use crate::utils::uuid::uuidv7;
pub use crate::utils::validation::*;
pub use crate::utils::version::PI_AI_VERSION;
