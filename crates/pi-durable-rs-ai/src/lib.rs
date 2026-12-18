//! Model providers, streaming and the model catalog for pi-durable-rs: a Rust implementation of pi-ai, the TypeScript
//! package of the pi coding agent that talks to model APIs (Anthropic, OpenAI, OpenAI Codex and others).
//!
//! The crate root re-exports the core only, side-effect free: no generated catalogs, no provider factories,
//! no api-registry, no OAuth implementations, no compat. Provider factories
//! live under `providers::*`, API implementations under `api::*`. The API modules export their own option types.
//!
//! Re-exports that would bring two items of the same name into the crate root name their items instead of `*`.
//!
//! # Features
//!
//! - `test-hooks`: unstable, and only for the tests of this workspace. It adds test hooks, `types::stub_global_fetch` and
//!   `types::stub_global_web_socket`, which these docs hide. It has no semver guarantee and may change or go away in any
//!   release.

pub mod api;
pub mod auth;
pub mod cache_warming;
pub mod classifier_api_registry;
pub mod env_api_keys;
pub mod image_models;
pub mod images;
pub mod images_api_registry;
pub mod legacy_api_aliases;
pub mod model_catalog;
pub mod models;
pub mod models_store;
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
pub use crate::providers::faux::*;
pub use crate::session_resources::*;
pub use crate::types::*;
pub use crate::utils::diagnostics::*;
pub use crate::utils::event_stream::*;
pub use crate::utils::identity::*;
pub use crate::utils::json_parse::*;
pub use crate::utils::overflow::*;
pub use crate::utils::retry::*;
pub use crate::utils::streaming_json::*;
pub use crate::utils::string_enum::*;
pub use crate::utils::text::{content_text, get_system_message_text, render_system_message_update};
pub use crate::utils::transcript::*;
pub use crate::utils::uuid::uuidv7;
pub use crate::utils::validation::*;
pub use crate::utils::version::PI_AI_VERSION;
