//! Port of packages/ai/src/utils/identity.ts at upstream 0b251093e. Task ai-models-src: replace this stub.
//!
//! Early: the `ClientIdentity` types are needed by ai-types (`ProviderRequestOptions.identity`). Task ai-models-src
//! ports the rest of the file.

use serde::{Deserialize, Serialize};

use crate::types::deserialize_some;

// early: needed by ai-types
/// The `User-Agent` sent to providers:
/// - `"detailed"`: `pi/<version> (<platform>; <runtime>/<runtime version>; <arch>)`, or `pi/<version> (browser)`
///   outside Node.js and Bun.
/// - `"short"`: `pi`.
/// - `{ custom }`: the given value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UserAgentMode {
    Short,
    Detailed,
    Custom(String),
}

// early: needed by ai-types
/// Who requests are attributed to. `getAttributionHeaders()` maps the fields to each provider's headers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientAttribution {
    /// App name: OpenRouter app title, NVIDIA invoke origin (first letter upper-cased), OpenCode client.
    pub name: String,
    /// App URL: OpenRouter `HTTP-Referer`, the app's identity in OpenRouter's rankings, grouped by origin.
    pub url: String,
    /// App categories, e.g. `["cli-agent"]`: OpenRouter `X-OpenRouter-Categories`, comma-separated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub categories: Option<Vec<String>>,
}

// early: needed by ai-types
/// How pi-ai identifies the calling app to providers. Every field is optional; absent fields use pi-ai's defaults:
/// a detailed `User-Agent` with pi-ai's version and no attribution headers. Plain JSON, so it can be persisted.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientIdentity {
    /// Default: `"detailed"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<UserAgentMode>,
    /// Provider attribution headers. Absent or `null`: none; `null` also turns off attribution set by a merged
    /// identity. `Some(None)` is `null`.
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub attribution: Option<Option<ClientAttribution>>,
    /// Version in the detailed `User-Agent`. Default: the pi-ai version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}
