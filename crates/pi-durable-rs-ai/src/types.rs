//! - String types open to any value (`Api`, `ImageApi`, `ClassifierApi`, `ProviderId`) are `String`; the known
//!   values are the `KNOWN_*` lists. Closed sets of strings are enums that serialize to the same strings.
//! - Option structs that extend another (`StreamOptions` extends `ProviderRequestOptions`) hold the base in a field
//!   named `base` and deref to it, so `options.api_key` reads the base's field.
//! - `AbortSignal` is `pi_durable_rs_js::abort::AbortSignal`, the signal type chord and pi-durable use too. `fetch` takes and returns reqwest's request and response.
//!   Callbacks are `Arc`ed closures that return boxed futures.
//! - Objects with a literal tag (`{ type: "text", ... }`, `{ role: "user", ... }`) keep the tag as a field of a
//!   one-value enum (`TextType::Text`), so each type serializes with its tag on its own, and the unions
//!   (`Message`, `AssistantContent`, ...) read the tag to pick the type.
//! - `SystemMessage` declares `toolsRemoved` before `toolsAdded`, because serde writes fields in declaration order and
//!   pi-durable writes `toolsRemoved` first in the stored system messages that have both keys. The transcript helpers
//!   write only `toolsAdded`, so their output is the same either way.
//! - Message `content` that is `null` or missing reads as empty, so messages from untyped writers still read.
//! - `ToolResultMessage` is not generic: `details` is a `JsonValue`. Serialize typed details with serde.
//! - `TranscriptContext` is `#[non_exhaustive]`: only crate code (`normalize_context`) builds one.
//! - `Model`, `ImageModel` and `ClassifierModel` are not generic over their API; `api` is a string and `compat` a
//!   JSON object, which a provider reads as its API's compat type (`OpenAICompletionsCompat`, ...) with serde.
//!   `BaseModel` is a trait over their shared fields.
//! - Numbers are `f64`, as in JavaScript.
//! - `ProviderStreams`, `ProviderImages` and `ProviderClassifier` are structs of shared closures; optional methods are
//!   `Option`s. Their stream functions take `ProviderStreamOptions`, so per-API options travel by name in `extra`. A
//!   failed call returns a `ProviderError`.
//! - `StreamFunction`, `ImagesFunction` and `ClassifierFunction` are generic over their options only: models are not
//!   generic over their API.
//! - `Usage` keeps the order of its keys in a [`UsageKeyOrder`] field, because providers build the object in
//!   different orders and stored JSON keeps them: the order it was read with, or the one the provider sets. Without
//!   one it writes `input, output, cacheRead, cacheWrite, totalTokens, cost`, then the optional counters, the order of
//!   the object Anthropic, OpenAI Codex and faux start from and append counters to.
//! - Messages and their content blocks (`TextContent`, `ThinkingContent`, `ImageContent`, `ToolCall`) keep the order
//!   of the keys of the JSON they were read from and the keys they do not model in a [`MessageJson`] field, so a
//!   stored message written back, such as a partial message finished with its `stopReason`, a queued write's entry
//!   draft or an `onYield` task's `continue` content, keeps every object's order and every field. Blocks from
//!   providers this crate does not model keep their keys.
//! - Strings that streams grow or that partials repeat are [`SharedText`]: the text of text and thinking blocks and
//!   their signatures, and a tool call's `thoughtSignature`. A tool call's `arguments` are [`ToolCallArguments`], a JSON
//!   object of shared containers and strings. Events hold clones of the message a provider builds, and these types
//!   make a clone share every string, so streaming a long text or tool input costs time and memory linear in its
//!   length. Both serialize as the string and object they hold. `SharedText` lives in pi-js, which chord's JSON
//!   strings use too; this module re-exports it.
//! - The content block unions (`TextOrImageContent`, `AssistantContent`) have an `Unknown` variant that holds a block
//!   of any other `type`, or without one, as the JSON it was read from, and writes it back unchanged, such as the
//!   agent app's `{ type: "file", ... }` attachments in user messages. Code that switches on a block's `type` treats an
//!   unknown block as a type it has no case for.
//! - `ImageContent.data` is an `Option`: `None` for a block read without it, as the agent app stores an image it keeps
//!   in a file (`{ type: "image", file, mimeType, width, height }`). `None` writes no `data` key; `Some("")` writes
//!   `"data": ""`. The block's other keys (`file`, `width`, ...) stay in its [`MessageJson`], so it writes back as it
//!   was read.

use std::error::Error;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use futures::future::BoxFuture;
use indexmap::IndexMap;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

pub use pi_durable_rs_js::SharedText;
use pi_durable_rs_js::abort::AbortSignal;
use pi_durable_rs_telemetry::TelemetrySpan;

use crate::utils::diagnostics::AssistantMessageDiagnostic;
pub use crate::utils::event_stream::AssistantMessageEventStream;
use crate::utils::identity::ClientIdentity;
use crate::utils::streaming_json::{
    SharedJson, SharedObject, shared_object_from, shared_object_value,
};

pub use crate::providers::compat_schema::{
    AnthropicMessagesCompat, BedrockCompat, ChatTemplateKwargValue, GoogleCompat,
    GoogleThinkingConfig, MistralConversationsCompat, OpenAICompletionsCompat,
    OpenAIResponsesCompat, OpenRouterRouting, SessionAffinityFormat, SystemOneCompat,
    ThinkingTokenBudgetField, VercelGatewayRouting,
};
pub use crate::providers::model_schema::{
    CacheRetention, ModelCost, ModelCostRates, ModelCostTier, ModelImageInputLimits,
    ModelImageResizeOptions, ModelInputLimits, ModelInputModality, ModelPromptCache,
    ModelThinkingLevel, ThinkingLevel, ThinkingLevelMap,
};

// Serde helpers for the JSON shapes the TypeScript pi-ai writes.

/// For `field?: T | null`: with `#[serde(default, deserialize_with = "deserialize_some")]` on an
/// `Option<Option<T>>`, a missing field is `None` and `null` is `Some(None)`; for an `Option<JsonValue>`, `null` is
/// `Some(Value::Null)`.
pub fn deserialize_some<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// For a required field that untyped callers may leave `null` (message `content`): `null` reads as the default.
pub fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Option::<T>::deserialize(deserializer).map(Option::unwrap_or_default)
}

/// A one-value enum for a literal tag field, such as `type: "text"`.
macro_rules! tag {
    ($(#[$meta:meta])* $name:ident::$variant:ident = $value:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum $name {
            #[default]
            #[serde(rename = $value)]
            $variant,
        }
    };
}

/// Serde for a union of types that each carry their tag: serializes the member as is, and reads the tag field to
/// pick the member when deserializing.
macro_rules! tagged_union {
    ($name:ident, $tag:literal, { $($value:literal => $variant:ident),+ $(,)? }) => {
        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                match self {
                    $(Self::$variant(inner) => inner.serialize(serializer),)+
                }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = Value::deserialize(deserializer)?;
                let tag = match value.get($tag).and_then(Value::as_str) {
                    Some(tag) => tag.to_owned(),
                    None => return Err(D::Error::custom(concat!("missing string field \"", $tag, "\""))),
                };
                match tag.as_str() {
                    $($value => pi_durable_rs_js::from_value(value).map(Self::$variant).map_err(D::Error::custom),)+
                    other => Err(D::Error::custom(format!(concat!("unknown ", $tag, " {:?}"), other))),
                }
            }
        }
    };
    // A union that keeps a member of any other tag, or without one, as its JSON in the `Unknown` variant.
    ($name:ident, $tag:literal, { $($value:literal => $variant:ident),+ $(,)? }, Unknown) => {
        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                match self {
                    $(Self::$variant(inner) => inner.serialize(serializer),)+
                    Self::Unknown(value) => value.serialize(serializer),
                }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = Value::deserialize(deserializer)?;
                match value.get($tag).and_then(Value::as_str) {
                    $(Some($value) => pi_durable_rs_js::from_value(value).map(Self::$variant).map_err(D::Error::custom),)+
                    _ => Ok(Self::Unknown(pi_durable_rs_js::DropDeep(value))),
                }
            }
        }
    };
}

/// The APIs pi-ai knows. `Api` accepts any string.
pub const KNOWN_APIS: &[&str] = &[
    "openai-completions",
    "mistral-conversations",
    "openai-responses",
    "azure-openai-responses",
    "openai-codex-responses",
    "anthropic-messages",
    "bedrock-converse-stream",
    "google-generative-ai",
    "google-vertex",
    "google-interactions",
    "pi-messages",
];

pub type Api = String;

/// The image APIs pi-ai knows. `ImageApi` accepts any string.
pub const KNOWN_IMAGE_APIS: &[&str] = &["openrouter-chat-images", "openrouter-images", "pi-image"];

pub type ImageApi = String;

/// The classifier APIs pi-ai knows. `ClassifierApi` accepts any string.
pub const KNOWN_CLASSIFIER_APIS: &[&str] = &[
    "typesafe-system-one",
    "cloudflare-workers-ai-system-one",
    "llama-cpp-classify",
    "openai-decisions",
    "pi-decision",
];

pub type ClassifierApi = String;

/// The providers pi-ai knows. `ProviderId` accepts any string.
pub const KNOWN_PROVIDERS: &[&str] = &[
    "amazon-bedrock",
    "ant-ling",
    "anthropic",
    "google",
    "google-ai-ultra",
    "google-vertex",
    "openai",
    "azure",
    "openai-codex",
    "radius",
    "typesafe",
    "nvidia",
    "deepseek",
    "github-copilot",
    "xai",
    "groq",
    "cerebras",
    "openrouter",
    "vercel-ai-gateway",
    "zai",
    "zai-coding-cn",
    "mistral",
    "minimax",
    "minimax-cn",
    "moonshotai",
    "moonshotai-cn",
    "huggingface",
    "fireworks",
    "together",
    "baseten",
    "opencode",
    "opencode-go",
    "kimi-coding",
    "meta",
    "cloudflare-workers-ai",
    "cloudflare-ai-gateway",
    "qwen-token-plan",
    "qwen-token-plan-cn",
    "qwen-token-plan-individual",
    "qwen-token-plan-individual-cn",
    "xiaomi",
    "xiaomi-token-plan-cn",
    "xiaomi-token-plan-ams",
    "xiaomi-token-plan-sgp",
];

pub type ProviderId = String;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolChoice {
    Auto,
    None,
}

pub type SamplingParams = JsonObject;
pub type SamplingParamsByThinkingLevel = IndexMap<ModelThinkingLevel, SamplingParams>;

/// Token budgets for each thinking level (token-based providers only)
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ThinkingBudgets {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimal: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub low: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub medium: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high: Option<f64>,
}

// Base options all providers share
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Transport {
    Sse,
    Websocket,
    WebsocketCached,
    Auto,
}

/// Provider-scoped environment overrides. Values take precedence over process.env.
pub type ProviderEnv = IndexMap<String, String>;
pub type ProviderHeaders = IndexMap<String, Option<String>>;
/// `typeof globalThis.fetch`: sends a request and resolves to its response.
pub type FetchFunction = Arc<
    dyn Fn(
            reqwest::Request,
        ) -> BoxFuture<'static, Result<reqwest::Response, Box<dyn Error + Send + Sync>>>
        + Send
        + Sync,
>;

// `globalThis.fetch` for code that calls the global (OAuth flows). With the `test-hooks` feature, `stub_global_fetch`
// replaces it.
#[cfg(feature = "test-hooks")]
static GLOBAL_FETCH: parking_lot::RwLock<Option<FetchFunction>> = parking_lot::RwLock::new(None);

/// `globalThis.fetch`: a shared reqwest client, or with the `test-hooks` feature a stub set with `stub_global_fetch`.
pub fn global_fetch() -> FetchFunction {
    #[cfg(feature = "test-hooks")]
    if let Some(fetch) = GLOBAL_FETCH.read().clone() {
        return fetch;
    }
    static CLIENT: std::sync::LazyLock<reqwest::Client> =
        std::sync::LazyLock::new(reqwest::Client::new);
    Arc::new(|request| {
        Box::pin(async move {
            CLIENT
                .execute(request)
                .await
                .map_err(|error| Box::new(error) as Box<dyn Error + Send + Sync>)
        })
    })
}

#[cfg(feature = "test-hooks")]
static GLOBAL_FETCH_STUB_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Restores the previous `globalThis.fetch` when dropped.
#[cfg(feature = "test-hooks")]
#[must_use = "the stub is removed when the guard is dropped"]
#[doc(hidden)]
pub struct GlobalFetchStub {
    previous: Option<FetchFunction>,
    _serialized: parking_lot::MutexGuard<'static, ()>,
}

#[cfg(feature = "test-hooks")]
impl Drop for GlobalFetchStub {
    fn drop(&mut self) {
        *GLOBAL_FETCH.write() = self.previous.take();
    }
}

/// Replaces the global fetch until the returned guard drops. The stub is process-wide, so stubs are serialized: a
/// second call blocks its thread until the first stub's guard drops.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn stub_global_fetch(fetch: FetchFunction) -> GlobalFetchStub {
    let serialized = GLOBAL_FETCH_STUB_LOCK.lock();
    GlobalFetchStub {
        previous: GLOBAL_FETCH.write().replace(fetch),
        _serialized: serialized,
    }
}

/// `new WebSocket(url)` as a test stubs it: the client end of an in-memory
/// connection for `url`. The provider runs the WebSocket handshake over it, so the test's end sees the request headers
/// and answers as the server would.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub type WebSocketConnector = Arc<dyn Fn(&str) -> tokio::io::DuplexStream + Send + Sync>;

// `globalThis.WebSocket` as a test stubs it. Without a stub, or without the `test-hooks` feature, sockets connect over
// the network with tokio-tungstenite.
#[cfg(feature = "test-hooks")]
static GLOBAL_WEB_SOCKET: parking_lot::RwLock<Option<WebSocketConnector>> =
    parking_lot::RwLock::new(None);
#[cfg(feature = "test-hooks")]
static GLOBAL_WEB_SOCKET_STUB_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// The stub `stub_global_web_socket` set, if any.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn global_web_socket() -> Option<WebSocketConnector> {
    GLOBAL_WEB_SOCKET.read().clone()
}

/// Restores the previous `globalThis.WebSocket` when dropped.
#[cfg(feature = "test-hooks")]
#[must_use = "the stub is removed when the guard is dropped"]
#[doc(hidden)]
pub struct GlobalWebSocketStub {
    previous: Option<WebSocketConnector>,
    _serialized: parking_lot::MutexGuard<'static, ()>,
}

#[cfg(feature = "test-hooks")]
impl Drop for GlobalWebSocketStub {
    fn drop(&mut self) {
        *GLOBAL_WEB_SOCKET.write() = self.previous.take();
    }
}

/// Replaces `globalThis.WebSocket` with `connector` until the returned guard drops. Stubs are serialized as
/// `stub_global_fetch`'s are; a test that stubs both stubs `fetch` first.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn stub_global_web_socket(connector: WebSocketConnector) -> GlobalWebSocketStub {
    let serialized = GLOBAL_WEB_SOCKET_STUB_LOCK.lock();
    GlobalWebSocketStub {
        previous: GLOBAL_WEB_SOCKET.write().replace(connector),
        _serialized: serialized,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ProviderResponse {
    pub status: f64,
    pub headers: IndexMap<String, String>,
}

/// `onPayload`: returns the payload to send instead, or `None` to keep it unchanged. On `Err` the provider ends the
/// request with the error without sending anything.
pub type OnPayload<TModel> = Arc<
    dyn Fn(Value, &TModel) -> BoxFuture<'static, Result<Option<Value>, ProviderError>>
        + Send
        + Sync,
>;
/// `onResponse`. The provider handles an `Err` where it awaits the hook.
pub type OnResponse<TModel> = Arc<
    dyn Fn(ProviderResponse, &TModel) -> BoxFuture<'static, Result<(), ProviderError>>
        + Send
        + Sync,
>;
/// `onProviderStreamEvent`. An `Err` ends the stream with an error result. The event is a
/// `DropDeep`: it nests as deep as `JSON.parse` reads, deeper than `Value`'s recursive drop fits on the stack, so a
/// hook that lets it go drops it without recursion (`DropDeep::into_inner` takes the value out).
pub type OnProviderStreamEvent = Arc<
    dyn Fn(pi_durable_rs_js::DropDeep, &Model) -> BoxFuture<'static, Result<(), ProviderError>>
        + Send
        + Sync,
>;

/// Authentication, HTTP transport, and lifecycle callbacks shared by provider requests.
pub struct ProviderRequestOptions<TModel = Model> {
    pub signal: Option<AbortSignal>,
    /// Explicit parent span for telemetry produced by this logical request.
    pub telemetry: Option<Arc<dyn TelemetrySpan>>,
    pub api_key: Option<String>,
    /// Optional fetch implementation for provider HTTP requests.
    /// Defaults to `globalThis.fetch`. Provider adapters that cannot inject a custom implementation may reject it.
    /// This does not affect WebSocket transports.
    pub fetch: Option<FetchFunction>,
    /// Provider-scoped environment values. These take precedence over process.env for
    /// provider configuration such as regional settings, endpoint placeholders, and
    /// proxy variables.
    pub env: Option<ProviderEnv>,
    /// Optional callback for inspecting or replacing provider payloads before sending.
    /// Return undefined to keep the payload unchanged.
    pub on_payload: Option<OnPayload<TModel>>,
    /// Optional callback invoked after each HTTP response is received, including error responses and
    /// responses to retried attempts. Coverage depends on provider and transport: some report empty headers or
    /// only some responses.
    pub on_response: Option<OnResponse<TModel>>,
    /// Optional custom HTTP headers to include in API requests.
    /// Merged with provider defaults; caller values override default headers.
    /// On AWS Bedrock these are injected via a Smithy `build`-step middleware so
    /// they are covered by SigV4 signing; reserved headers (`x-amz-*`,
    /// `authorization`, `host`) are silently ignored to preserve SigV4 / bearer auth.
    /// A null value suppresses a provider/API default header with the same name.
    pub headers: Option<ProviderHeaders>,
    /// How the request identifies the calling app: `User-Agent` and provider attribution headers.
    /// Absent fields use pi-ai's defaults: a detailed `User-Agent` and no attribution.
    pub identity: Option<ClientIdentity>,
    /// HTTP request timeout in milliseconds for providers/SDKs that support it.
    /// For example, OpenAI and Anthropic SDK clients default to 10 minutes.
    pub timeout_ms: Option<f64>,
    /// Maximum retry attempts for providers/SDKs that support client-side retries.
    /// For example, OpenAI and Anthropic SDK clients default to 2.
    pub max_retries: Option<f64>,
    /// Maximum delay in milliseconds to wait for a retry when the server requests a long wait.
    /// If the server's requested delay exceeds this value, the request fails immediately
    /// with an error containing the requested delay, allowing higher-level retry logic
    /// to handle it with user visibility.
    /// Default: 60000 (60 seconds). Set to 0 to disable the cap.
    pub max_retry_delay_ms: Option<f64>,
}

impl<TModel> Default for ProviderRequestOptions<TModel> {
    fn default() -> Self {
        Self {
            signal: None,
            telemetry: None,
            api_key: None,
            fetch: None,
            env: None,
            on_payload: None,
            on_response: None,
            headers: None,
            identity: None,
            timeout_ms: None,
            max_retries: None,
            max_retry_delay_ms: None,
        }
    }
}

impl<TModel> Clone for ProviderRequestOptions<TModel> {
    fn clone(&self) -> Self {
        Self {
            signal: self.signal.clone(),
            telemetry: self.telemetry.clone(),
            api_key: self.api_key.clone(),
            fetch: self.fetch.clone(),
            env: self.env.clone(),
            on_payload: self.on_payload.clone(),
            on_response: self.on_response.clone(),
            headers: self.headers.clone(),
            identity: self.identity.clone(),
            timeout_ms: self.timeout_ms,
            max_retries: self.max_retries,
            max_retry_delay_ms: self.max_retry_delay_ms,
        }
    }
}

/// Implements `Deref` and `DerefMut` to a struct's `base` field, for a struct that extends a base.
macro_rules! extends {
    ($name:ty => $base:ty) => {
        impl Deref for $name {
            type Target = $base;

            fn deref(&self) -> &$base {
                &self.base
            }
        }

        impl DerefMut for $name {
            fn deref_mut(&mut self) -> &mut $base {
                &mut self.base
            }
        }
    };
}

/// `ProviderRequestOptions<Model<Api>>` plus streaming options. Its `on_response` (on `base`) is invoked for
/// successful responses before their body stream is consumed.
#[derive(Clone, Default)]
pub struct StreamOptions {
    pub base: ProviderRequestOptions<Model>,
    /// Optional observer for each parsed provider stream event before Pi normalization.
    /// Event data is adapter-owned and must be treated as read-only.
    /// Adapter support is explicit; unsupported adapters do not invoke it.
    pub on_provider_stream_event: Option<OnProviderStreamEvent>,
    pub temperature: Option<f64>,
    /// Arbitrary sampling parameters merged into the request body as-is, after the named request
    /// fields, so keys here override them. Lets custom OpenAI-compatible servers (llama.cpp, vLLM,
    /// SGLang, ...) receive parameters pi does not model, e.g. `top_p`, `top_k`, `min_p`,
    /// `repetition_penalty`. Merged over `Model.samplingParams` per key. Only applied by
    /// OpenAI-compatible adapters (completions, responses, Azure responses); other APIs ignore it.
    pub sampling_params: Option<SamplingParams>,
    pub max_tokens: Option<f64>,
    /// Preferred transport for providers that support multiple transports.
    /// Providers that do not support this option ignore it.
    pub transport: Option<Transport>,
    /// Prompt cache retention preference. Providers map this to their supported values.
    /// Default: "short".
    pub cache_retention: Option<CacheRetention>,
    /// Optional session identifier for providers that support session-based caching.
    /// Providers can use this to enable prompt caching, request routing, or other
    /// session-aware features. Ignored by providers that don't support it.
    pub session_id: Option<String>,
    /// Do not use or record server-side continuation state for this request (for example
    /// Anthropic message threads). Set this for replays such as cache warming, which must not
    /// replace the state of the real conversation. Providers that do not keep continuation
    /// state ignore it.
    pub disable_continuation: Option<bool>,
    /// WebSocket connect timeout in milliseconds for providers that support
    /// WebSocket transports. This covers the connection/open handshake only;
    /// stream idleness after connection uses timeoutMs.
    pub websocket_connect_timeout_ms: Option<f64>,
    /// Optional metadata to include in API requests.
    /// Providers extract the fields they understand and ignore the rest.
    /// For example, Anthropic uses `user_id` for abuse tracking and rate limiting.
    pub metadata: Option<JsonObject>,
}

extends!(StreamOptions => ProviderRequestOptions<Model>);

/// `StreamOptions & Record<string, unknown>`: stream options plus provider-specific ones by name.
#[derive(Clone, Default)]
pub struct ProviderStreamOptions {
    pub base: StreamOptions,
    pub extra: JsonObject,
}

extends!(ProviderStreamOptions => StreamOptions);

#[derive(Clone, Default)]
pub struct DeferredFetchOptions {
    pub base: ProviderRequestOptions<Model>,
    /// Maximum provider long-poll duration in milliseconds.
    /// Defaults to 0, which performs one status check.
    pub wait: Option<f64>,
}

extends!(DeferredFetchOptions => ProviderRequestOptions<Model>);

/// Request options for best-effort deferred-response cancellation.
pub type DeferredCancelOptions = ProviderRequestOptions<Model>;

/// A rejection from a provider operation (`cancelDeferred`, `generateImages`, `classify`, `refreshModels`): any
/// error, as JavaScript throws any value.
pub type ProviderError = Box<dyn Error + Send + Sync + 'static>;

/// `cancelDeferred` of `ProviderStreams`.
pub type CancelDeferredFunction = Arc<
    dyn Fn(
            &Model,
            &DeferredHandle,
            Option<DeferredCancelOptions>,
        ) -> BoxFuture<'static, Result<(), ProviderError>>
        + Send
        + Sync,
>;

/// `fetchDeferred` of `ProviderStreams`.
pub type FetchDeferredFunction = Arc<
    dyn Fn(&Model, &DeferredHandle, Option<DeferredFetchOptions>) -> AssistantMessageEventStream
        + Send
        + Sync,
>;

/// The uniform stream contract of an API implementation module: every module
/// under `src/api/` exports `stream` and `streamSimple`; capable modules may also
/// export deferred-response methods. Lazy wrappers (`lazyApi()`) and provider
/// factories pass these around as values. This is the untyped dispatch shape;
/// per-API option typing lives on the implementation modules themselves and on
/// `Provider.stream()` via `ApiStreamOptions`.
#[derive(Clone)]
pub struct ProviderStreams {
    pub stream: StreamFunction<ProviderStreamOptions>,
    pub stream_simple: StreamFunction<SimpleStreamOptions>,
    pub fetch_deferred: Option<FetchDeferredFunction>,
    pub cancel_deferred: Option<CancelDeferredFunction>,
}

/// The uniform contract of an image-generation API implementation module:
/// every image API module under `src/api/` exports exactly `generateImages`,
/// so the module itself satisfies this interface. Lazy wrappers and
/// `createProvider({ images })` pass these around as values.
#[derive(Clone)]
pub struct ProviderImages {
    pub generate_images: ImagesFunction<ImagesOptions>,
}

/// The uniform contract implemented by classifier API modules.
#[derive(Clone)]
pub struct ProviderClassifier {
    pub classify: ClassifierFunction<ClassifierOptions>,
}

#[derive(Clone, Default)]
pub struct ClassifierOptions {
    pub base: ProviderRequestOptions<ClassifierModel>,
    /// Divides the answer logits by this value before they are normalized into probabilities.
    /// Values above 1 soften the distribution; values below 1 sharpen it. Must be positive.
    /// APIs that cannot apply it ignore it.
    pub temperature: Option<f64>,
    /// Optional session identifier.
    pub session_id: Option<String>,
}

extends!(ClassifierOptions => ProviderRequestOptions<ClassifierModel>);

#[derive(Clone, Default)]
pub struct ImagesOptions {
    pub base: ProviderRequestOptions<ImageModel>,
    /// Desired aspect ratio, e.g. `"1:1"`, `"16:9"`, `"4:3"`, `"9:16"`. Sent to the provider unchanged; supported values depend on the model.
    pub aspect_ratio: Option<String>,
    /// Desired resolution, e.g. `"1K"`, `"2K"`, `"4K"`. Sent to the provider unchanged; supported values depend on the model.
    pub size: Option<String>,
    /// Optional session identifier.
    pub session_id: Option<String>,
    /// Optional metadata to include in API requests.
    /// Providers extract the fields they understand and ignore the rest.
    pub metadata: Option<JsonObject>,
}

extends!(ImagesOptions => ProviderRequestOptions<ImageModel>);

/// `ImagesOptions & Record<string, unknown>`.
#[derive(Clone, Default)]
pub struct ProviderImagesOptions {
    pub base: ImagesOptions,
    pub extra: JsonObject,
}

extends!(ProviderImagesOptions => ImagesOptions);

/// The window of `deferred: { window }`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DeferredWindow {
    #[serde(rename = "15m")]
    Minutes15,
    #[serde(rename = "1h")]
    Hour1,
    #[serde(rename = "24h")]
    Hours24,
}

/// `deferred?: boolean | { window?: "15m" | "1h" | "24h" }`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DeferredOption {
    Enabled(bool),
    Window {
        #[serde(skip_serializing_if = "Option::is_none")]
        window: Option<DeferredWindow>,
    },
}

// Unified options with reasoning passed to streamSimple() and completeSimple()
#[derive(Clone, Default)]
pub struct SimpleStreamOptions {
    pub base: StreamOptions,
    /// Provider-neutral tool selection for simple requests. When omitted, adapters use provider-specific behavior.
    pub tool_choice: Option<ToolChoice>,
    pub reasoning: Option<ThinkingLevel>,
    /// Ask a capable provider to return a durable handle and continue the request asynchronously.
    pub deferred: Option<DeferredOption>,
    /// Custom token budgets for thinking levels (token-based providers only)
    pub thinking_budgets: Option<ThinkingBudgets>,
}

extends!(SimpleStreamOptions => StreamOptions);

// Generic StreamFunction with typed options.
//
// Contract:
// - Receives a normalized transcript: the system prompt and tools live in the
//   leading system message, never on the context itself.
// - Must return an AssistantMessageEventStream.
// - Direct streamSimple() calls may throw synchronously when request auth is
//   missing. Once a stream is returned, request/model/runtime failures should
//   be encoded in that stream.
// - Error termination must produce an AssistantMessage with stopReason
//   "error" or "aborted" and errorMessage, emitted via the stream protocol.
pub type StreamFunction<TOptions = StreamOptions> = Arc<
    dyn Fn(&Model, &TranscriptContext, Option<TOptions>) -> AssistantMessageEventStream
        + Send
        + Sync,
>;

pub type ImagesFunction<TOptions = ImagesOptions> = Arc<
    dyn Fn(
            &ImageModel,
            &ImagesContext,
            Option<TOptions>,
        ) -> BoxFuture<'static, Result<AssistantImages, ProviderError>>
        + Send
        + Sync,
>;

pub type ClassifierFunction<TOptions = ClassifierOptions> = Arc<
    dyn Fn(
            &ClassifierModel,
            &ClassifierContext,
            Option<TOptions>,
        ) -> BoxFuture<'static, Result<ClassifierResult, ProviderError>>
        + Send
        + Sync,
>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextSignatureV1 {
    pub v: TextSignatureVersion,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<TextSignaturePhase>,
}

/// `v: 1`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct TextSignatureVersion;

impl Serialize for TextSignatureVersion {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(1)
    }
}

impl<'de> Deserialize<'de> for TextSignatureVersion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match f64::deserialize(deserializer)? {
            1.0 => Ok(TextSignatureVersion),
            other => Err(D::Error::custom(format!("expected v 1, got {other}"))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextSignaturePhase {
    Commentary,
    FinalAnswer,
}

tag!(TextType::Text = "text");
tag!(ThinkingType::Thinking = "thinking");
tag!(ImageType::Image = "image");
tag!(ToolCallType::ToolCall = "toolCall");

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct TextContent {
    pub r#type: TextType,
    pub text: SharedText,
    /// e.g., for OpenAI responses, message metadata (legacy id string or TextSignatureV1 JSON)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text_signature: Option<SharedText>,
    /// The order of the keys of the JSON this block was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

impl TextContent {
    pub fn new(text: impl Into<SharedText>) -> Self {
        Self {
            r#type: TextType::Text,
            text: text.into(),
            text_signature: None,
            json: MessageJson::default(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct ThinkingContent {
    pub r#type: ThinkingType,
    pub thinking: SharedText,
    /// Provider-specific opaque or serialized reasoning replay data
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_signature: Option<SharedText>,
    /// When true, the thinking content was redacted by safety filters. The opaque
    /// encrypted payload is stored in `thinkingSignature` so it can be passed back
    /// to the API for multi-turn continuity.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redacted: Option<bool>,
    /// The order of the keys of the JSON this block was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

impl ThinkingContent {
    pub fn new(thinking: impl Into<SharedText>) -> Self {
        Self {
            r#type: ThinkingType::Thinking,
            thinking: thinking.into(),
            thinking_signature: None,
            redacted: None,
            json: MessageJson::default(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct ImageContent {
    pub r#type: ImageType,
    /// base64 encoded image data. `None` for a block read without it, such as the agent app's image blocks that name
    /// a stored `file` instead (module docs).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
    /// e.g., "image/jpeg", "image/png"
    pub mime_type: String,
    /// The order of the keys of the JSON this block was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

impl ImageContent {
    pub fn new(data: impl Into<String>, mime_type: impl Into<String>) -> Self {
        Self {
            r#type: ImageType::Image,
            data: Some(data.into()),
            mime_type: mime_type.into(),
            json: MessageJson::default(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct ToolCall {
    pub r#type: ToolCallType,
    pub id: String,
    pub name: String,
    pub arguments: ToolCallArguments,
    /// Google-specific: opaque signature for reusing thought context
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<SharedText>,
    /// OpenAI Responses namespace for calls to dynamically loaded or namespaced tools.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// Set when the model's complete arguments text was not a valid JSON object. `arguments` is then `{}`.
    /// Describes the problem and includes the text the model sent; tool argument validation fails with it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments_error: Option<String>,
    /// The order of the keys of the JSON this block was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

impl ToolCall {
    pub fn new(
        id: impl Into<String>,
        name: impl Into<String>,
        arguments: impl Into<ToolCallArguments>,
    ) -> Self {
        Self {
            r#type: ToolCallType::ToolCall,
            id: id.into(),
            name: name.into(),
            arguments: arguments.into(),
            thought_signature: None,
            namespace: None,
            arguments_error: None,
            json: MessageJson::default(),
        }
    }
}

/// `ToolCall.arguments`: a JSON object whose containers and strings are shared
/// ([`SharedJson`]), so a partial message
/// shares the arguments a tool call streams, the growing string included (module docs). Code that needs a `JsonObject` converts with [`ToolCallArguments::to_object`].
#[derive(Clone, Default)]
pub struct ToolCallArguments(Arc<SharedObject>);

impl PartialEq for ToolCallArguments {
    /// Deep equality as `toEqual` checks it, found without recursion: the arguments nest as deep as the model's text.
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
            || crate::utils::streaming_json::shared_objects_equal(&self.0, &other.0)
    }
}

impl ToolCallArguments {
    pub fn new() -> Self {
        Self::default()
    }

    /// The arguments as a `JsonObject`, copied.
    pub fn to_object(&self) -> JsonObject {
        shared_object_value(&self.0)
    }

    /// The arguments as a JSON object value, copied.
    pub fn to_value(&self) -> JsonValue {
        Value::Object(self.to_object())
    }

    /// The shared object.
    pub fn shared(&self) -> &Arc<SharedObject> {
        &self.0
    }

    /// Whether the arguments nest more than `limit` arrays and objects inside one another, the arguments object
    /// itself included, found without recursion: the streaming parser accepts any depth, but writing arguments past
    /// `pi_durable_rs_js::MAX_DEPTH` levels fails.
    pub fn deeper_than(&self, limit: usize) -> bool {
        enum Children<'v> {
            Items(std::slice::Iter<'v, SharedJson>),
            Members(indexmap::map::Values<'v, Arc<str>, SharedJson>),
        }
        impl<'v> Iterator for Children<'v> {
            type Item = &'v SharedJson;
            fn next(&mut self) -> Option<&'v SharedJson> {
                match self {
                    Children::Items(items) => items.next(),
                    Children::Members(members) => members.next(),
                }
            }
        }
        fn children(value: &SharedJson) -> Option<Children<'_>> {
            match value {
                SharedJson::Array(items) => Some(Children::Items(items.iter())),
                SharedJson::Object(members) => Some(Children::Members(members.values())),
                _ => None,
            }
        }
        if limit == 0 {
            return true;
        }
        let mut stack = vec![Children::Members(self.0.values())];
        while let Some(top) = stack.last_mut() {
            match top.next() {
                Some(child) => {
                    if let Some(grandchildren) = children(child) {
                        if stack.len() >= limit {
                            return true;
                        }
                        stack.push(grandchildren);
                    }
                }
                None => {
                    stack.pop();
                }
            }
        }
        false
    }
}

impl Deref for ToolCallArguments {
    type Target = SharedObject;

    fn deref(&self) -> &SharedObject {
        &self.0
    }
}

impl From<Arc<SharedObject>> for ToolCallArguments {
    fn from(arguments: Arc<SharedObject>) -> Self {
        Self(arguments)
    }
}

impl From<SharedObject> for ToolCallArguments {
    fn from(arguments: SharedObject) -> Self {
        Self(Arc::new(arguments))
    }
}

impl From<JsonObject> for ToolCallArguments {
    fn from(arguments: JsonObject) -> Self {
        Self(Arc::new(shared_object_from(arguments)))
    }
}

impl From<&JsonObject> for ToolCallArguments {
    /// Copies the members with `pi_durable_rs_js::depth::clone_object`: they may nest as deep as `JSON.parse` reads.
    fn from(arguments: &JsonObject) -> Self {
        Self::from(pi_durable_rs_js::depth::clone_object(arguments))
    }
}

impl PartialEq<JsonObject> for ToolCallArguments {
    fn eq(&self, other: &JsonObject) -> bool {
        let object = self.to_object();
        let equal = pi_durable_rs_js::depth::eq_object(&object, other);
        pi_durable_rs_js::drop_deep(Value::Object(object));
        equal
    }
}

impl std::fmt::Debug for ToolCallArguments {
    /// The arguments as `JsonObject`'s `Debug` writes them, to the depth `pi_durable_rs_js::depth::DebugObject` prints.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let object = self.to_object();
        let written = std::fmt::Debug::fmt(&pi_durable_rs_js::depth::DebugObject(&object), f);
        pi_durable_rs_js::drop_deep(Value::Object(object));
        written
    }
}

impl Serialize for ToolCallArguments {
    /// Fails with "Maximum call stack size exceeded" for arguments nested more than `pi_durable_rs_js::MAX_DEPTH` levels deep,
    /// the RangeError JavaScript's `JSON.stringify` throws for them. The streaming parser accepts any
    /// depth, so the copy is dropped without recursion.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let value = self.to_value();
        let serialized = match pi_durable_rs_js::depth::check_depth(&value) {
            Ok(()) => value.serialize(serializer),
            Err(overflow) => Err(serde::ser::Error::custom(overflow)),
        };
        pi_durable_rs_js::drop_deep(value);
        serialized
    }
}

impl<'de> Deserialize<'de> for ToolCallArguments {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        JsonObject::deserialize(deserializer).map(Self::from)
    }
}

/// `TextContent | ImageContent`: user message, tool result and image API content.
#[derive(Clone, Debug, PartialEq)]
pub enum TextOrImageContent {
    Text(TextContent),
    Image(ImageContent),
    /// A block of a type this union does not have, such as the agent app's `{ type: "file", ... }` attachments, as
    /// the JSON it was read from (module docs). It nests as deep as `JSON.parse` reads, so it is held in a
    /// `DropDeep`, which drops, copies, compares and formats it without recursion.
    Unknown(pi_durable_rs_js::DropDeep),
}

tagged_union!(TextOrImageContent, "type", { "text" => Text, "image" => Image }, Unknown);

/// `TextContent | ThinkingContent | ToolCall`: assistant message content.
#[derive(Clone, Debug, PartialEq)]
pub enum AssistantContent {
    Text(TextContent),
    Thinking(ThinkingContent),
    ToolCall(ToolCall),
    /// A block of a type this union does not have, as the JSON it was read from (module docs), held in
    /// a `DropDeep` as `TextOrImageContent::Unknown` is.
    Unknown(pi_durable_rs_js::DropDeep),
}

tagged_union!(AssistantContent, "type", {
    "text" => Text,
    "thinking" => Thinking,
    "toolCall" => ToolCall,
}, Unknown);

/// Costs of a `Usage`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageCost {
    /// Catalog-derived input cost.
    pub input: f64,
    /// Catalog-derived output cost.
    pub output: f64,
    /// Catalog-derived cache-read cost.
    pub cache_read: f64,
    /// Catalog-derived cache-write cost.
    pub cache_write: f64,
    /// Best available total: provider-reported billed cost when supported, otherwise the catalog estimate.
    pub total: f64,
    /// True when `total` is the billed cost reported by the provider. False when it is a catalog estimate; absent also means false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_from_provider: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct Usage {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    /// Subset of `cacheWrite` written with 1h retention. Only Anthropic reports this split.
    #[serde(rename = "cacheWrite1h", skip_serializing_if = "Option::is_none")]
    pub cache_write_1h: Option<f64>,
    /// Reasoning/thinking tokens, when the provider reports them. This is a subset of
    /// `output`: `output` already includes these tokens. Set to a number (possibly 0) by
    /// providers that expose a reasoning breakdown; left undefined by providers that don't.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<f64>,
    /// Image output tokens, when the provider reports them. This is a subset of `output`,
    /// like `reasoning`; the rest of `output` is text and reasoning. Left undefined by
    /// providers that don't report the split.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_output: Option<f64>,
    pub total_tokens: f64,
    pub cost: UsageCost,
    /// The order this usage writes its keys in (module docs).
    #[serde(skip)]
    pub key_order: UsageKeyOrder,
}

/// The keys of a stored [`Usage`] in the order a usage without a [`UsageKeyOrder`] writes them: the object the
/// Anthropic, OpenAI Codex and faux providers start from (`{ input, output, cacheRead, cacheWrite, totalTokens, cost }`),
/// with the optional counters appended in the order the Anthropic provider sets them.
pub const USAGE_KEYS: [&str; 9] = [
    "input",
    "output",
    "cacheRead",
    "cacheWrite",
    "totalTokens",
    "cost",
    "cacheWrite1h",
    "reasoning",
    "imageOutput",
];

/// The order of a [`Usage`]'s keys, as the JavaScript object it stands for had them.
///
/// A usage writes the keys its order lists first, in that order, then the others in [`USAGE_KEYS`] order, as
/// JavaScript appends a key an object did not have. Absent optional counters are left out wherever they are listed.
/// Equality ignores the order.
#[derive(Clone, Debug, Default)]
pub struct UsageKeyOrder(Option<Arc<[&'static str]>>);

impl UsageKeyOrder {
    /// The order `keys` give; keys that are not usage keys are ignored.
    pub fn new<'a>(keys: impl IntoIterator<Item = &'a str>) -> Self {
        Self(Some(
            keys.into_iter()
                .filter_map(|key| USAGE_KEYS.iter().copied().find(|known| *known == key))
                .collect(),
        ))
    }

    /// `{ input, output, cacheRead, cacheWrite, reasoning?, imageOutput?, totalTokens, cost }`: the object the
    /// OpenAI Codex provider builds for a completed response and `parse_pi_usage` builds, with the counter splits
    /// before `totalTokens`.
    pub fn splits_before_total() -> Self {
        Self::new([
            "input",
            "output",
            "cacheRead",
            "cacheWrite",
            "reasoning",
            "imageOutput",
            "totalTokens",
            "cost",
        ])
    }

    /// Every usage key, in the order this usage writes them.
    fn keys(&self) -> impl Iterator<Item = &'static str> + '_ {
        let listed = self.0.as_deref().unwrap_or_default();
        listed.iter().copied().chain(
            USAGE_KEYS
                .iter()
                .copied()
                .filter(move |key| !listed.contains(key)),
        )
    }
}

impl PartialEq for UsageKeyOrder {
    /// Always equal: key order is not part of a usage's value.
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Serialize for Usage {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        for key in self.key_order.keys() {
            match key {
                "input" => map.serialize_entry(key, &self.input)?,
                "output" => map.serialize_entry(key, &self.output)?,
                "cacheRead" => map.serialize_entry(key, &self.cache_read)?,
                "cacheWrite" => map.serialize_entry(key, &self.cache_write)?,
                "totalTokens" => map.serialize_entry(key, &self.total_tokens)?,
                "cost" => map.serialize_entry(key, &self.cost)?,
                "cacheWrite1h" => {
                    if let Some(value) = &self.cache_write_1h {
                        map.serialize_entry(key, value)?;
                    }
                }
                "reasoning" => {
                    if let Some(value) = &self.reasoning {
                        map.serialize_entry(key, value)?;
                    }
                }
                "imageOutput" => {
                    if let Some(value) = &self.image_output {
                        map.serialize_entry(key, value)?;
                    }
                }
                _ => unreachable!("USAGE_KEYS lists every usage key"),
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for Usage {
    /// Reads a usage and the order of its keys.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let object = serde_json::Map::<String, Value>::deserialize(deserializer)?;
        let key_order = UsageKeyOrder::new(object.keys().map(String::as_str));
        let mut usage = Usage::deserialize(Value::Object(object)).map_err(D::Error::custom)?;
        usage.key_order = key_order;
        Ok(usage)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StopReason {
    Pending,
    #[default]
    Stop,
    Length,
    ToolUse,
    Error,
    Aborted,
    Deferred,
}

pub type JsonValue = Value;
pub type JsonObject = serde_json::Map<String, Value>;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeferredHandle {
    pub provider: String,
    pub model_id: String,
    pub api: String,
    /// Provider token, such as a response id or batch id plus row id.
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poll_after_ms: Option<f64>,
    /// Provider conversion data required to reconstruct the final assistant message.
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<JsonValue>,
}

tag!(SystemRole::System = "system");
tag!(UserRole::User = "user");
tag!(AssistantRole::Assistant = "assistant");
tag!(ToolResultRole::ToolResult = "toolResult");

/// `string | TextContent[]`: a system message's content.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SystemMessageContent {
    Text(String),
    Blocks(Vec<TextContent>),
}

impl Default for SystemMessageContent {
    fn default() -> Self {
        Self::Blocks(Vec::new())
    }
}

/// System instructions and tool declarations at one point in the transcript.
///
/// The leading system message is the system prompt. Later system messages change it:
/// `content` adds instructions from that point on, `sections` replace or remove named
/// prompt sections, and `toolsAdded`/`toolsRemoved` change the tool set. Replaying
/// every system message in order yields the current prompt and tools. Providers that
/// accept system messages mid-conversation send each one in place; other providers
/// rebuild the leading system message from the replayed state.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct SystemMessage {
    pub role: SystemRole,
    /// Instruction text. On the leading message this is the base prompt; later, additional instructions.
    #[serde(default, deserialize_with = "null_as_default")]
    pub content: SystemMessageContent,
    /// Named, ordered prompt sections rendered verbatim after `content`. The leading message
    /// declares them; later messages replace sections by name, and `null` removes one. Keep
    /// each section self-delimiting (a tag, a heading) so the model can relate an update to
    /// the original. Avoid integer-like names; JSON objects reorder those.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sections: Option<IndexMap<String, Option<String>>>,
    /// Tools that stop being available at this point.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools_removed: Option<Vec<ToolReference>>,
    /// Complete definitions of tools that become available at this point.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools_added: Option<Vec<Tool>>,
    /// Unix timestamp in milliseconds
    pub timestamp: f64,
    /// The order of the keys of the JSON this message was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

/// `string | (TextContent | ImageContent)[]`: a user message's content.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UserMessageContent {
    Text(String),
    Blocks(Vec<TextOrImageContent>),
}

impl Default for UserMessageContent {
    fn default() -> Self {
        Self::Blocks(Vec::new())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct UserMessage {
    pub role: UserRole,
    #[serde(default, deserialize_with = "null_as_default")]
    pub content: UserMessageContent,
    /// Unix timestamp in milliseconds
    pub timestamp: f64,
    /// The order of the keys of the JSON this message was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct AssistantMessage {
    pub role: AssistantRole,
    #[serde(default, deserialize_with = "null_as_default")]
    pub content: Vec<AssistantContent>,
    pub api: Api,
    pub provider: ProviderId,
    pub model: String,
    /// Concrete model reported by the provider, when reported. May equal the requested `model`
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_model: Option<String>,
    /// Provider-specific response/message identifier when the upstream API exposes one
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    /// Exact provider-native effort level used for this response. Absent for legacy or unmanaged responses.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_thinking_level: Option<String>,
    /// Redacted provider/runtime diagnostics for failures and recoveries.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<Vec<AssistantMessageDiagnostic>>,
    pub usage: Usage,
    pub stop_reason: StopReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred: Option<DeferredHandle>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_stop_reason: Option<String>,
    /// Provider indication of whether the model explicitly ended its turn.
    /// Preserved for debugging and does not currently affect agent control flow.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_turn: Option<bool>,
    /// Unix timestamp in milliseconds when the request started.
    pub timestamp: f64,
    /// Milliseconds from `timestamp` until the response ended, measured with a monotonic clock. Set by
    /// `AssistantMessageEventStream` on the final message of a response it saw start; absent for legacy messages and
    /// for deferred results fetched later.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// Pi thinking level the agent loop requested for this response. Absent outside the agent loop and for legacy responses.
    ///
    /// Last: the agent loop sets it on the finished message after the stream set `durationMs`, and JSON keeps that
    /// order.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ModelThinkingLevel>,
    /// The order of the keys of the JSON this message was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

/// The keys [`AssistantMessage`] models, as its JSON names them.
const ASSISTANT_MESSAGE_KEYS: [&str; 18] = [
    "role",
    "content",
    "api",
    "provider",
    "model",
    "responseModel",
    "responseId",
    "providerThinkingLevel",
    "diagnostics",
    "usage",
    "stopReason",
    "deferred",
    "errorMessage",
    "rawStopReason",
    "endTurn",
    "timestamp",
    "durationMs",
    "thinkingLevel",
];

/// What the JSON object a message or content block was read from holds beyond its typed fields: the order of its keys
/// and the values of the keys its type does not model. A message or block writes the keys in that order, then the
/// keys it has that the order does not list, as JavaScript appends a key an object did not have. One built in Rust
/// has neither and writes its fields in declaration order.
///
/// Equality compares the unmodeled values and ignores the order, as `toEqual` does.
///
/// One pointer wide, so blocks built in Rust, which have no record, stay as small as their fields.
#[derive(Clone, Debug, Default)]
pub struct MessageJson(Option<Arc<ReadJson>>);

/// The record a [`MessageJson`] holds for a message or block read from JSON. The unmodeled values nest as deep as
/// `JSON.parse` reads, so they are held in a `DropDeep`.
#[derive(Clone, Debug)]
struct ReadJson {
    keys: Box<[String]>,
    unmodeled: pi_durable_rs_js::DropDeep<JsonObject>,
}

impl MessageJson {
    /// Split `object` into the keys `modeled` lists, which stay in it, and the record of its order and other keys.
    pub fn take(object: &mut JsonObject, modeled: &[&str]) -> Self {
        let keys = object.keys().cloned().collect();
        let mut unmodeled = JsonObject::new();
        object.retain(|key, value| {
            if modeled.contains(&key.as_str()) {
                return true;
            }
            unmodeled.insert(key.clone(), value.take());
            false
        });
        Self(Some(Arc::new(ReadJson {
            keys,
            unmodeled: pi_durable_rs_js::DropDeep(unmodeled),
        })))
    }

    /// The record of a message built in Rust whose JavaScript object got its keys in `keys` order: it writes them in
    /// that order, then the keys it has that `keys` does not list. Providers that build a message field by field set
    /// it so the stored JSON has the key order the TypeScript pi-ai writes (anthropic_messages.rs).
    pub fn with_key_order<'a>(keys: impl IntoIterator<Item = &'a str>) -> Self {
        Self(Some(Arc::new(ReadJson {
            keys: keys.into_iter().map(str::to_owned).collect(),
            unmodeled: pi_durable_rs_js::DropDeep::default(),
        })))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// The record of an object built in Rust as an object literal with `keys`, in their order. Code that builds
    /// a message key by key starts from it and reports each later key with
    /// [`MessageJson::set_key`].
    pub fn with_keys(keys: &[&str]) -> Self {
        Self(Some(Arc::new(ReadJson {
            keys: keys.iter().map(|key| (*key).to_owned()).collect(),
            unmodeled: pi_durable_rs_js::DropDeep::default(),
        })))
    }

    /// `object[key] = value`: a key the object did not have goes last. Without a record (a message built in Rust
    /// without [`MessageJson::with_keys`]) the fields keep declaration order and this does nothing.
    pub fn set_key(&mut self, key: &str) {
        let Some(read) = &mut self.0 else { return };
        if read.keys.iter().any(|existing| existing == key) {
            return;
        }
        let read = Arc::make_mut(read);
        let mut keys = std::mem::take(&mut read.keys).into_vec();
        keys.push(key.to_owned());
        read.keys = keys.into_boxed_slice();
    }

    /// `delete object[key]`: a later assignment of the key puts it last.
    pub fn delete_key(&mut self, key: &str) {
        let Some(read) = &mut self.0 else { return };
        if !read.keys.iter().any(|existing| existing == key) {
            return;
        }
        let read = Arc::make_mut(read);
        let mut keys = std::mem::take(&mut read.keys).into_vec();
        keys.retain(|existing| existing != key);
        read.keys = keys.into_boxed_slice();
    }

    /// Write `fields`, a message's typed fields, with the unmodeled keys, in this order.
    pub fn serialize<S: Serializer>(
        &self,
        mut fields: JsonObject,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let Some(read) = &self.0 else {
            return fields.serialize(serializer);
        };
        // `JSON.stringify` of the message throws for a member nested deeper than the stack holds.
        if pi_durable_rs_js::depth::DeepJson::deeper_than(
            &*read.unmodeled,
            pi_durable_rs_js::MAX_DEPTH,
        ) {
            return Err(serde::ser::Error::custom(pi_durable_rs_js::StackOverflow));
        }
        for (key, value) in read.unmodeled.iter() {
            fields.entry(key.clone()).or_insert_with(|| value.clone());
        }
        let mut map = serializer.serialize_map(Some(fields.len()))?;
        for key in &read.keys {
            if let Some(value) = fields.shift_remove(key) {
                map.serialize_entry(key, &value)?;
            }
        }
        for (key, value) in &fields {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }

    /// The values of the keys the type does not model.
    fn unmodeled(&self) -> Option<&JsonObject> {
        self.0
            .as_deref()
            .map(|read| &*read.unmodeled)
            .filter(|unmodeled| !unmodeled.is_empty())
    }
}

impl PartialEq for MessageJson {
    fn eq(&self, other: &Self) -> bool {
        match (self.unmodeled(), other.unmodeled()) {
            (Some(a), Some(b)) => pi_durable_rs_js::depth::eq_object(a, b),
            (a, b) => a.is_none() && b.is_none(),
        }
    }
}

/// Serde for a message or content block type that keeps a [`MessageJson`] in its `json` field; `$keys` lists the keys
/// it models. The type derives serde with `remote = "Self"`. pi-durable uses it for the objects it hands on as read,
/// such as a `ModelRef`.
#[macro_export]
macro_rules! keeps_message_json {
    ($name:ident, $keys:expr) => {
        impl ::serde::Serialize for $name {
            fn serialize<S: ::serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if self.json.is_empty() {
                    return $name::serialize(self, serializer);
                }
                let fields = match $name::serialize(self, ::serde_json::value::Serializer) {
                    Ok(::serde_json::Value::Object(fields)) => fields,
                    Ok(_) => unreachable!("a struct serializes as an object"),
                    Err(error) => return Err(::serde::ser::Error::custom(error)),
                };
                self.json.serialize(fields, serializer)
            }
        }

        impl<'de> ::serde::Deserialize<'de> for $name {
            /// Reads a message or block, the order of its keys and the keys it does not model.
            fn deserialize<D: ::serde::Deserializer<'de>>(
                deserializer: D,
            ) -> Result<Self, D::Error> {
                use ::serde::de::Error as _;
                let mut object = $crate::types::JsonObject::deserialize(deserializer)?;
                let json = $crate::types::MessageJson::take(&mut object, &$keys);
                let mut message = $name::deserialize(::serde_json::Value::Object(object))
                    .map_err(D::Error::custom)?;
                message.json = json;
                Ok(message)
            }
        }
    };
}

keeps_message_json!(
    SystemMessage,
    [
        "role",
        "content",
        "sections",
        "toolsRemoved",
        "toolsAdded",
        "timestamp"
    ]
);
keeps_message_json!(UserMessage, ["role", "content", "timestamp"]);
keeps_message_json!(AssistantMessage, ASSISTANT_MESSAGE_KEYS);
keeps_message_json!(
    ToolResultMessage,
    [
        "role",
        "toolCallId",
        "toolName",
        "content",
        "details",
        "usage",
        "nestedCalls",
        "isError",
        "durationMs",
        "timestamp",
    ]
);
keeps_message_json!(TextContent, ["type", "text", "textSignature"]);
keeps_message_json!(
    ThinkingContent,
    ["type", "thinking", "thinkingSignature", "redacted"]
);
keeps_message_json!(ImageContent, ["type", "data", "mimeType"]);
keeps_message_json!(
    ToolCall,
    [
        "type",
        "id",
        "name",
        "arguments",
        "thoughtSignature",
        "namespace",
        "argumentsError",
    ]
);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NestedToolCallStatus {
    Ok,
    Error,
    /// The call was still running when the calling tool finished.
    Unfinished,
}

/// A tool call that another tool made while it ran, for example from a codemode script.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedToolCallRecord {
    pub id: String,
    pub name: String,
    /// Omitted when over the size limits; `argumentsBytes` then gives their size.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments: Option<JsonObject>,
    /// UTF-8 size of the arguments as JSON, set when `arguments` is omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments_bytes: Option<f64>,
    /// `unfinished`: the call was still running when the calling tool finished.
    pub status: NestedToolCallStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// Error text, truncated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Bounded record of the nested calls a tool made. Results are not recorded.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct NestedToolCalls {
    pub calls: Vec<NestedToolCallRecord>,
    /// False when calls were dropped, arguments omitted, or calls had not finished.
    pub complete: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct ToolResultMessage {
    pub role: ToolResultRole,
    pub tool_call_id: String,
    pub tool_name: String,
    /// Supports text and images
    #[serde(default, deserialize_with = "null_as_default")]
    pub content: Vec<TextOrImageContent>,
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<JsonValue>,
    /// Usage from the tool execution itself, if available. Not part of main LLM context accounting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    /// Calls this tool made to other tools. Kept for the session record; not sent to the model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nested_calls: Option<NestedToolCalls>,
    pub is_error: bool,
    /// Milliseconds the tool's execution took, measured with a monotonic clock. Absent for legacy results.
    ///
    /// Before `timestamp`, the order pi-durable's `append_tool_result` writes them in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// Unix timestamp in milliseconds when the result was created.
    pub timestamp: f64,
    /// The order of the keys of the JSON this message was read from, and the keys it held that this struct does not
    /// model (module docs).
    #[serde(skip)]
    pub json: MessageJson,
}

#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant, reason = "messages are passed by value")]
pub enum Message {
    System(SystemMessage),
    User(UserMessage),
    Assistant(AssistantMessage),
    ToolResult(ToolResultMessage),
}

tagged_union!(Message, "role", {
    "system" => System,
    "user" => User,
    "assistant" => Assistant,
    "toolResult" => ToolResult,
});

impl From<SystemMessage> for Message {
    fn from(message: SystemMessage) -> Self {
        Self::System(message)
    }
}

impl From<UserMessage> for Message {
    fn from(message: UserMessage) -> Self {
        Self::User(message)
    }
}

impl From<AssistantMessage> for Message {
    fn from(message: AssistantMessage) -> Self {
        Self::Assistant(message)
    }
}

impl From<ToolResultMessage> for Message {
    fn from(message: ToolResultMessage) -> Self {
        Self::ToolResult(message)
    }
}

pub type ImagesInputContent = TextOrImageContent;
pub type ImagesOutputContent = TextOrImageContent;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ImagesContext {
    pub input: Vec<ImagesInputContent>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ImagesStopReason {
    #[default]
    Stop,
    Error,
    Aborted,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssistantImages {
    pub api: ImageApi,
    pub provider: ProviderId,
    pub model: String,
    pub output: Vec<ImagesOutputContent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    pub stop_reason: ImagesStopReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Unix timestamp in milliseconds
    pub timestamp: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassifierChoiceQuestion {
    pub instructions: String,
    pub criteria: IndexMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassifierScoreQuestion {
    pub instructions: String,
    pub criteria: Vec<String>,
}

/// The criteria of a `ClassifierBoolQuestion`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassifierBoolCriteria {
    pub r#true: String,
    pub r#false: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassifierBoolQuestion {
    pub instructions: String,
    pub criteria: ClassifierBoolCriteria,
}

/// Tagged by `type`: `choice`, `score` or `bool`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ClassifierQuestion {
    Choice(ClassifierChoiceQuestion),
    Score(ClassifierScoreQuestion),
    Bool(ClassifierBoolQuestion),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ClassifierContext {
    pub state: JsonObject,
    /// Images judged together with `state`. Only models whose `input` includes `"image"` accept them;
    /// other models return an error result.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub images: Option<Vec<ImageContent>>,
    pub questions: IndexMap<String, ClassifierQuestion>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassifierChoiceAnswer {
    pub choice: String,
    pub probabilities: IndexMap<String, f64>,
    pub confidence: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassifierScoreAnswer {
    pub score: f64,
    pub confidence: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassifierBoolAnswer {
    pub probability: f64,
}

/// Tagged by `type`: `choice`, `score` or `bool`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ClassifierAnswer {
    Choice(ClassifierChoiceAnswer),
    Score(ClassifierScoreAnswer),
    Bool(ClassifierBoolAnswer),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ClassifierStopReason {
    #[default]
    Stop,
    Error,
    Aborted,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassifierResult {
    pub api: ClassifierApi,
    pub provider: ProviderId,
    pub model: String,
    pub answers: IndexMap<String, ClassifierAnswer>,
    /// Token usage and its cost, when the service reports token counts. The cost is the model's catalog price,
    /// or the billed amount (`cost.totalFromProvider`) when the service reports one, such as OpenRouter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    /// Provider-specific response identifier when the service reports one, such as OpenRouter's generation ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    pub stop_reason: ClassifierStopReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Unix timestamp in milliseconds
    pub timestamp: f64,
}

/// OpenAI grammar variants for constrained sampling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrammarFormat {
    OpenaiLark,
    OpenaiRegex,
}

pub type GrammarVariants = IndexMap<GrammarFormat, String>;

/// `strict` of a `json_schema` constrained sampling config.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JsonSchemaStrictness {
    Prefer,
    Require,
}

/// Optional provider-side constrained sampling configs for a tool.
///
/// The `json_schema` value roughly maps to the concept of `strict` in APIs which is
/// implemented as json-schema constrained sampling by APIs. Grammar variants let
/// callers provide provider-specific encodings of the same intended language.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConstrainedSamplingConfig {
    JsonSchema { strict: JsonSchemaStrictness },
    Grammar { variants: GrammarVariants },
}

/// `false | ConstrainedSamplingConfig`: a tool's `constrainedSampling`.
#[derive(Clone, Debug, PartialEq)]
pub enum ToolConstrainedSampling {
    /// `false`.
    Disabled,
    Config(ConstrainedSamplingConfig),
}

impl Serialize for ToolConstrainedSampling {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Disabled => serializer.serialize_bool(false),
            Self::Config(config) => config.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ToolConstrainedSampling {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match Value::deserialize(deserializer)? {
            Value::Bool(false) => Ok(Self::Disabled),
            value => pi_durable_rs_js::from_value(value)
                .map(Self::Config)
                .map_err(D::Error::custom),
        }
    }
}

/// A tool the model may call. `parameters` is the JSON Schema of its arguments: pi-schema's builders (which also type
/// the arguments), TypeBox schemas, or any JSON Schema object.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tool {
    pub name: String,
    pub description: String,
    pub parameters: JsonValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub constrained_sampling: Option<ToolConstrainedSampling>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ToolReference {
    pub name: String,
}

/// Request input accepted by the public stream entry points (`Models.stream()`,
/// `streamSimple()`, ...). `systemPrompt` and `tools` are shorthand for a leading
/// system message; `normalizeContext()` folds them into one before the request
/// reaches a provider.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Context {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    pub messages: Vec<Message>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<Tool>>,
}

/// Normalized request context passed to providers and API implementations. The
/// prompt and tool declarations are carried by the transcript's system messages.
/// Only `normalizeContext()` produces this type, so a raw `Context` cannot reach
/// provider code by accident.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[non_exhaustive]
pub struct TranscriptContext {
    pub messages: Vec<Message>,
}

impl TranscriptContext {
    /// For `normalizeContext()`: the only way to make a transcript context.
    pub(crate) fn new(messages: Vec<Message>) -> Self {
        Self { messages }
    }
}

/// Event protocol for AssistantMessageEventStream.
///
/// Successful streams emit `start` before partial updates and terminate with
/// `done`. A stream may terminate directly with `error` when request setup fails
/// before generation starts; after `start`, failures also terminate with `error`.
/// Direct `streamSimple()` calls throw synchronously when request auth is missing.
/// Updates and `done` must never appear before `start`.
///
/// `partial` is the shared live response-so-far helper, not an event-time
/// snapshot. Text and thinking blocks are empty when their `*_start` event is
/// emitted and grow only through their corresponding `*_delta` events until the
/// authoritative `*_end`. Redacted thinking may be complete at start and emit no
/// deltas. Tool-call arguments at `toolcall_start` are provider-specific;
/// `toolcall_delta` carries subsequent JSON updates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AssistantMessageEvent {
    Start {
        partial: AssistantMessage,
    },
    #[serde(rename_all = "camelCase")]
    TextStart {
        content_index: usize,
        partial: AssistantMessage,
    },
    #[serde(rename_all = "camelCase")]
    TextDelta {
        content_index: usize,
        delta: String,
        partial: AssistantMessage,
    },
    #[serde(rename_all = "camelCase")]
    TextEnd {
        content_index: usize,
        content: String,
        partial: AssistantMessage,
    },
    #[serde(rename_all = "camelCase")]
    ThinkingStart {
        content_index: usize,
        partial: AssistantMessage,
    },
    #[serde(rename_all = "camelCase")]
    ThinkingDelta {
        content_index: usize,
        delta: String,
        partial: AssistantMessage,
    },
    #[serde(rename_all = "camelCase")]
    ThinkingEnd {
        content_index: usize,
        content: String,
        partial: AssistantMessage,
    },
    #[serde(rename = "toolcall_start", rename_all = "camelCase")]
    ToolcallStart {
        content_index: usize,
        partial: AssistantMessage,
    },
    #[serde(rename = "toolcall_delta", rename_all = "camelCase")]
    ToolcallDelta {
        content_index: usize,
        delta: String,
        partial: AssistantMessage,
    },
    #[serde(rename = "toolcall_end", rename_all = "camelCase")]
    ToolcallEnd {
        content_index: usize,
        tool_call: ToolCall,
        partial: AssistantMessage,
    },
    /// `reason` is `stop`, `length`, `toolUse` or `deferred`.
    Done {
        reason: StopReason,
        message: AssistantMessage,
    },
    /// `reason` is `aborted` or `error`.
    Error {
        reason: StopReason,
        error: AssistantMessage,
    },
}

/// Fields shared by every catalog entry, regardless of what you can do with it.
pub trait BaseModel {
    fn id(&self) -> &str;
    fn name(&self) -> &str;
    fn api(&self) -> &str;
    fn provider(&self) -> &str;
    fn base_url(&self) -> &str;
    fn input(&self) -> &[ModelInputModality];
    /// Provider input limits and cache-safe preprocessing metadata.
    fn input_limits(&self) -> Option<&ModelInputLimits>;
    fn cost(&self) -> &ModelCost;
    fn headers(&self) -> Option<&IndexMap<String, String>>;
    /// Place among similar matches in model lists and fuzzy model lookups. Lower sorts first; unset is 0.
    /// One scale across all providers: lookups compare it between models of different providers.
    fn rank(&self) -> Option<f64>;
    /// Short note that model lists show next to the model and search.
    fn label(&self) -> Option<&str>;
}

macro_rules! impl_base_model {
    ($name:ty) => {
        impl BaseModel for $name {
            fn id(&self) -> &str {
                &self.id
            }
            fn name(&self) -> &str {
                &self.name
            }
            fn api(&self) -> &str {
                &self.api
            }
            fn provider(&self) -> &str {
                &self.provider
            }
            fn base_url(&self) -> &str {
                &self.base_url
            }
            fn input(&self) -> &[ModelInputModality] {
                &self.input
            }
            fn input_limits(&self) -> Option<&ModelInputLimits> {
                self.input_limits.as_ref()
            }
            fn cost(&self) -> &ModelCost {
                &self.cost
            }
            fn headers(&self) -> Option<&IndexMap<String, String>> {
                self.headers.as_ref()
            }
            fn rank(&self) -> Option<f64> {
                self.rank
            }
            fn label(&self) -> Option<&str> {
                self.label.as_deref()
            }
        }
    };
}

tag!(ChatModelType::Chat = "chat");
tag!(ImageModelType::Image = "image");
tag!(ClassifierModelType::Classifier = "classifier");

/// Chat model: usable with `stream()` and friends.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub id: String,
    pub name: String,
    pub api: Api,
    pub provider: ProviderId,
    pub base_url: String,
    pub input: Vec<ModelInputModality>,
    /// Provider input limits and cache-safe preprocessing metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub cost: ModelCost,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    /// Place among similar matches in model lists and fuzzy model lookups. Lower sorts first; unset is 0.
    /// One scale across all providers: lookups compare it between models of different providers.
    /// Providers set it to demote secondary entries, such as llama.cpp's cached copy of a preset's model file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank: Option<f64>,
    /// Short note that model lists show next to the model and search, such as "preset" or "hf cache".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Optional: chat is the default model type, so models without `type` are chat
    /// models. Narrow mixed model lists with `isModelType()` instead of comparing
    /// `type` directly.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r#type: Option<ChatModelType>,
    pub reasoning: bool,
    /// Maps pi thinking levels to provider/model-specific values.
    /// Missing keys use provider defaults. null marks a level as unsupported.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_level_map: Option<ThinkingLevelMap>,
    /// Prompt cache lifetimes per retention tier. Unset when the provider's cache behavior is unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<ModelPromptCache>,
    pub context_window: f64,
    pub max_tokens: f64,
    /// Default sampling parameters for this model. See {@link StreamOptions.samplingParams}; per-request keys override these.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params: Option<SamplingParams>,
    /// Sampling parameter overrides selected by the effective pi thinking level.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params_by_thinking_level: Option<SamplingParamsByThinkingLevel>,
    /// Compatibility overrides for OpenAI-compatible APIs. If not set, auto-detected from baseUrl.
    /// Its shape depends on `api` (`OpenAICompletionsCompat`, `AnthropicMessagesCompat`, ...).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

impl_base_model!(Model);

/// Output modality of an image model.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ImageModelOutput {
    Text,
    Image,
}

/// Image-generation model: usable with `generateImages()` only.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageModel {
    pub id: String,
    pub name: String,
    pub api: ImageApi,
    pub provider: ProviderId,
    pub base_url: String,
    pub input: Vec<ModelInputModality>,
    /// Provider input limits and cache-safe preprocessing metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub cost: ModelCost,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    /// Place among similar matches in model lists and fuzzy model lookups. Lower sorts first; unset is 0.
    /// One scale across all providers: lookups compare it between models of different providers.
    /// Providers set it to demote secondary entries, such as llama.cpp's cached copy of a preset's model file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank: Option<f64>,
    /// Short note that model lists show next to the model and search, such as "preset" or "hf cache".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub r#type: ImageModelType,
    /// Output modalities. Always includes `"image"`; `"text"` means the model can also return text blocks.
    pub output: Vec<ImageModelOutput>,
}

impl_base_model!(ImageModel);

/// Structured classifier model: usable with `classify()` only.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassifierModel {
    pub id: String,
    pub name: String,
    pub api: ClassifierApi,
    pub provider: ProviderId,
    pub base_url: String,
    pub input: Vec<ModelInputModality>,
    /// Provider input limits and cache-safe preprocessing metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub cost: ModelCost,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    /// Place among similar matches in model lists and fuzzy model lookups. Lower sorts first; unset is 0.
    /// One scale across all providers: lookups compare it between models of different providers.
    /// Providers set it to demote secondary entries, such as llama.cpp's cached copy of a preset's model file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank: Option<f64>,
    /// Short note that model lists show next to the model and search, such as "preset" or "hf cache".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub r#type: ClassifierModelType,
    pub context_window: f64,
    /// Compatibility overrides for System One APIs. If not set, auto-detected from provider, baseUrl, and id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

impl_base_model!(ClassifierModel);

/// What a catalog entry is for. Decides which `Models` operation accepts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ModelType {
    Chat,
    Image,
    Classifier,
}

/// Anything a provider can list: `ModelTypeMap[ModelType]`. Narrow with `isModelType()`.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant, reason = "models are passed by value")]
pub enum AnyModel {
    Chat(Model),
    Image(ImageModel),
    Classifier(ClassifierModel),
}

impl AnyModel {
    pub fn model_type(&self) -> ModelType {
        match self {
            Self::Chat(_) => ModelType::Chat,
            Self::Image(_) => ModelType::Image,
            Self::Classifier(_) => ModelType::Classifier,
        }
    }
}

impl Serialize for AnyModel {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Chat(model) => model.serialize(serializer),
            Self::Image(model) => model.serialize(serializer),
            Self::Classifier(model) => model.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for AnyModel {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        // A model without `type` is a chat model.
        let result = match value.get("type").and_then(Value::as_str) {
            None | Some("chat") => pi_durable_rs_js::from_value(value).map(Self::Chat),
            Some("image") => pi_durable_rs_js::from_value(value).map(Self::Image),
            Some("classifier") => pi_durable_rs_js::from_value(value).map(Self::Classifier),
            Some(other) => return Err(D::Error::custom(format!("unknown model type {other:?}"))),
        };
        result.map_err(D::Error::custom)
    }
}

impl BaseModel for AnyModel {
    fn id(&self) -> &str {
        self.base().id()
    }
    fn name(&self) -> &str {
        self.base().name()
    }
    fn api(&self) -> &str {
        self.base().api()
    }
    fn provider(&self) -> &str {
        self.base().provider()
    }
    fn base_url(&self) -> &str {
        self.base().base_url()
    }
    fn input(&self) -> &[ModelInputModality] {
        self.base().input()
    }
    fn input_limits(&self) -> Option<&ModelInputLimits> {
        self.base().input_limits()
    }
    fn cost(&self) -> &ModelCost {
        self.base().cost()
    }
    fn headers(&self) -> Option<&IndexMap<String, String>> {
        self.base().headers()
    }
    fn rank(&self) -> Option<f64> {
        self.base().rank()
    }
    fn label(&self) -> Option<&str> {
        self.base().label()
    }
}

impl AnyModel {
    fn base(&self) -> &dyn BaseModel {
        match self {
            Self::Chat(model) => model,
            Self::Image(model) => model,
            Self::Classifier(model) => model,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tool_call_arguments_nested_100_000_levels_fail_to_serialize_without_overflowing() {
        // As the streaming parser gives them: any depth.
        let mut stream = crate::utils::streaming_json::ToolCallArgumentsStream::new();
        let text = format!("{{\"a\":{}{}}}", "[".repeat(100_000), "]".repeat(100_000));
        let arguments = ToolCallArguments::from(stream.append(&text));
        assert!(arguments.deeper_than(pi_durable_rs_js::MAX_DEPTH));
        let error = serde_json::to_value(&arguments).unwrap_err();
        assert_eq!(error.to_string(), "Maximum call stack size exceeded");
        drop(arguments);
        drop(stream);

        let arguments = ToolCallArguments::from(json!({ "a": [[1]] }).as_object().unwrap().clone());
        assert!(!arguments.deeper_than(3));
        assert!(arguments.deeper_than(2));
        assert_eq!(
            serde_json::to_value(&arguments).unwrap(),
            json!({ "a": [[1]] })
        );
    }

    #[test]
    fn shared_text_and_tool_call_arguments_write_the_same_json() {
        let block: AssistantContent = pi_durable_rs_js::from_value(json!({
            "type": "toolCall",
            "id": "call_1",
            "name": "write",
            "arguments": { "path": "a.txt", "content": "x", "nested": { "list": [1, 2.5, null, true] } },
            "thoughtSignature": "sig",
        }))
        .unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&block).unwrap()),
            r#"{"type":"toolCall","id":"call_1","name":"write","arguments":{"path":"a.txt","content":"x","nested":{"list":[1,2.5,null,true]}},"thoughtSignature":"sig"}"#
        );
        let text = TextContent::new("hello");
        assert_eq!(
            serde_json::to_value(&text).unwrap(),
            json!({ "type": "text", "text": "hello" })
        );
    }

    /// A `pi.system` delta with both tool keys has the key order of pi-durable's `system_entry`:
    /// `role`, `content`, `sections`, `toolsRemoved`, `toolsAdded`, `timestamp`.
    #[test]
    fn system_message_writes_tools_removed_before_tools_added() {
        let message = SystemMessage {
            role: SystemRole::System,
            content: SystemMessageContent::Text(String::new()),
            sections: Some(IndexMap::from([
                ("cwd".to_owned(), Some("<cwd>\n/tmp\n</cwd>".to_owned())),
                ("legacy".to_owned(), None),
            ])),
            tools_added: Some(vec![Tool {
                name: "read".to_owned(),
                description: "Read a file".to_owned(),
                parameters: json!({ "type": "object", "properties": {} }),
                constrained_sampling: None,
            }]),
            tools_removed: Some(vec![ToolReference {
                name: "read".to_owned(),
            }]),
            timestamp: 1767225600000.0,
            json: MessageJson::default(),
        };
        let text = pi_durable_rs_js::stringify(&serde_json::to_value(&message).unwrap());
        assert_eq!(
            text,
            concat!(
                r#"{"role":"system","content":"","sections":{"cwd":"<cwd>\n/tmp\n</cwd>","legacy":null},"#,
                r#""toolsRemoved":[{"name":"read"}],"#,
                r#""toolsAdded":[{"name":"read","description":"Read a file","parameters":{"type":"object","properties":{}}}],"#,
                r#""timestamp":1767225600000}"#,
            )
        );
        let read: SystemMessage = serde_json::from_str(&text).unwrap();
        assert_eq!(read, message);
    }

    /// An assistant message read from JSON writes the keys in the order it read them, with the keys it does not
    /// model; a key it gains goes last, as JavaScript appends it. One built in Rust writes declaration order.
    #[test]
    fn assistant_message_keeps_the_order_and_unmodeled_keys_it_was_read_with() {
        let text = concat!(
            r#"{"role":"assistant","content":[],"api":"faux","provider":"faux","model":"m1","#,
            r#""usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"#,
            r#""stopReason":"stop","timestamp":5,"responseId":"msg_1","trace":{"b":1,"a":2}}"#,
        );
        let mut message: AssistantMessage = serde_json::from_str(text).unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&message).unwrap()),
            text
        );
        message.stop_reason = StopReason::Aborted;
        message.error_message = Some("cut".to_owned());
        let written = pi_durable_rs_js::stringify(&serde_json::to_value(&message).unwrap());
        assert_eq!(
            written,
            format!(
                "{},\"errorMessage\":\"cut\"}}",
                text.replace(r#""stop""#, r#""aborted""#)
                    .strip_suffix('}')
                    .unwrap()
            )
        );
        let built = AssistantMessage {
            response_id: Some("msg_1".to_owned()),
            timestamp: 5.0,
            ..AssistantMessage::default()
        };
        let value = serde_json::to_value(&built).unwrap();
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
                "role",
                "content",
                "api",
                "provider",
                "model",
                "responseId",
                "usage",
                "stopReason",
                "timestamp"
            ]
        );
        let read: AssistantMessage = pi_durable_rs_js::from_value(value).unwrap();
        assert_eq!(read, built);
    }

    /// An assistant message read from text whose unknown content block, unmodeled key and tool call arguments nest
    /// 100,000 levels deep, on a thread with a 2 MiB stack: it is copied, compared, formatted and dropped without
    /// overflowing the stack, and writing it fails with the RangeError JavaScript's `JSON.stringify` throws.
    #[test]
    fn a_message_with_members_nested_100_000_levels_deep_is_copied_compared_formatted_and_dropped()
    {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
                let text = format!(
                    r#"{{"role":"assistant","content":[{{"type":"mystery","payload":{deep}}},{{"type":"text","text":"a","extra":{deep}}},{{"type":"toolCall","id":"c","name":"t","arguments":{{"x":{deep}}}}}],"api":"x","provider":"x","model":"x","usage":{{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}}},"stopReason":"stop","timestamp":1,"deep":{deep}}}"#
                );
                let message: AssistantMessage = pi_durable_rs_js::from_str(&text).unwrap();
                assert!(matches!(message.content[0], AssistantContent::Unknown(_)));
                let copy = message.clone();
                assert_eq!(copy, message);
                let other: AssistantMessage =
                    pi_durable_rs_js::from_str(&text.replacen("\"a\"", "\"b\"", 1)).unwrap();
                assert_ne!(other, message);
                let printed = format!("{message:?}");
                assert!(printed.contains("Array [..]"), "{}", &printed[..200]);
                let error = pi_durable_rs_js::to_string(&message).unwrap_err();
                assert_eq!(error.to_string(), "Maximum call stack size exceeded");
                let assertion = std::panic::catch_unwind(|| assert_eq!(other, message));
                assert!(assertion.is_err());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Content blocks read from JSON write their keys in the order they read them, with the keys they do not model;
    /// equality ignores the order. Blocks built in Rust write declaration order.
    #[test]
    fn content_blocks_keep_the_order_and_unmodeled_keys_they_were_read_with() {
        let text = concat!(
            r#"[{"text":"a","type":"text","cache":{"b":1,"a":2}},"#,
            r#"{"thinking":"t","redacted":false,"type":"thinking","extra":1},"#,
            r#"{"arguments":{"z":1,"y":2},"type":"toolCall","name":"n","id":"c","server":true}]"#,
        );
        let content: Vec<AssistantContent> = serde_json::from_str(text).unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&content).unwrap()),
            text
        );
        let image = r#"[{"mimeType":"image/png","type":"image","data":"AA","detail":"low"}]"#;
        let user: Vec<TextOrImageContent> = serde_json::from_str(image).unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&user).unwrap()),
            image
        );
        let reordered: TextContent = serde_json::from_str(r#"{"text":"a","type":"text"}"#).unwrap();
        assert_eq!(reordered, TextContent::new("a"));
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(TextContent::new("a")).unwrap()),
            r#"{"type":"text","text":"a"}"#
        );
    }

    /// A block of a type the unions do not have, such as the agent app's `file` attachment, reads as `Unknown` and
    /// writes back byte for byte, in user, tool result and assistant content.
    #[test]
    fn content_blocks_of_unknown_types_write_back_unchanged() {
        let file = r#"{"type":"file","file":"594f5228.csv","name":"Visa.csv","mimeType":"text/csv","size":83080,"number":1}"#;
        let user = format!(
            r#"{{"role":"user","content":[{{"type":"text","text":"see"}},{file}],"timestamp":1}}"#
        );
        let message: Message = serde_json::from_str(&user).unwrap();
        let Message::User(read) = &message else {
            panic!("a user message")
        };
        let UserMessageContent::Blocks(blocks) = &read.content else {
            panic!("blocks")
        };
        assert_eq!(
            blocks[1],
            TextOrImageContent::Unknown(pi_durable_rs_js::DropDeep(
                serde_json::from_str(file).unwrap()
            ))
        );
        assert_eq!(pi_durable_rs_js::to_string(&message).unwrap(), user);

        let result = format!(
            r#"{{"role":"toolResult","toolCallId":"c1","toolName":"read","content":[{file},{{"kind":"no type"}}],"isError":false,"timestamp":2}}"#
        );
        let message: Message = serde_json::from_str(&result).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&message).unwrap(), result);

        let assistant = concat!(
            r#"{"role":"assistant","content":[{"type":"serverToolUse","id":"s1","input":{"q":1}},"#,
            r#"{"type":"text","text":"ok"}],"api":"faux","provider":"faux","model":"m","#,
            r#""usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"#,
            r#""cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"#,
            r#""stopReason":"stop","timestamp":3}"#,
        );
        let message: Message = serde_json::from_str(assistant).unwrap();
        let Message::Assistant(read) = &message else {
            panic!("an assistant message")
        };
        assert!(matches!(read.content[0], AssistantContent::Unknown(_)));
        assert_eq!(pi_durable_rs_js::to_string(&message).unwrap(), assistant);

        // A block of a known type still has to be one.
        assert!(serde_json::from_str::<TextOrImageContent>(r#"{"type":"text"}"#).is_err());
    }

    /// An image block without `data`, as the agent app stores an image it keeps in a file, is an image with empty
    /// `data` and writes back without it, in user and tool result content; once code sets `data`, it is written last.
    #[test]
    fn image_blocks_without_data_write_back_unchanged() {
        let image = r#"{"type":"image","file":"6120a32e.png","mimeType":"image/png","width":1200,"height":830}"#;
        let user = format!(
            r#"{{"role":"user","content":[{image},{{"type":"text","text":"see"}}],"timestamp":1}}"#
        );
        let message: Message = serde_json::from_str(&user).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&message).unwrap(), user);
        let result = format!(
            r#"{{"role":"toolResult","toolCallId":"c1","toolName":"read","content":[{image}],"isError":false,"timestamp":2}}"#
        );
        let message: Message = serde_json::from_str(&result).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&message).unwrap(), result);

        let mut block: ImageContent = serde_json::from_str(image).unwrap();
        assert_eq!(block.data, None);
        assert_eq!(block.mime_type, "image/png");
        block.data = Some("AA".to_owned());
        assert_eq!(
            pi_durable_rs_js::to_string(&block).unwrap(),
            r#"{"type":"image","file":"6120a32e.png","mimeType":"image/png","width":1200,"height":830,"data":"AA"}"#
        );
    }

    /// An image block stored with empty `data` keeps it: `""` is not an absent `data`.
    #[test]
    fn image_blocks_with_empty_data_write_back_unchanged() {
        let image = r#"{"type":"image","data":"","mimeType":"image/png"}"#;
        let block: ImageContent = serde_json::from_str(image).unwrap();
        assert_eq!(block.data.as_deref(), Some(""));
        assert_eq!(pi_durable_rs_js::to_string(&block).unwrap(), image);
        let user = format!(r#"{{"role":"user","content":[{image}],"timestamp":1}}"#);
        let message: Message = serde_json::from_str(&user).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&message).unwrap(), user);
    }

    /// An image block with keys `ImageContent` does not model, before and after its own, writes them back in their
    /// order, with or without `data`.
    #[test]
    fn image_blocks_with_extra_members_write_back_unchanged() {
        for image in [
            r#"{"file":"a.png","type":"image","width":3,"data":"AA","note":{"b":1,"a":[2]},"mimeType":"image/png","height":4}"#,
            r#"{"id":"x","type":"image","mimeType":"image/jpeg","file":"b.jpg","width":1,"height":2,"alt":null}"#,
        ] {
            let block: ImageContent = serde_json::from_str(image).unwrap();
            assert_eq!(pi_durable_rs_js::to_string(&block).unwrap(), image);
            let result = format!(
                r#"{{"role":"toolResult","toolCallId":"c1","toolName":"read","content":[{image}],"isError":false,"timestamp":2}}"#
            );
            let message: Message = serde_json::from_str(&result).unwrap();
            assert_eq!(pi_durable_rs_js::to_string(&message).unwrap(), result);
        }
    }

    /// Every message role keeps the order and unmodeled keys of the JSON it was read from, through `Message`.
    #[test]
    fn messages_of_every_role_keep_the_json_they_were_read_with() {
        for text in [
            r#"{"timestamp":1,"role":"system","content":"s","x":1}"#,
            r#"{"timestamp":1,"content":"hi","role":"user","source":{"b":1,"a":2}}"#,
            r#"{"role":"toolResult","toolCallId":"c1","toolName":"read","isError":false,"content":[],"timestamp":2,"origin":"app"}"#,
        ] {
            let message: Message = serde_json::from_str(text).unwrap();
            assert_eq!(
                pi_durable_rs_js::stringify(&serde_json::to_value(&message).unwrap()),
                text
            );
        }
        let read: UserMessage =
            serde_json::from_str(r#"{"role":"user","content":"hi","timestamp":1,"x":1}"#).unwrap();
        let built = UserMessage {
            content: UserMessageContent::Text("hi".to_owned()),
            timestamp: 1.0,
            ..UserMessage::default()
        };
        assert_ne!(read, built, "an unmodeled key is part of the value");
    }

    fn usage_text(usage: &Usage) -> String {
        pi_durable_rs_js::stringify(&serde_json::to_value(usage).unwrap())
    }

    /// A faux usage as crates/pi-durable-rs/tests/scenarios/fixtures/expected/compaction-then-turn/commits.jsonl records it.
    const FAUX_USAGE: &str = r#"{"input":0,"output":2,"cacheRead":0,"cacheWrite":6,"totalTokens":8,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}"#;

    #[test]
    fn usage_without_an_order_writes_the_recorded_faux_order() {
        let usage = Usage {
            output: 2.0,
            cache_write: 6.0,
            total_tokens: 8.0,
            ..Usage::default()
        };
        assert_eq!(usage_text(&usage), FAUX_USAGE);
        let read: Usage = serde_json::from_str(FAUX_USAGE).unwrap();
        assert_eq!(usage_text(&read), FAUX_USAGE);
    }

    /// Anthropic starts from `{ input, output, cacheRead, cacheWrite, totalTokens, cost }` and assigns
    /// `cacheWrite1h` at `message_start` and `reasoning` at `message_delta`, so both follow
    /// `cost`.
    #[test]
    fn usage_without_an_order_appends_optional_counters_after_cost() {
        let usage = Usage {
            input: 3.0,
            output: 5.0,
            total_tokens: 8.0,
            cache_write_1h: Some(0.0),
            reasoning: Some(2.0),
            ..Usage::default()
        };
        let text = r#"{"input":3,"output":5,"cacheRead":0,"cacheWrite":0,"totalTokens":8,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0},"cacheWrite1h":0,"reasoning":2}"#;
        assert_eq!(usage_text(&usage), text);
        let read: Usage = serde_json::from_str(text).unwrap();
        assert_eq!(read, usage);
        assert_eq!(usage_text(&read), text);
    }

    /// The OpenAI Codex provider builds `{ input, output, cacheRead, cacheWrite, reasoning, totalTokens, cost }`.
    #[test]
    fn usage_with_splits_before_total_writes_reasoning_before_total_tokens() {
        let mut usage = Usage {
            input: 3.0,
            output: 5.0,
            reasoning: Some(2.0),
            total_tokens: 8.0,
            key_order: UsageKeyOrder::splits_before_total(),
            ..Usage::default()
        };
        let text = r#"{"input":3,"output":5,"cacheRead":0,"cacheWrite":0,"reasoning":2,"totalTokens":8,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}"#;
        assert_eq!(usage_text(&usage), text);
        let mut read: Usage = serde_json::from_str(text).unwrap();
        assert_eq!(usage_text(&read), text);
        // A counter the object lacked is appended, as JavaScript assigns it.
        usage.cache_write_1h = Some(1.0);
        read.cache_write_1h = Some(1.0);
        let appended = r#"{"input":3,"output":5,"cacheRead":0,"cacheWrite":0,"reasoning":2,"totalTokens":8,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0},"cacheWrite1h":1}"#;
        assert_eq!(usage_text(&usage), appended);
        assert_eq!(usage_text(&read), appended);
    }
}
