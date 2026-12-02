//! Port of packages/ai/src/utils/error-body.ts at upstream 0b251093e.
//!
//! Shared normalization for provider HTTP error objects.
//!
//! Endpoints behind a proxy / gateway may return a non-2xx response whose body the provider SDK cannot fold into
//! `error.message`. The SDK error object still carries the HTTP status and the raw/parsed body, but under
//! SDK-specific field names. Provider catch blocks that read only `error.message` therefore drop the body and surface
//! opaque messages like `"403 status code (no body)"` or collapse to `"Unknown: UnknownError"`.
//!
//! `normalizeProviderError` probes the known SDK field shapes (Mistral, `openai`, `@google/genai`, AWS Bedrock) and
//! returns a struct each provider composes into its display string. The `messageCarriesBody` flag captures the
//! Anthropic / `@google/genai` happy path where the SDK already folded the body into the message, so providers can
//! preserve it without double-printing.
//!
//! Deviations:
//! - A thrown value is [`Thrown`]: a Rust error, or a JSON value for a non-`Error` throw. The SDK fields upstream
//!   probes on any error object are the fields of [`SdkError`], which Rust providers (direct HTTP, no SDK) build for an
//!   HTTP failure; any other error has none of them.
//! - A field that upstream reads as an arbitrary value is an [`SdkErrorValue`]: parsed JSON, a response stream (an
//!   object with a `pipe` method), or a class instance. JavaScript's prototype check becomes the variant.
//! - The `cause` chain is `Error::source()`. A cause's `name` and `code` come from an [`SdkError`] cause; other causes
//!   have the name `Error` and no code.
//! - `String.prototype.trim` is [`pi_js::trim`]: JavaScript's whitespace differs from Rust's (it includes U+FEFF and
//!   leaves out U+0085).
//! - Rust only: [`SdkError::connection_error`] builds the error the `openai` SDK throws when `fetch` fails before a
//!   response, and [`SdkError::terminated`] the error undici throws when a response body breaks off, from reqwest's
//!   error, so a Rust provider's network failure reads as upstream's. [`response_status_text`] is undici's
//!   `response.statusText`.

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use serde_json::Value;

use crate::utils::diagnostics::DiagnosticErrorCode;
use crate::utils::text::owned_slice;

pub const MAX_PROVIDER_ERROR_BODY_CHARS: usize = 4000;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NormalizedProviderError {
    /// HTTP status code, when one could be extracted from the SDK error object.
    pub status: Option<f64>,
    /// Raw HTTP body reason, already trimmed and truncated to the cap.
    pub body: Option<String>,
    /// `error.message`, or `safeJsonStringify(error)` for a non-`Error` throw.
    pub message: String,
    /// True when `message` already contains the body (no separate body to add).
    pub message_carries_body: bool,
}

/// A value an SDK error field holds where upstream reads `unknown`.
#[derive(Clone, Debug, PartialEq)]
pub enum SdkErrorValue {
    /// Parsed JSON: a string, a plain object (a parsed body), or any other JSON value.
    Json(Value),
    /// An unread response stream: an object with a `pipe` method.
    Stream,
    /// An instance of a class (an HTTP response wrapper, an SDK inner error): never an HTTP body.
    Instance,
}

/// `$metadata` of an AWS SDK error.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SdkErrorMetadata {
    pub http_status_code: Option<f64>,
}

/// `$response` of an AWS SDK error.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SdkErrorResponse {
    pub status_code: Option<f64>,
    pub body: Option<SdkErrorValue>,
}

/// Upstream's `SdkErrorShape`: an `Error` with the SDK fields `normalizeProviderError` probes, and the `name`, `code`
/// and `cause` that `withCauseDetail` reads. Numeric fields that hold no number are `None`.
#[derive(Clone, Default)]
pub struct SdkError {
    /// `error.name`; `Error` when empty.
    pub name: String,
    pub message: String,
    /// Mistral.
    pub status_code: Option<f64>,
    /// `openai`, `@google/genai`.
    pub status: Option<f64>,
    /// Mistral's raw body.
    pub body: Option<SdkErrorValue>,
    /// The `openai` SDK's parsed JSON body.
    pub error: Option<SdkErrorValue>,
    /// Bedrock.
    pub metadata: Option<SdkErrorMetadata>,
    /// Bedrock.
    pub response: Option<SdkErrorResponse>,
    /// Node's `error.code`, such as `ECONNREFUSED`.
    pub code: Option<DiagnosticErrorCode>,
    pub cause: Option<Arc<dyn Error + Send + Sync>>,
}

impl SdkError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            ..Self::default()
        }
    }

    /// `error.name`.
    pub fn name(&self) -> &str {
        if self.name.is_empty() {
            "Error"
        } else {
            &self.name
        }
    }
}

impl fmt::Debug for SdkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SdkError")
            .field("name", &self.name)
            .field("message", &self.message)
            .field("status_code", &self.status_code)
            .field("status", &self.status)
            .field("body", &self.body)
            .field("error", &self.error)
            .field("metadata", &self.metadata)
            .field("response", &self.response)
            .field("code", &self.code)
            .field("cause", &self.cause.as_ref().map(|cause| cause.to_string()))
            .finish()
    }
}

impl fmt::Display for SdkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for SdkError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn Error + 'static))
    }
}

/// A thrown value: upstream's `unknown` in `normalizeProviderError(error: unknown)`.
#[derive(Clone, Copy)]
pub enum Thrown<'a> {
    /// `error instanceof Error`.
    Error(&'a (dyn Error + 'static)),
    /// Any other thrown value.
    Value(&'a Value),
}

impl<'a> From<&'a (dyn Error + 'static)> for Thrown<'a> {
    fn from(error: &'a (dyn Error + 'static)) -> Self {
        Self::Error(error)
    }
}

impl<'a> From<&'a (dyn Error + Send + Sync + 'static)> for Thrown<'a> {
    fn from(error: &'a (dyn Error + Send + Sync + 'static)) -> Self {
        Self::Error(error)
    }
}

impl<'a> From<&'a SdkError> for Thrown<'a> {
    fn from(error: &'a SdkError) -> Self {
        Self::Error(error)
    }
}

impl<'a> From<&'a Value> for Thrown<'a> {
    fn from(value: &'a Value) -> Self {
        Self::Value(value)
    }
}

pub fn normalize_provider_error<'a>(error: impl Into<Thrown<'a>>) -> NormalizedProviderError {
    let error = match error.into() {
        Thrown::Value(value) => {
            return NormalizedProviderError {
                status: None,
                body: None,
                message: safe_json_stringify(value),
                message_carries_body: false,
            };
        }
        Thrown::Error(error) => error,
    };

    let sdk_error = error.downcast_ref::<SdkError>();
    let status = sdk_error.and_then(extract_status);
    let body = sdk_error.and_then(extract_body);
    let error_message = error.to_string();
    let message_carries_body = body
        .as_deref()
        .is_none_or(|body| error_message.contains(body));
    let message = if status.is_none() && body.is_none() {
        with_cause_detail(error)
    } else {
        error_message
    };

    NormalizedProviderError {
        status,
        body,
        message,
        message_carries_body,
    }
}

const MAX_CAUSE_DEPTH: usize = 5;

/// Connection-level failures carry no status or body, and SDKs replace the reason with a generic message (`openai`:
/// `"Connection error."`). The real reason sits in the `cause` chain, often two levels deep (undici's
/// `"fetch failed"` wraps `connect ECONNREFUSED ...`). Append the deepest cause so callers that surface only the
/// message keep the reason.
pub fn with_cause_detail(error: &(dyn Error + 'static)) -> String {
    let message = error.to_string();
    let mut deepest: Option<&(dyn Error + 'static)> = None;
    let mut current = error.source();
    let mut depth = 0;
    while depth < MAX_CAUSE_DEPTH {
        let Some(cause) = current else { break };
        deepest = Some(cause);
        current = cause.source();
        depth += 1;
    }
    let Some(deepest) = deepest else {
        return message;
    };
    let sdk_cause = deepest.downcast_ref::<SdkError>();
    let deepest_message = deepest.to_string();
    let detail = if deepest_message.is_empty() {
        sdk_cause.map_or("Error", SdkError::name).to_owned()
    } else {
        deepest_message
    };
    let mut detail = pi_js::trim(&detail).to_owned();
    if let Some(code) = sdk_cause.and_then(|cause| cause.code.as_ref()) {
        let code = match code {
            DiagnosticErrorCode::String(code) => code.clone(),
            DiagnosticErrorCode::Number(code) => pi_js::number_to_string(*code),
        };
        if !detail.contains(&code) {
            detail = if detail.is_empty() {
                code
            } else {
                format!("{detail} ({code})")
            };
        }
    }
    if detail.is_empty() || message.contains(&detail) {
        return message;
    }
    if message.is_empty() {
        detail
    } else {
        format!("{message}: {detail}")
    }
}

/// Probe the HTTP status, first numeric hit wins, in SDK-field order: `statusCode` (Mistral) → `status` (`openai`,
/// `@google/genai`) → `$metadata.httpStatusCode` (Bedrock) → `$response.statusCode` (Bedrock).
fn extract_status(error: &SdkError) -> Option<f64> {
    error
        .status_code
        .or(error.status)
        .or_else(|| error.metadata.as_ref()?.http_status_code)
        .or_else(|| error.response.as_ref()?.status_code)
}

/// Probe the raw body reason, first usable hit wins, in SDK-field order: `body` string (Mistral) → `error` parsed
/// JSON body object (`openai` SDK's `this.error`) → `$response.body` (Bedrock). Empty objects and unread response
/// streams are treated as no body so they do not surface as `"{}"` or serialized stream internals. The chosen body
/// is truncated to the cap.
fn extract_body(error: &SdkError) -> Option<String> {
    let body_text = pick_body_text(error)?;
    let trimmed = pi_js::trim(&body_text);
    if trimmed.is_empty() {
        return None;
    }
    Some(truncate_error_text(trimmed, MAX_PROVIDER_ERROR_BODY_CHARS))
}

fn pick_body_text(error: &SdkError) -> Option<String> {
    if let Some(SdkErrorValue::Json(Value::String(body))) = &error.body {
        return Some(body.clone());
    }
    if let Some(SdkErrorValue::Json(value)) = &error.error
        && is_plain_non_empty_object(value)
    {
        return Some(safe_json_stringify(value));
    }
    let response_body = error.response.as_ref()?.body.as_ref()?;
    match response_body {
        SdkErrorValue::Json(Value::String(body)) => Some(body.clone()),
        SdkErrorValue::Stream => None,
        SdkErrorValue::Json(value) if is_plain_non_empty_object(value) => {
            Some(safe_json_stringify(value))
        }
        _ => None,
    }
}

/// Only a PLAIN object counts as an HTTP body. SDK error fields can hold class instances instead of parsed bodies
/// ([`SdkErrorValue::Instance`]): AWS SDK v3's `$response.body` is an HTTP stream/response wrapper object, and
/// stringifying one produced garbage like `{"_events":...}` as the "body", which then REPLACED `error.message` in the
/// composed display string. `error.message` is where the SDK puts the real deserialized exception text ("Input is too
/// long...", schema validation details, ...), so the one useful string was discarded for noise. A class instance
/// yields no body, `messageCarriesBody` stays true, and the real message survives. Parsed JSON bodies (plain objects
/// by construction) still pass.
fn is_plain_non_empty_object(value: &Value) -> bool {
    matches!(value, Value::Object(object) if !object.is_empty())
}

/// Compose a display string from a normalized error. When the message already carries the body (Anthropic /
/// `@google/genai` happy path) or no body/status was extracted, the message is returned unchanged. Otherwise the
/// status and body are surfaced, with an optional provider prefix.
///
/// - no prefix: `"<status>: <body>"`
/// - prefix:    `"<prefix> (<status>): <body>"`
pub fn format_provider_error(norm: &NormalizedProviderError, prefix: Option<&str>) -> String {
    let (Some(status), Some(body), false) =
        (norm.status, norm.body.as_ref(), norm.message_carries_body)
    else {
        return match (prefix, norm.status) {
            (Some(prefix), Some(status)) => {
                format!(
                    "{prefix} ({}): {}",
                    pi_js::number_to_string(status),
                    norm.message
                )
            }
            _ => norm.message.clone(),
        };
    };
    let status = pi_js::number_to_string(status);
    match prefix {
        Some(prefix) => format!("{prefix} ({status}): {body}"),
        None => format!("{status}: {body}"),
    }
}

/// `text` cut to `max_chars` UTF-16 code units, with a note of how many were cut.
pub fn truncate_error_text(text: &str, max_chars: usize) -> String {
    let length = pi_js::utf16_len(text);
    if length <= max_chars {
        return text.to_owned();
    }
    format!(
        "{}... [truncated {} chars]",
        owned_slice(text, 0, Some(max_chars as isize)),
        length - max_chars
    )
}

/// `JSON.stringify(value)`. A JSON value always serializes, so upstream's fallback to `String(value)` never applies.
pub fn safe_json_stringify(value: &Value) -> String {
    pi_js::stringify(value)
}

impl SdkError {
    /// Rust only: the error the `openai` SDK throws when `fetch` fails before a response. The SDK's
    /// `APIConnectionError` (`"Connection error."`) wraps undici's `TypeError: fetch failed`, which wraps Node's
    /// system error, such as `connect ECONNREFUSED 127.0.0.1:8080` with the code `ECONNREFUSED`. Rust providers call
    /// HTTP directly and build the same chain from reqwest's error, so [`with_cause_detail`] gives upstream's text.
    ///
    /// The system error comes from the operating system error in reqwest's source chain. A failed connect is
    /// `connect <code> <address>:<port>`, with the URL's host as the address (Node prints the resolved address, which is
    /// the same for an IP host). Any other failure keeps the deepest source's text and has no code.
    pub fn connection_error(error: &reqwest::Error) -> Self {
        Self {
            name: "APIConnectionError".to_owned(),
            cause: Some(Arc::new(Self::fetch_failed(error))),
            ..Self::new("Connection error.")
        }
    }

    /// Rust only: the error undici's `fetch` throws when the request fails before a response,
    /// `TypeError: fetch failed` with the system error as its cause, built from reqwest's error. A body that breaks
    /// off after the response arrived is [`SdkError::terminated`].
    pub fn fetch_failed(error: &reqwest::Error) -> Self {
        let mut deepest: &(dyn Error + 'static) = error;
        let mut io_error = None;
        while let Some(source) = deepest.source() {
            deepest = source;
            if let Some(io) = source.downcast_ref::<std::io::Error>() {
                io_error = Some(io);
            }
        }
        let address = error.url().and_then(|url| {
            let host = match url.host()? {
                url::Host::Domain(domain) => domain.to_owned(),
                url::Host::Ipv4(ip) => ip.to_string(),
                url::Host::Ipv6(ip) => ip.to_string(),
            };
            Some(format!("{host}:{}", url.port_or_known_default()?))
        });
        let code = io_error.and_then(|io| node_connect_error_code(io.kind()));
        let system_error = match (code, address) {
            (Some(code), Some(address)) if error.is_connect() => Self {
                code: Some(DiagnosticErrorCode::String(code.to_owned())),
                ..Self::new(format!("connect {code} {address}"))
            },
            _ => Self::new(deepest.to_string()),
        };
        Self {
            name: "TypeError".to_owned(),
            cause: Some(Arc::new(system_error)),
            ..Self::new("fetch failed")
        }
    }
}

impl SdkError {
    /// Rust only: the error undici throws when the body of a response breaks off while it is read (`response.text()`,
    /// `reader.read()`), `TypeError: terminated` with the socket error as its cause, built from reqwest's error.
    ///
    /// The peer closing the connection early (hyper's unexpected end of file) is undici's `SocketError`,
    /// `other side closed` with the code `UND_ERR_SOCKET`. A reset is Node's system error `read ECONNRESET` with the
    /// code `ECONNRESET`. Any other failure keeps the deepest source's text and has no code.
    pub fn terminated(error: &reqwest::Error) -> Self {
        let mut deepest: &(dyn Error + 'static) = error;
        let mut io_error = None;
        while let Some(source) = deepest.source() {
            deepest = source;
            if let Some(io) = source.downcast_ref::<std::io::Error>() {
                io_error = Some(io);
            }
        }
        let socket_error = match io_error.map(std::io::Error::kind) {
            Some(std::io::ErrorKind::UnexpectedEof) => Self {
                name: "SocketError".to_owned(),
                code: Some(DiagnosticErrorCode::String("UND_ERR_SOCKET".to_owned())),
                ..Self::new("other side closed")
            },
            Some(std::io::ErrorKind::ConnectionReset) => Self {
                code: Some(DiagnosticErrorCode::String("ECONNRESET".to_owned())),
                ..Self::new("read ECONNRESET")
            },
            _ => Self::new(deepest.to_string()),
        };
        Self {
            name: "TypeError".to_owned(),
            cause: Some(Arc::new(socket_error)),
            ..Self::new("terminated")
        }
    }
}

/// Rust only: undici's `response.statusText`. hyper keeps an HTTP/1 reason phrase only when it differs from the
/// status code's canonical one, so a response without one has the canonical reason. HTTP/2 has no reason phrase, and
/// a response a custom `fetch` builds (`new Response(body, { status })`, which reqwest gives the URL
/// `http://no.url.provided.local/`) has `""` unless it carries a [`hyper::ext::ReasonPhrase`].
pub fn response_status_text(response: &reqwest::Response) -> String {
    if let Some(reason) = response.extensions().get::<hyper::ext::ReasonPhrase>() {
        return String::from_utf8_lossy(reason.as_bytes()).into_owned();
    }
    let built_in_code = response.url().host_str() == Some("no.url.provided.local");
    if built_in_code || response.version() >= http::Version::HTTP_2 {
        return String::new();
    }
    response
        .status()
        .canonical_reason()
        .unwrap_or_default()
        .to_owned()
}

/// Node's `error.code` for an operating system error of a failed connect.
fn node_connect_error_code(kind: std::io::ErrorKind) -> Option<&'static str> {
    use std::io::ErrorKind;
    Some(match kind {
        ErrorKind::ConnectionRefused => "ECONNREFUSED",
        ErrorKind::ConnectionReset => "ECONNRESET",
        ErrorKind::TimedOut => "ETIMEDOUT",
        ErrorKind::HostUnreachable => "EHOSTUNREACH",
        ErrorKind::NetworkUnreachable => "ENETUNREACH",
        ErrorKind::AddrNotAvailable => "EADDRNOTAVAIL",
        _ => return None,
    })
}

/// Test only: a server that reads one whole request, writes `response` as raw bytes and closes the connection, so a response
/// with a longer `content-length` than its body breaks off. Returns the base URL.
#[cfg(test)]
pub(crate) fn raw_http_server(response: &'static str) -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut buffer = [0u8; 8192];
        // The whole request is read before the close: unread bytes would make the close a reset.
        loop {
            let read = socket.read(&mut buffer).unwrap();
            if read == 0 {
                return;
            }
            request.extend_from_slice(&buffer[..read]);
            let text = String::from_utf8_lossy(&request);
            let Some(head_end) = text.find("\r\n\r\n") else {
                continue;
            };
            let length = text[..head_end]
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if request.len() >= head_end + 4 + length {
                break;
            }
        }
        socket.write_all(response.as_bytes()).unwrap();
        socket.flush().unwrap();
    });
    format!("http://{address}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_status_and_body() {
        let mut error = SdkError::new("failed");
        error.status_code = Some(500.0);
        error.body = Some(SdkErrorValue::Json(Value::String(" boom ".into())));
        let norm = normalize_provider_error(&error);
        assert_eq!(format_provider_error(&norm, None), "500: boom");
    }

    #[test]
    fn trims_as_javascript_does() {
        let mut error = SdkError::new("failed");
        error.status_code = Some(500.0);
        error.body = Some(SdkErrorValue::Json(Value::String(
            "\u{feff}boom\u{85}".into(),
        )));
        let norm = normalize_provider_error(&error);
        assert_eq!(norm.body.as_deref(), Some("boom\u{85}"));

        error.body = Some(SdkErrorValue::Json(Value::String(
            "\u{feff} \u{3000}".into(),
        )));
        assert_eq!(normalize_provider_error(&error).body, None);

        let cause = SdkError::new("\u{feff}other side closed\u{85}");
        let error = SdkError {
            cause: Some(Arc::new(cause)),
            ..SdkError::new("Connection error.")
        };
        assert_eq!(
            with_cause_detail(&error),
            "Connection error.: other side closed\u{85}"
        );
    }

    async fn status_text_of(response: &'static str) -> String {
        let response = reqwest::get(raw_http_server(response)).await.unwrap();
        response_status_text(&response)
    }

    #[tokio::test]
    async fn status_text_is_the_reason_phrase_undici_reads() {
        assert_eq!(
            status_text_of("HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n").await,
            "Bad Request"
        );
        assert_eq!(
            status_text_of("HTTP/1.1 400 Nope\r\ncontent-length: 0\r\n\r\n").await,
            "Nope"
        );
        assert_eq!(
            status_text_of("HTTP/1.1 400 \r\ncontent-length: 0\r\n\r\n").await,
            ""
        );
        // `new Response("", { status: 400 })`.
        let built =
            reqwest::Response::from(http::Response::builder().status(400).body("").unwrap());
        assert_eq!(response_status_text(&built), "");
        let mut built = http::Response::builder().status(400).body("").unwrap();
        built
            .extensions_mut()
            .insert(hyper::ext::ReasonPhrase::from_static(b"Custom"));
        assert_eq!(
            response_status_text(&reqwest::Response::from(built)),
            "Custom"
        );
    }
}
