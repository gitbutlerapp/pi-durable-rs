//! Port of packages/mcp/src/oauth/discovery.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `fetch` is `McpFetch`, which takes no signal: `fetch_with_signal` races each request and each body read
//!   against the signal, and an aborted one fails with `McpAbortError` ("This operation was aborted"), named
//!   `AbortError` as fetch's. Without `fetch`, requests go through the transport's `default_fetch`.
//! - URL arguments (`string | URL`) are `&str`; `new URL()` failing is a `TypeError` (`McpOAuthError::Fetch`
//!   with "Invalid URL"), which discovery passes on as upstream does.
//! - `field` matches the regular expression by hand, since the crate has no regex engine.
//! - `fetch_with_signal`, `response_text`, `response_json`, `parse_url` and `origin` are not in discovery.ts;
//!   flow.rs uses them too.

use std::sync::Arc;

use pi_js::AbortSignal;
use url::Url;

use crate::auth_provider::McpFetch;
use crate::oauth::errors::{McpOAuthError, OAuthIssuerMismatchError};
use crate::oauth::types::{
    AuthorizationServerMetadata, OAuthChallenge, OAuthProtectedResourceMetadata, OAuthServerInfo,
    parse_authorization_server_metadata, parse_protected_resource_metadata,
};
use crate::protocol::jsonrpc::McpAbortError;
use crate::protocol::types::LATEST_PROTOCOL_VERSION;
use crate::transports::streamable_http::{McpFetchError, default_fetch};

/// `new URL(text)`, failing with the `TypeError` "Invalid URL".
pub(crate) fn parse_url(text: &str) -> Result<Url, McpOAuthError> {
    Url::parse(text).map_err(|_| McpOAuthError::Fetch(McpFetchError::new("Invalid URL", None)))
}

/// `new URL(path, base)`.
pub(crate) fn join_url(path: &str, base: &str) -> Result<Url, McpOAuthError> {
    parse_url(base)?
        .join(path)
        .map_err(|_| McpOAuthError::Fetch(McpFetchError::new("Invalid URL", None)))
}

/// `url.origin`.
pub(crate) fn origin(url: &Url) -> String {
    url.origin().ascii_serialization()
}

fn abort_error() -> McpOAuthError {
    McpOAuthError::Abort(McpAbortError::new(Some(
        "This operation was aborted".to_string(),
    )))
}

/// `fetch(request, { signal })`.
pub(crate) async fn fetch_with_signal(
    fetch: &McpFetch,
    request: reqwest::Request,
    signal: Option<&AbortSignal>,
) -> Result<reqwest::Response, McpOAuthError> {
    let Some(signal) = signal else {
        return fetch(request).await.map_err(McpOAuthError::from_fetch);
    };
    if signal.aborted() {
        return Err(abort_error());
    }
    tokio::select! {
        biased;
        () = signal.wait() => Err(abort_error()),
        response = fetch(request) => response.map_err(McpOAuthError::from_fetch),
    }
}

/// `response.text()`, aborted by the request's signal.
pub(crate) async fn response_text(
    response: reqwest::Response,
    signal: Option<&AbortSignal>,
) -> Result<String, McpOAuthError> {
    let read = async {
        response
            .bytes()
            .await
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .map_err(|error| {
                McpOAuthError::Fetch(McpFetchError::new("terminated", Some(Arc::new(error))))
            })
    };
    match signal {
        None => read.await,
        Some(signal) => tokio::select! {
            biased;
            () = signal.wait() => Err(abort_error()),
            text = read => text,
        },
    }
}

/// `response.json()`, held in a `DropDeep`: the server's JSON nests as deep as `JSON.parse` reads.
///
/// Rust-only: the metadata and client information read from it keep its members as `Value`s, which are copied and
/// stored as JSON text. Upstream's `JSON.stringify` of a member nested deeper than the stack holds throws a
/// RangeError; here a body nested more than `pi_js::MAX_DEPTH` levels deep fails with that error at once.
pub(crate) async fn response_json(
    response: reqwest::Response,
    signal: Option<&AbortSignal>,
) -> Result<pi_js::DropDeep, McpOAuthError> {
    let text = response_text(response, signal).await?;
    let value = pi_js::DropDeep(pi_js::json_parse(&text).map_err(McpOAuthError::Syntax)?);
    pi_js::depth::check_depth(&value).map_err(McpOAuthError::other)?;
    Ok(value)
}

/// Drops the response, which cancels its body.
fn discard(response: reqwest::Response) {
    drop(response);
}

/// 4xx and 502 mean "not here", so discovery tries the next candidate URL.
fn is_discovery_miss(status: u16) -> bool {
    (400..500).contains(&status) || status == 502
}

/// Path suffix for `/.well-known/<kind><path>`; empty for the root path.
fn path_suffix(pathname: &str) -> &str {
    pathname.strip_suffix('/').unwrap_or(pathname)
}

/// `header.match(/(?:^|[,\s])<name>=(?:"([^"]*)"|([^\s,]+))/i)`, the first group or the second.
fn field(header: &str, name: &str) -> Option<String> {
    let mut previous: Option<char> = None;
    for (index, character) in header.char_indices() {
        let starts =
            previous.is_none_or(|previous| previous == ',' || pi_js::is_js_whitespace(previous));
        previous = Some(character);
        if !starts {
            continue;
        }
        let rest = &header[index..];
        let Some(candidate) = rest.get(..name.len()) else {
            continue;
        };
        if !candidate.eq_ignore_ascii_case(name) || !rest[name.len()..].starts_with('=') {
            continue;
        }
        let value = &rest[name.len() + 1..];
        if let Some(quoted) = value.strip_prefix('"')
            && let Some(end) = quoted.find('"')
        {
            // An empty value (`scope=""`) carries no information, so it counts as absent.
            let quoted = &quoted[..end];
            return (!quoted.is_empty()).then(|| quoted.to_string());
        }
        let end = value
            .find(|character: char| character == ',' || pi_js::is_js_whitespace(character))
            .unwrap_or(value.len());
        if end > 0 {
            return Some(value[..end].to_string());
        }
    }
    None
}

pub fn parse_www_authenticate(header: Option<&str>) -> OAuthChallenge {
    let Some(header) = header.filter(|header| !header.is_empty()) else {
        return OAuthChallenge::default();
    };
    let scheme = header
        .trim_start_matches(pi_js::is_js_whitespace)
        .split(pi_js::is_js_whitespace)
        .next()
        .map(str::to_lowercase);
    if scheme.as_deref() != Some("bearer") && scheme.as_deref() != Some("dpop") {
        return OAuthChallenge::default();
    }
    let resource_metadata = field(header, "resource_metadata");
    let resource_metadata_url = resource_metadata.and_then(|value| Url::parse(&value).ok());
    OAuthChallenge {
        resource_metadata_url,
        scope: field(header, "scope"),
        error: field(header, "error"),
        error_description: field(header, "error_description"),
    }
}

async fn fetch_metadata(
    url: &Url,
    fetch: &McpFetch,
    protocol_version: &str,
    signal: Option<&AbortSignal>,
) -> Result<reqwest::Response, McpOAuthError> {
    let mut request = reqwest::Request::new(reqwest::Method::GET, url.clone());
    let headers = request.headers_mut();
    headers.insert(
        "Accept",
        reqwest::header::HeaderValue::from_static("application/json"),
    );
    if let Ok(version) = reqwest::header::HeaderValue::from_str(protocol_version) {
        headers.insert("MCP-Protocol-Version", version);
    }
    fetch_with_signal(fetch, request, signal).await
}

#[derive(Clone, Default)]
pub struct DiscoverProtectedResourceMetadataOptions {
    pub resource_metadata_url: Option<Url>,
    pub protocol_version: Option<String>,
    pub fetch: Option<McpFetch>,
    pub signal: Option<AbortSignal>,
}

pub async fn discover_protected_resource_metadata(
    server_url: &str,
    options: DiscoverProtectedResourceMetadataOptions,
) -> Result<OAuthProtectedResourceMetadata, McpOAuthError> {
    let server = parse_url(server_url)?;
    let fetch = options.fetch.clone().unwrap_or_else(default_fetch);
    let version = options
        .protocol_version
        .as_deref()
        .unwrap_or(LATEST_PROTOCOL_VERSION);
    let signal = options.signal.as_ref();
    let first = match &options.resource_metadata_url {
        Some(url) => url.clone(),
        None => join_url(
            &format!(
                "/.well-known/oauth-protected-resource{}",
                path_suffix(server.path())
            ),
            &origin(&server),
        )?,
    };
    let mut response = fetch_metadata(&first, &fetch, version, signal).await?;
    if options.resource_metadata_url.is_none()
        && server.path() != "/"
        && is_discovery_miss(response.status().as_u16())
    {
        discard(response);
        response = fetch_metadata(
            &join_url("/.well-known/oauth-protected-resource", &origin(&server))?,
            &fetch,
            version,
            signal,
        )
        .await?;
    }
    if !response.status().is_success() {
        let status = response.status().as_u16();
        discard(response);
        return Err(McpOAuthError::message(format!(
            "HTTP {status} loading OAuth protected resource metadata"
        )));
    }
    parse_protected_resource_metadata(&*response_json(response, signal).await?)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthorizationServerDiscoveryType {
    Oauth,
    Oidc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizationServerDiscoveryUrl {
    pub url: Url,
    pub r#type: AuthorizationServerDiscoveryType,
}

pub fn build_authorization_server_discovery_urls(
    authorization_server_url: &str,
) -> Result<Vec<AuthorizationServerDiscoveryUrl>, McpOAuthError> {
    let issuer = parse_url(authorization_server_url)?;
    let path = path_suffix(issuer.path());
    let issuer_origin = origin(&issuer);
    let mut urls = vec![
        AuthorizationServerDiscoveryUrl {
            url: join_url(
                &format!("/.well-known/oauth-authorization-server{path}"),
                &issuer_origin,
            )?,
            r#type: AuthorizationServerDiscoveryType::Oauth,
        },
        AuthorizationServerDiscoveryUrl {
            url: join_url(
                &format!("/.well-known/openid-configuration{path}"),
                &issuer_origin,
            )?,
            r#type: AuthorizationServerDiscoveryType::Oidc,
        },
    ];
    if !path.is_empty() {
        urls.push(AuthorizationServerDiscoveryUrl {
            url: join_url(
                &format!("{path}/.well-known/openid-configuration"),
                &issuer_origin,
            )?,
            r#type: AuthorizationServerDiscoveryType::Oidc,
        });
    }
    Ok(urls)
}

#[derive(Clone, Default)]
pub struct DiscoverAuthorizationServerMetadataOptions {
    pub fetch: Option<McpFetch>,
    pub protocol_version: Option<String>,
    pub skip_issuer_validation: bool,
    pub signal: Option<AbortSignal>,
}

pub async fn discover_authorization_server_metadata(
    authorization_server_url: &str,
    options: DiscoverAuthorizationServerMetadataOptions,
) -> Result<Option<AuthorizationServerMetadata>, McpOAuthError> {
    let fetch = options.fetch.clone().unwrap_or_else(default_fetch);
    let signal = options.signal.as_ref();
    for AuthorizationServerDiscoveryUrl { url, .. } in
        build_authorization_server_discovery_urls(authorization_server_url)?
    {
        let response = fetch_metadata(
            &url,
            &fetch,
            options
                .protocol_version
                .as_deref()
                .unwrap_or(LATEST_PROTOCOL_VERSION),
            signal,
        )
        .await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            discard(response);
            if is_discovery_miss(status) {
                continue;
            }
            return Err(McpOAuthError::message(format!(
                "HTTP {status} loading authorization server metadata from {url}"
            )));
        }
        let metadata =
            parse_authorization_server_metadata(&*response_json(response, signal).await?)?;
        if !options.skip_issuer_validation {
            let expected = authorization_server_url;
            // URL parsing adds a trailing slash to bare origins, so compare without one on either side.
            let trim = |value: &str| value.strip_suffix('/').unwrap_or(value).to_string();
            if trim(&metadata.issuer) != trim(expected) {
                return Err(OAuthIssuerMismatchError::new(
                    Some(expected.to_string()),
                    Some(metadata.issuer),
                )
                .into());
            }
        }
        return Ok(Some(metadata));
    }
    Ok(None)
}

#[derive(Clone, Default)]
pub struct DiscoverOAuthServerInfoOptions {
    pub resource_metadata_url: Option<Url>,
    /// Metadata document to use instead of discovery. It is trusted as configured, so its issuer is not checked.
    pub authorization_server_metadata_url: Option<Url>,
    pub fetch: Option<McpFetch>,
    pub skip_issuer_validation: bool,
    pub signal: Option<AbortSignal>,
}

pub async fn discover_oauth_server_info(
    server_url: &str,
    options: DiscoverOAuthServerInfoOptions,
) -> Result<OAuthServerInfo, McpOAuthError> {
    let resource_metadata = match discover_protected_resource_metadata(
        server_url,
        DiscoverProtectedResourceMetadataOptions {
            resource_metadata_url: options.resource_metadata_url.clone(),
            protocol_version: None,
            fetch: options.fetch.clone(),
            signal: options.signal.clone(),
        },
    )
    .await
    {
        Ok(metadata) => Some(metadata),
        Err(error @ McpOAuthError::Fetch(_)) => return Err(error),
        Err(_) => None,
    };
    if let Some(url) = &options.authorization_server_metadata_url {
        let signal = options.signal.as_ref();
        let response = fetch_metadata(
            url,
            &options.fetch.clone().unwrap_or_else(default_fetch),
            LATEST_PROTOCOL_VERSION,
            signal,
        )
        .await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            discard(response);
            return Err(McpOAuthError::message(format!(
                "HTTP {status} loading authorization server metadata from {url}"
            )));
        }
        let metadata =
            parse_authorization_server_metadata(&*response_json(response, signal).await?)?;
        return Ok(OAuthServerInfo {
            authorization_server_url: metadata.issuer.clone(),
            authorization_server_metadata: Some(metadata),
            resource_metadata,
        });
    }
    let authorization_server_url = match resource_metadata
        .as_ref()
        .and_then(|metadata| metadata.authorization_servers.as_ref())
        .and_then(|servers| servers.first())
    {
        Some(url) => url.clone(),
        None => join_url("/", server_url)?.to_string(),
    };
    Ok(OAuthServerInfo {
        authorization_server_metadata: discover_authorization_server_metadata(
            &authorization_server_url,
            DiscoverAuthorizationServerMetadataOptions {
                fetch: options.fetch.clone(),
                protocol_version: None,
                skip_issuer_validation: options.skip_issuer_validation,
                signal: options.signal.clone(),
            },
        )
        .await?,
        authorization_server_url,
        resource_metadata,
    })
}

pub fn resource_url_from_server_url(value: &str) -> Result<Url, McpOAuthError> {
    let mut url = parse_url(value)?;
    url.set_fragment(None);
    Ok(url)
}

pub fn select_resource(
    server_url: &str,
    metadata: Option<&OAuthProtectedResourceMetadata>,
) -> Result<Option<String>, McpOAuthError> {
    let Some(metadata) = metadata else {
        return Ok(None);
    };
    let requested = resource_url_from_server_url(server_url)?;
    let configured = parse_url(&metadata.resource)?;
    let mismatch = || {
        McpOAuthError::message(format!(
            "Protected resource {} does not match MCP server {requested}",
            metadata.resource
        ))
    };
    if origin(&requested) != origin(&configured) {
        return Err(mismatch());
    }
    let with_slash = |path: &str| {
        if path.ends_with('/') {
            path.to_string()
        } else {
            format!("{path}/")
        }
    };
    if !with_slash(requested.path()).starts_with(&with_slash(configured.path())) {
        return Err(mismatch());
    }
    Ok(Some(metadata.resource.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_challenge_fields() {
        let challenge = parse_www_authenticate(Some(
            r#"Bearer resource_metadata="https://a.example/x", scope="", error=insufficient_scope"#,
        ));
        assert_eq!(
            challenge.resource_metadata_url.map(|url| url.to_string()),
            Some("https://a.example/x".to_string())
        );
        assert_eq!(challenge.scope, None);
        assert_eq!(challenge.error.as_deref(), Some("insufficient_scope"));
        assert_eq!(
            parse_www_authenticate(Some("Basic realm=x")),
            OAuthChallenge::default()
        );
        assert_eq!(
            field("Bearer xscope=a, scope=b", "scope").as_deref(),
            Some("b")
        );
    }
}
