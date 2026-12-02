//! Port of packages/ai/src/utils/node-http-proxy.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The target is a `&str`; upstream also takes a `URL`, which a Rust caller passes as `url.as_str()`. URLs are
//!   `url::Url`, which parses as WHATWG `URL` does.
//! - The thrown errors are [`NodeHttpProxyError`], with upstream's messages.

use url::Url;

use crate::types::ProviderEnv;
use crate::utils::provider_env::get_provider_env_value;

fn default_proxy_port(protocol: &str) -> Option<f64> {
    match protocol {
        "ftp" => Some(21.0),
        "gopher" => Some(70.0),
        "http" => Some(80.0),
        "https" => Some(443.0),
        "ws" => Some(80.0),
        "wss" => Some(443.0),
        _ => None,
    }
}

fn get_proxy_env(key: &str, env: Option<&ProviderEnv>) -> String {
    let lowercase_key = key.to_lowercase();
    let uppercase_key = key.to_uppercase();
    let scoped = |name: &str| {
        env.and_then(|env| env.get(name))
            .filter(|value| !value.is_empty())
            .cloned()
    };
    scoped(&lowercase_key)
        .or_else(|| scoped(&uppercase_key))
        .or_else(|| get_provider_env_value(&lowercase_key, None))
        .or_else(|| get_provider_env_value(&uppercase_key, None))
        .unwrap_or_default()
}

fn parse_proxy_target_url(target_url: &str) -> Option<Url> {
    Url::parse(target_url).ok()
}

fn strip_brackets(host: &str) -> &str {
    if host.starts_with('[') && host.ends_with(']') && host.len() >= 2 {
        &host[1..host.len() - 1]
    } else {
        host
    }
}

/// `Number.parseInt(value, 10)`: the leading decimal digits after JavaScript's white space and a sign, `None` (NaN)
/// when there are none.
fn parse_int(value: &str) -> Option<f64> {
    let value = pi_js::trim_start(value);
    let (sign, digits) = match value.strip_prefix('-') {
        Some(rest) => (-1.0, rest),
        None => (1.0, value.strip_prefix('+').unwrap_or(value)),
    };
    let end = digits
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(digits.len());
    let digits = &digits[..end];
    if digits.is_empty() {
        return None;
    }
    digits.parse::<f64>().ok().map(|n| sign * n)
}

struct NoProxyEntry {
    host: String,
    port: f64,
}

fn parse_no_proxy_entry(entry: &str) -> Option<NoProxyEntry> {
    let trimmed = pi_js::trim(entry).to_lowercase();
    if trimmed.is_empty() {
        return None;
    }

    if trimmed.starts_with('[')
        && let Some(closing_bracket) = trimmed.find(']')
    {
        let host = trimmed[1..closing_bracket].to_owned();
        let rest = &trimmed[closing_bracket + 1..];
        if let Some(port) = rest.strip_prefix(':') {
            return Some(NoProxyEntry {
                host,
                port: parse_int(port).unwrap_or(0.0),
            });
        }
        return Some(NoProxyEntry { host, port: 0.0 });
    }

    if trimmed.matches(':').count() >= 2 {
        return Some(NoProxyEntry {
            host: trimmed,
            port: 0.0,
        });
    }

    if let Some(colon_index) = trimmed.rfind(':')
        && trimmed.find(':') == Some(colon_index)
    {
        let host = &trimmed[..colon_index];
        if let Some(port) = parse_int(&trimmed[colon_index + 1..]) {
            return Some(NoProxyEntry {
                host: host.to_owned(),
                port,
            });
        }
    }

    Some(NoProxyEntry {
        host: trimmed,
        port: 0.0,
    })
}

fn should_proxy_hostname(hostname: &str, port: f64, env: Option<&ProviderEnv>) -> bool {
    let no_proxy = get_proxy_env("no_proxy", env).to_lowercase();
    if no_proxy.is_empty() {
        return true;
    }
    if no_proxy == "*" {
        return false;
    }

    let normalized_target_host = hostname.to_lowercase();
    let normalized_target_host = strip_brackets(&normalized_target_host);

    no_proxy
        .split(|c: char| c == ',' || pi_js::is_js_whitespace(c))
        .all(|entry| {
            let Some(parsed) = parse_no_proxy_entry(entry) else {
                return true;
            };

            if parsed.port != 0.0 && parsed.port != port {
                return true;
            }

            let mut domain = strip_brackets(&parsed.host);
            if let Some(rest) = domain.strip_prefix("*.") {
                domain = rest;
            } else if domain.starts_with('.') || domain.starts_with('*') {
                domain = &domain[1..];
            }

            if domain.is_empty() {
                return true;
            }

            if normalized_target_host == domain {
                return false;
            }

            if normalized_target_host.ends_with(&format!(".{domain}")) {
                return false;
            }

            true
        })
}

fn get_proxy_for_url(target_url: &str, env: Option<&ProviderEnv>) -> String {
    let Some(parsed_url) = parse_proxy_target_url(target_url) else {
        return String::new();
    };
    let Some(host) = parsed_url.host_str().filter(|host| !host.is_empty()) else {
        return String::new();
    };

    let protocol = parsed_url.scheme();
    let hostname = strip_brackets(host);
    let port = parsed_url
        .port()
        .map(f64::from)
        .filter(|port| *port != 0.0)
        .or_else(|| default_proxy_port(protocol))
        .unwrap_or(0.0);
    if !should_proxy_hostname(hostname, port, env) {
        return String::new();
    }

    let mut proxy = get_proxy_env(&format!("{protocol}_proxy"), env);
    if proxy.is_empty() {
        proxy = get_proxy_env("all_proxy", env);
    }
    if !proxy.is_empty() && !proxy.contains("://") {
        proxy = format!("{protocol}://{proxy}");
    }
    proxy
}

pub const UNSUPPORTED_PROXY_PROTOCOL_MESSAGE: &str = "Unsupported proxy protocol. SOCKS and PAC proxy URLs are not supported; use an HTTP or HTTPS proxy URL.";

/// Why a proxy URL from the environment cannot be used.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum NodeHttpProxyError {
    /// `proxy` is the JSON string of the proxy URL; `message` the URL parser's (`Invalid URL`).
    #[error("Invalid proxy URL {proxy}: {message}")]
    InvalidProxyUrl { proxy: String, message: String },
    /// `protocol` with its colon, as `URL.protocol`.
    #[error("{UNSUPPORTED_PROXY_PROTOCOL_MESSAGE} Got {protocol}")]
    UnsupportedProtocol { protocol: String },
}

pub fn resolve_http_proxy_url_for_target(
    target_url: &str,
    env: Option<&ProviderEnv>,
) -> Result<Option<Url>, NodeHttpProxyError> {
    let proxy = get_proxy_for_url(target_url, env);
    if proxy.is_empty() {
        return Ok(None);
    }

    // Node's URL constructor fails with "Invalid URL" whatever the reason.
    let proxy_url = Url::parse(&proxy).map_err(|_| NodeHttpProxyError::InvalidProxyUrl {
        proxy: pi_js::stringify(&serde_json::Value::String(proxy.clone())),
        message: "Invalid URL".to_owned(),
    })?;

    if proxy_url.scheme() != "http" && proxy_url.scheme() != "https" {
        return Err(NodeHttpProxyError::UnsupportedProtocol {
            protocol: format!("{}:", proxy_url.scheme()),
        });
    }

    Ok(Some(proxy_url))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_no_proxy_entries() {
        let entry = parse_no_proxy_entry(" [2001:db8::1]:443 ").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("2001:db8::1", 443.0));
        let entry = parse_no_proxy_entry("::1").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("::1", 0.0));
        let entry = parse_no_proxy_entry("Example.com:8080").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("example.com", 8080.0));
        let entry = parse_no_proxy_entry("example.com:x").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("example.com:x", 0.0));
        assert!(parse_no_proxy_entry("  ").is_none());
    }

    #[test]
    fn trims_entries_and_ports_as_javascript_does() {
        // `trim` and `Number.parseInt` skip U+FEFF and keep U+0085, unlike `str::trim`.
        assert!(parse_no_proxy_entry(" \u{feff} ").is_none());
        let entry = parse_no_proxy_entry("\u{85}").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("\u{85}", 0.0));
        let entry = parse_no_proxy_entry("example.com:\u{feff}8080").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("example.com", 8080.0));
        let entry = parse_no_proxy_entry("example.com:\u{85}8080").unwrap();
        assert_eq!(
            (entry.host.as_str(), entry.port),
            ("example.com:\u{85}8080", 0.0)
        );
        let entry = parse_no_proxy_entry("[::1]:\u{feff}443").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("::1", 443.0));
        let entry = parse_no_proxy_entry("[::1]:\u{85}443").unwrap();
        assert_eq!((entry.host.as_str(), entry.port), ("::1", 0.0));
    }
}
