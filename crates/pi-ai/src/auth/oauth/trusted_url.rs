//! Port of packages/ai/src/auth/oauth/trusted-url.ts at upstream 0b251093e.
//!
//! `unknown` is a `serde_json::Value`, the JSON field the flows read. WHATWG URL parsing and `href` come from the
//! `url` crate, which implements the same standard.

use serde_json::Value;
use url::Url;

/// The `http:` or `https:` URL `value` names, normalized, or null. Login flows open server-supplied URLs with the
/// platform URL handler, which would also launch a `file:` URL or a custom protocol handler. Normalizing
/// percent-encodes control characters, so the URL can also be embedded in terminal hyperlinks.
pub fn trusted_http_url(value: Option<&Value>) -> Option<String> {
    let Some(Value::String(value)) = value else {
        return None;
    };
    let url = Url::parse(value).ok()?;
    if url.scheme() == "https" || url.scheme() == "http" {
        Some(url.as_str().to_owned())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn keeps_only_http_urls_normalized() {
        assert_eq!(
            trusted_http_url(Some(&json!("https://Example.com/a b"))).as_deref(),
            Some("https://example.com/a%20b")
        );
        assert_eq!(
            trusted_http_url(Some(&json!("http://localhost:8080"))).as_deref(),
            Some("http://localhost:8080/")
        );
        assert_eq!(trusted_http_url(Some(&json!("file:///etc/passwd"))), None);
        assert_eq!(trusted_http_url(Some(&json!("not a url"))), None);
        assert_eq!(trusted_http_url(Some(&json!(1))), None);
        assert_eq!(trusted_http_url(None), None);
    }
}
