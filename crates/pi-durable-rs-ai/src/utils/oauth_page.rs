const LOGO_SVG: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 800" aria-hidden="true"><path fill="#F09082" d="M165.29 165.29H517.36V400H400V282.65H165.29Z"/><path fill="#4D9ABF" d="M165.29 282.65H282.65V400H400V517.36H282.65V634.72H165.29Z"/><path fill="#F1BE58" d="M517.36 400H634.72V634.72H517.36Z"/></svg>"##;

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

/// The page's one inline stylesheet (light or dark as the system is), exactly as it appears between `<style>` and
/// `</style>`: a server sending a Content-Security-Policy allows it by this text's hash.
pub const OAUTH_PAGE_STYLE: &str = r#"
    :root {
      --text: #18181b;
      --text-dim: #52525b;
      --page-bg: #fafafa;
      --font-sans: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, "Noto Sans", sans-serif, "Apple Color Emoji", "Segoe UI Emoji", "Segoe UI Symbol", "Noto Color Emoji";
      --font-mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace;
    }
    @media (prefers-color-scheme: dark) {
      :root {
        --text: #fafafa;
        --text-dim: #a1a1aa;
        --page-bg: #09090b;
      }
    }
    * { box-sizing: border-box; }
    html { color-scheme: light dark; }
    body {
      margin: 0;
      min-height: 100vh;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 24px;
      background: var(--page-bg);
      color: var(--text);
      font-family: var(--font-sans);
      text-align: center;
    }
    main {
      width: 100%;
      max-width: 560px;
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
    }
    .logo {
      width: 72px;
      height: 72px;
      display: block;
      margin-bottom: 24px;
    }
    h1 {
      margin: 0 0 10px;
      font-size: 28px;
      line-height: 1.15;
      font-weight: 650;
      color: var(--text);
    }
    p {
      margin: 0;
      line-height: 1.7;
      color: var(--text-dim);
      font-size: 15px;
    }
    .details {
      margin-top: 16px;
      font-family: var(--font-mono);
      font-size: 13px;
      color: var(--text-dim);
      white-space: pre-wrap;
      word-break: break-word;
    }
  "#;

/// The texts of an OAuth landing page; all are escaped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OAuthPageOptions<'a> {
    pub title: &'a str,
    pub heading: &'a str,
    pub message: &'a str,
    /// Shown below the message in a monospace font.
    pub details: Option<&'a str>,
}

/// Renders the OAuth landing page with Pi's logo and the given texts.
pub fn oauth_page_html(options: OAuthPageOptions<'_>) -> String {
    let title = escape_html(options.title);
    let heading = escape_html(options.heading);
    let message = escape_html(options.message);
    // An empty string counts as no details.
    let details = match options.details {
        Some(details) if !details.is_empty() => {
            format!(r#"<div class="details">{}</div>"#, escape_html(details))
        }
        _ => String::new(),
    };

    format!(
        r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="color-scheme" content="light dark" />
  <title>{title}</title>
  <style>{OAUTH_PAGE_STYLE}</style>
</head>
<body>
  <main>
    <div class="logo">{LOGO_SVG}</div>
    <h1>{heading}</h1>
    <p>{message}</p>
    {details}
  </main>
</body>
</html>"#
    )
}

pub fn oauth_success_html(message: &str) -> String {
    oauth_page_html(OAuthPageOptions {
        title: "Authentication successful",
        heading: "Authentication successful",
        message,
        details: None,
    })
}

pub fn oauth_error_html(message: &str, details: Option<&str>) -> String {
    oauth_page_html(OAuthPageOptions {
        title: "Authentication failed",
        heading: "Authentication failed",
        message,
        details,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_and_renders_details() {
        let html = oauth_error_html("bad <code>", Some("a & 'b'"));
        assert!(html.starts_with("<!doctype html>\n<html lang=\"en\">"));
        assert!(html.contains("<title>Authentication failed</title>"));
        assert!(html.contains("<p>bad &lt;code&gt;</p>"));
        assert!(html.contains(r#"<div class="details">a &amp; &#39;b&#39;</div>"#));
        assert!(!oauth_success_html("ok").contains("class=\"details\""));
        assert!(html.ends_with("</html>"));
    }

    #[test]
    fn embeds_the_style_exactly_between_its_style_tags() {
        let html = oauth_success_html("ok");
        assert!(html.contains(&format!("<style>{OAUTH_PAGE_STYLE}</style>")));
    }

    #[test]
    fn follows_the_system_appearance() {
        let html = oauth_success_html("ok");
        assert!(html.contains(r#"<meta name="color-scheme" content="light dark" />"#));
        assert!(OAUTH_PAGE_STYLE.contains("html { color-scheme: light dark; }"));
        assert!(OAUTH_PAGE_STYLE.contains("@media (prefers-color-scheme: dark)"));
    }

    #[test]
    fn renders_custom_texts() {
        let html = oauth_page_html(OAuthPageOptions {
            title: "Signed <in>",
            heading: "Welcome & hi",
            message: "Return to the app.",
            details: Some("code 42"),
        });
        assert!(html.contains("<title>Signed &lt;in&gt;</title>"));
        assert!(html.contains("<h1>Welcome &amp; hi</h1>"));
        assert!(html.contains("<p>Return to the app.</p>"));
        assert!(html.contains(r#"<div class="details">code 42</div>"#));
    }
}
