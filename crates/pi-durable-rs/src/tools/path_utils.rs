//! How the file tools turn a model's path into the file they touch: writes take the path as written; reads try it
//! first, then the spellings a model commonly gets wrong (macOS screenshot and accent forms, Unicode spaces typed as
//! plain ones or the reverse).

use std::collections::HashSet;
use std::sync::LazyLock;

use indexmap::IndexSet;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_js::AbortReason;
use regex::Regex;

use crate::env::ExecutionEnv;
use crate::harness::types::JsonMap;

/// A file a tool works on: the spelling that names it (the path as written, or one varied from it) and its place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolPath {
    /// The path as written, or the spelling varied from it that names the file.
    pub spelling: String,
    /// Where the environment places `spelling`.
    pub absolute_path: String,
}

/// `path` placed in the environment exactly as written: what `write` creates or replaces.
pub async fn resolve_write_tool_path(
    env: &dyn ExecutionEnv,
    path: &str,
    context: &Context,
) -> Result<String, AbortReason> {
    env.absolute_path(path, context)
        .await
        .map_err(AbortReason::error)
}

/// The existing file `path` names, for tools that need one (`read`, `edit`): the path as written, then its variants,
/// then the path with its Unicode spaces as plain ones and that path's variants; the first that exists wins. Only the
/// given spelling is varied (a `file://` URL's decoded path), never the working folder or home folder it is placed in;
/// each is placed only once the ones before it named nothing. A name that really holds U+3000 or U+00A0 is found as
/// written; a model that typed a plain space where the name has U+202F, or the reverse, still finds the file. Without a
/// match, or for a path with no other spelling (which is not looked up: opening it reports what is wrong), the path as
/// written.
pub async fn resolve_read_tool_path(
    env: &dyn ExecutionEnv,
    path: &str,
    context: &Context,
) -> Result<ToolPath, AbortReason> {
    let (written, others) = spellings(path);
    let absolute_path = resolve_write_tool_path(env, &written, context).await?;
    let written = ToolPath {
        spelling: written,
        absolute_path,
    };
    if others.is_empty() || exists(env, &written.absolute_path, context).await? {
        return Ok(written);
    }
    let mut tried = HashSet::from([written.absolute_path.clone()]);
    for spelling in others {
        let absolute_path = resolve_write_tool_path(env, &spelling, context).await?;
        if !tried.insert(absolute_path.clone()) {
            continue;
        }
        if exists(env, &absolute_path, context).await? {
            return Ok(ToolPath {
                spelling,
                absolute_path,
            });
        }
    }
    Ok(written)
}

/// The `{ path }` of a file tool's arguments: its `subject`.
pub(crate) fn path_subject(args: &JsonMap) -> JsonMap {
    args.get("path")
        .map(|path| JsonMap::from_iter([("path".to_owned(), path.clone())]))
        .unwrap_or_default()
}

async fn exists(
    env: &dyn ExecutionEnv,
    absolute_path: &str,
    context: &Context,
) -> Result<bool, AbortReason> {
    env.exists(absolute_path, context)
        .await
        .map_err(AbortReason::error)
}

/// `path`'s spellings in the order tried, each once: the path as written, and the others. A `file://` URL's others
/// are its changed forms as URLs, so the environment still places each; a malformed one is an ordinary path, as the
/// environment keeps it.
fn spellings(path: &str) -> (String, IndexSet<String>) {
    let urls = if path.starts_with("file://") {
        url_forms(path)
    } else {
        None
    };
    let mut others: IndexSet<String> = urls.unwrap_or_else(|| forms(path)).into_iter().collect();
    others.shift_remove(path);
    (path.to_owned(), others)
}

/// The changed spellings of file URL `href`: the forms of its decoded path, name by name, each name written back
/// percent-encoded, so its `%`, `\`, `?`, `#`, tab or an encoded `/` stays part of it, and the host and a drive (`C:`)
/// stay as they are. `None` for a malformed URL.
fn url_forms(href: &str) -> Option<Vec<String>> {
    let url = url::Url::parse(href).ok()?;
    let names = url
        .path()
        .split('/')
        .map(|name| decode_uri_component(name).map(|name| forms(&name)))
        .collect::<Option<Vec<_>>>()?;
    let mut changed = Vec::new();
    for form in 1..names[0].len() {
        if names.iter().all(|name| name[form] == name[0]) {
            continue;
        }
        let pathname = names
            .iter()
            .map(|name| encode_uri_component(&name[form]).replace("%3A", ":"))
            .collect::<Vec<_>>()
            .join("/");
        let mut varied = url.clone();
        varied.set_path(&pathname);
        changed.push(varied.into());
    }
    Some(changed)
}

/// The bytes a percent-encoded name keeps as they are: ASCII letters and digits, and `-_.!~*'()`.
const URI_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');

/// `text` with each UTF-8 byte outside [`URI_COMPONENT`] percent-encoded, `/`, `:`, `%`, `\`, `?` and `#` included.
fn encode_uri_component(text: &str) -> String {
    utf8_percent_encode(text, URI_COMPONENT).to_string()
}

/// `text` with its percent escapes decoded, `%2F` to `/` included. `None` for a `%` not followed by two hex digits, or
/// for escapes whose bytes are not UTF-8.
fn decode_uri_component(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let well_formed = bytes.iter().enumerate().all(|(index, byte)| {
        *byte != b'%'
            || bytes
                .get(index + 1..index + 3)
                .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
    });
    if !well_formed {
        return None;
    }
    percent_decode_str(text)
        .decode_utf8()
        .ok()
        .map(|decoded| decoded.into_owned())
}

static UNICODE_SPACES: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("[\u{00A0}\u{2000}-\u{200A}\u{202F}\u{205F}\u{3000}]").unwrap());

/// `path`'s variants, then those of `path` with its Unicode spaces as plain ones: as many for every path, in that
/// order (repeats included), so a file URL's names are varied alike, form by form. Callers drop the repeats.
fn forms(path: &str) -> Vec<String> {
    let mut forms = variants(path);
    forms.extend(variants(&UNICODE_SPACES.replace_all(path, " ")));
    forms
}

const NARROW_NO_BREAK_SPACE: &str = "\u{202F}";

static AM_PM: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i) (AM|PM)\.").unwrap());

/// `path` and the spellings macOS gives names a model types otherwise: a narrow no-break space before AM/PM in
/// screenshot names, decomposed (NFD) accents, and a curly apostrophe (`Capture d’écran`). NFD is only looked up, never
/// written.
fn variants(path: &str) -> Vec<String> {
    let decomposed = nfd(path);
    vec![
        path.to_owned(),
        AM_PM
            .replace_all(path, format!("{NARROW_NO_BREAK_SPACE}$1."))
            .into_owned(),
        decomposed.clone(),
        path.replace('\'', "\u{2019}"),
        decomposed.replace('\'', "\u{2019}"),
    ]
}

fn nfd(text: &str) -> String {
    icu_normalizer::DecomposingNormalizerBorrowed::new_nfd()
        .normalize(text)
        .into_owned()
}

#[cfg(test)]
mod tests {
    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;

    use super::*;
    use crate::tools::env::testing::LocalEnv;

    #[tokio::test]
    async fn write_path_keeps_unicode_spaces() {
        let dir = tempfile::tempdir().unwrap();
        let env = LocalEnv::new("local", dir.path());
        let resolved =
            resolve_write_tool_path(&*env, "sub/a\u{00A0}b\u{202F}c", &BACKGROUND_CONTEXT)
                .await
                .unwrap();
        assert_eq!(
            resolved,
            dir.path().join("sub/a\u{00A0}b\u{202F}c").to_string_lossy()
        );
    }

    #[tokio::test]
    async fn keeps_a_leading_at_of_a_path() {
        let dir = tempfile::tempdir().unwrap();
        let env = LocalEnv::new("local", dir.path());
        let resolved = resolve_write_tool_path(&*env, "@types/global.d.ts", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(
            resolved,
            dir.path().join("@types/global.d.ts").to_string_lossy()
        );
    }

    #[tokio::test]
    async fn read_path_finds_the_macos_screenshot_variant() {
        let dir = tempfile::tempdir().unwrap();
        let name = "Screenshot 2024 at 10.00.00\u{202F}PM.png";
        std::fs::write(dir.path().join(name), "x").unwrap();
        let env = LocalEnv::new("local", dir.path());
        let resolved = resolve_read_tool_path(
            &*env,
            "Screenshot 2024 at 10.00.00 PM.png",
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        assert_eq!(resolved.spelling, name);
        assert_eq!(
            resolved.absolute_path,
            dir.path().join(name).to_string_lossy()
        );
    }

    #[tokio::test]
    async fn read_path_without_a_match_is_the_path_as_written() {
        let dir = tempfile::tempdir().unwrap();
        let env = LocalEnv::new("local", dir.path());
        let missing = resolve_read_tool_path(&*env, "missing's.txt", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(
            missing.absolute_path,
            dir.path().join("missing's.txt").to_string_lossy()
        );
    }

    #[tokio::test]
    async fn read_path_finds_a_curly_apostrophe() {
        let dir = tempfile::tempdir().unwrap();
        let curly = "it\u{2019}s.txt";
        std::fs::write(dir.path().join(curly), "x").unwrap();
        let env = LocalEnv::new("local", dir.path());
        let resolved = resolve_read_tool_path(&*env, "it's.txt", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(
            resolved.absolute_path,
            dir.path().join(curly).to_string_lossy()
        );
    }

    fn decodes(text: &str, expected: Option<&str>) {
        assert_eq!(decode_uri_component(text).as_deref(), expected);
    }

    #[test]
    fn decodes_the_escapes_of_utf_8() {
        decodes("caf%C3%A9", Some("café"));
    }

    #[test]
    fn does_not_decode_a_percent_at_the_end() {
        decodes("100%", None);
    }

    #[test]
    fn does_not_decode_a_percent_without_two_hex_digits() {
        decodes("%zz", None);
    }

    #[test]
    fn does_not_decode_escapes_that_are_not_utf_8() {
        decodes("%FF", None);
    }

    #[test]
    fn encodes_all_but_letters_digits_and_unreserved_marks() {
        assert_eq!(
            encode_uri_component("a b/c:d%e\\f#g?h'i(j)*~!"),
            "a%20b%2Fc%3Ad%25e%5Cf%23g%3Fh'i(j)*~!"
        );
    }
}
