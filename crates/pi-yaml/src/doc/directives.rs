//! Port of yaml 2.9.0 dist/doc/directives.js, the parts parsing uses.
//!
//! Not ported: `clone`, `tagString`, `toString`: only stringifying documents uses them.

use indexmap::IndexMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YamlDirective {
    pub explicit: bool,
    pub version: String,
}

impl Default for YamlDirective {
    fn default() -> Self {
        YamlDirective {
            explicit: false,
            version: "1.2".to_owned(),
        }
    }
}

fn default_tags() -> IndexMap<String, String> {
    IndexMap::from([("!!".to_owned(), "tag:yaml.org,2002:".to_owned())])
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directives {
    /// The directives-end/doc-start marker `---`.
    pub doc_start: bool,
    /// The doc-end marker `...`.
    pub doc_end: bool,
    pub yaml: YamlDirective,
    pub tags: IndexMap<String, String>,
    at_next_document: bool,
}

impl Directives {
    pub fn new(yaml: YamlDirective, tags: IndexMap<String, String>) -> Self {
        Directives {
            doc_start: false,
            doc_end: false,
            yaml,
            tags,
            at_next_document: false,
        }
    }

    pub fn with_version(version: &str) -> Self {
        Directives::new(
            YamlDirective {
                explicit: false,
                version: version.to_owned(),
            },
            default_tags(),
        )
    }

    /// During parsing, get a Directives instance for the current document and update the stream state according to
    /// the current version's spec.
    pub fn at_document(&mut self) -> Directives {
        let res = Directives::new(self.yaml.clone(), self.tags.clone());
        match self.yaml.version.as_str() {
            "1.1" => self.at_next_document = true,
            "1.2" => {
                self.at_next_document = false;
                self.yaml = YamlDirective::default();
                self.tags = default_tags();
            }
            _ => {}
        }
        res
    }

    /// `onError(offset, message, warning)` may be called even if the action was successful. Returns `true` on
    /// success.
    pub fn add(&mut self, line: &str, mut on_error: impl FnMut(usize, String, bool)) -> bool {
        if self.at_next_document {
            self.yaml = YamlDirective {
                explicit: false,
                version: "1.1".to_owned(),
            };
            self.tags = default_tags();
            self.at_next_document = false;
        }
        let mut parts: Vec<&str> = pi_js::trim(line)
            .split([' ', '\t'])
            .filter(|part| !part.is_empty())
            .collect();
        if parts.is_empty() {
            parts.push("");
        }
        let name = parts.remove(0);
        match name {
            "%TAG" => {
                if parts.len() != 2 {
                    on_error(
                        0,
                        "%TAG directive should contain exactly two parts".to_owned(),
                        false,
                    );
                    if parts.len() < 2 {
                        return false;
                    }
                }
                self.tags.insert(parts[0].to_owned(), parts[1].to_owned());
                true
            }
            "%YAML" => {
                self.yaml.explicit = true;
                if parts.len() != 1 {
                    on_error(
                        0,
                        "%YAML directive should contain exactly one part".to_owned(),
                        false,
                    );
                    return false;
                }
                let version = parts[0];
                if version == "1.1" || version == "1.2" {
                    self.yaml.version = version.to_owned();
                    true
                } else {
                    let is_valid = is_version(version);
                    on_error(6, format!("Unsupported YAML version {version}"), is_valid);
                    false
                }
            }
            _ => {
                on_error(0, format!("Unknown directive {name}"), true);
                false
            }
        }
    }

    /// Resolves a tag, matching handles to those defined in %TAG directives. Returns the resolved tag, which may
    /// also be the non-specific tag `!` or a `!local` tag, or `None` if unresolvable.
    pub fn tag_name(&self, source: &str, mut on_error: impl FnMut(String)) -> Option<String> {
        if source == "!" {
            return Some("!".to_owned());
        }
        if !source.starts_with('!') {
            on_error(format!("Not a valid tag: {source}"));
            return None;
        }
        if source[1..].starts_with('<') {
            // source.slice(2, -1)
            let chars: Vec<char> = source.chars().collect();
            let verbatim: String = if chars.len() > 3 {
                chars[2..chars.len() - 1].iter().collect()
            } else {
                String::new()
            };
            if verbatim == "!" || verbatim == "!!" {
                on_error(format!(
                    "Verbatim tags aren't resolved, so {source} is invalid."
                ));
                return None;
            }
            if !source.ends_with('>') {
                on_error("Verbatim tags must end with a >".to_owned());
            }
            return Some(verbatim);
        }
        // /^(.*!)([^!]*)$/s
        let split = source.rfind('!').expect("source starts with !") + 1;
        let (handle, suffix) = source.split_at(split);
        if suffix.is_empty() {
            on_error(format!("The {source} tag has no suffix"));
        }
        if let Some(prefix) = self.tags.get(handle).filter(|prefix| !prefix.is_empty()) {
            return match decode_uri_component(suffix) {
                Ok(decoded) => Some(format!("{prefix}{decoded}")),
                Err(error) => {
                    on_error(error);
                    None
                }
            };
        }
        if handle == "!" {
            return Some(source.to_owned());
        }
        on_error(format!("Could not resolve tag: {source}"));
        None
    }
}

/// `/^\d+\.\d+$/`
fn is_version(version: &str) -> bool {
    let Some((a, b)) = version.split_once('.') else {
        return false;
    };
    !a.is_empty()
        && !b.is_empty()
        && a.bytes().all(|c| c.is_ascii_digit())
        && b.bytes().all(|c| c.is_ascii_digit())
}

/// JavaScript's `decodeURIComponent`; the error is `String(error)` of the `URIError` it throws.
fn decode_uri_component(s: &str) -> Result<String, String> {
    const MALFORMED: &str = "URIError: URI malformed";
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        let hex = |j: usize| -> Result<u8, String> {
            let h = bytes.get(j..j + 2).ok_or(MALFORMED)?;
            let h = std::str::from_utf8(h).map_err(|_| MALFORMED)?;
            u8::from_str_radix(h, 16).map_err(|_| MALFORMED.to_owned())
        };
        let first = hex(i + 1)?;
        i += 3;
        let n = if first < 0x80 {
            out.push(first);
            continue;
        } else if first & 0xE0 == 0xC0 {
            2
        } else if first & 0xF0 == 0xE0 {
            3
        } else if first & 0xF8 == 0xF0 {
            4
        } else {
            return Err(MALFORMED.to_owned());
        };
        let mut seq = vec![first];
        for _ in 1..n {
            if bytes.get(i) != Some(&b'%') {
                return Err(MALFORMED.to_owned());
            }
            let b = hex(i + 1)?;
            if b & 0xC0 != 0x80 {
                return Err(MALFORMED.to_owned());
            }
            seq.push(b);
            i += 3;
        }
        let decoded = std::str::from_utf8(&seq).map_err(|_| MALFORMED.to_owned())?;
        out.extend_from_slice(decoded.as_bytes());
    }
    String::from_utf8(out).map_err(|_| MALFORMED.to_owned())
}
