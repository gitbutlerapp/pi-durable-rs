//! Frontmatter: a YAML document between a leading `---` line and the next `---` line.
//!
//! YAML uses the 1.2 core schema: `yes` is a string, `true`, `True` and `TRUE` are booleans, `~` and `null` are null,
//! and a mapping with a duplicate key is an error.

use saphyr::{LoadableYamlNode, ScalarOwned, ScanError, YamlOwned};

use super::text::strip_bom;

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedFrontmatter {
    pub frontmatter: Frontmatter,
    pub body: String,
}

/// The parsed YAML document, null when there is none.
#[derive(Debug, Clone, PartialEq)]
pub struct Frontmatter {
    document: YamlOwned,
}

impl Frontmatter {
    /// The value of `key` when the document is a mapping that has it.
    pub fn get(&self, key: &str) -> Option<&YamlOwned> {
        self.document.as_mapping_get(key)
    }

    pub fn document(&self) -> &YamlOwned {
        &self.document
    }
}

/// The message names the line and column where parsing failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct YamlParseError {
    pub message: String,
}

impl From<ScanError> for YamlParseError {
    fn from(error: ScanError) -> YamlParseError {
        let marker = error.marker();
        YamlParseError {
            message: format!(
                "{} at line {}, column {}",
                error.info(),
                marker.line(),
                marker.col() + 1
            ),
        }
    }
}

fn normalize_newlines(value: &str) -> String {
    value.replace("\r\n", "\n").replace('\r', "\n")
}

struct ExtractedFrontmatter {
    yaml_string: Option<String>,
    body: String,
}

fn extract_frontmatter(content: &str) -> ExtractedFrontmatter {
    let normalized = normalize_newlines(strip_bom(content));

    if !normalized.starts_with("---") {
        return ExtractedFrontmatter {
            yaml_string: None,
            body: normalized,
        };
    }

    let Some(end_index) = normalized[3..].find("\n---").map(|index| index + 3) else {
        return ExtractedFrontmatter {
            yaml_string: None,
            body: normalized,
        };
    };

    // `normalized.slice(4, endIndex)`: past "---" and the one character after it, empty when that is the newline
    // that starts "\n---".
    let yaml_start = normalized[3..]
        .chars()
        .next()
        .map_or(3, |c| 3 + c.len_utf8());
    let yaml_string = normalized
        .get(yaml_start..end_index)
        .unwrap_or("")
        .to_owned();
    ExtractedFrontmatter {
        yaml_string: Some(yaml_string),
        body: pi_durable_rs_js::trim(&normalized[end_index + 4..]).to_owned(),
    }
}

pub fn parse_frontmatter(content: &str) -> Result<ParsedFrontmatter, YamlParseError> {
    let ExtractedFrontmatter { yaml_string, body } = extract_frontmatter(content);
    let document = match yaml_string {
        Some(yaml_string) => parse(&yaml_string)?,
        None => YamlOwned::Value(ScalarOwned::Null),
    };
    Ok(ParsedFrontmatter {
        frontmatter: Frontmatter { document },
        body,
    })
}

pub fn strip_frontmatter(content: &str) -> Result<String, YamlParseError> {
    Ok(parse_frontmatter(content)?.body)
}

/// The one document in `src`, null when it has none.
fn parse(src: &str) -> Result<YamlOwned, YamlParseError> {
    let mut documents = YamlOwned::load_from_str(src)?.into_iter();
    let document = documents
        .next()
        .unwrap_or(YamlOwned::Value(ScalarOwned::Null));
    if documents.next().is_some() {
        return Err(YamlParseError {
            message: "the frontmatter holds more than one YAML document".to_owned(),
        });
    }
    Ok(document)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frontmatter(yaml: &str) -> Frontmatter {
        parse_frontmatter(&format!("---\n{yaml}\n---\nbody"))
            .unwrap()
            .frontmatter
    }

    fn scalar(value: ScalarOwned) -> Option<YamlOwned> {
        Some(YamlOwned::Value(value))
    }

    #[test]
    fn resolves_scalars_with_the_core_schema() {
        let fm = frontmatter(
            "foo: 0x1F\nbar: yes\nbaz: ~\nq: 1e3\nd: 2001-12-14\nn: .inf\no: 0o17\nk: 012\ns: '1'\nt: !!str 2\nf: 1.5\nu: True\nv: TRUE\nw: no\nx: null",
        );
        assert_eq!(fm.get("foo").cloned(), scalar(ScalarOwned::Integer(31)));
        assert_eq!(fm.get("bar").and_then(YamlOwned::as_str), Some("yes"));
        assert_eq!(fm.get("baz").cloned(), scalar(ScalarOwned::Null));
        assert_eq!(
            fm.get("q").and_then(YamlOwned::as_floating_point),
            Some(1000.0)
        );
        assert_eq!(fm.get("d").and_then(YamlOwned::as_str), Some("2001-12-14"));
        assert_eq!(
            fm.get("n").and_then(YamlOwned::as_floating_point),
            Some(f64::INFINITY)
        );
        assert_eq!(fm.get("o").cloned(), scalar(ScalarOwned::Integer(15)));
        assert_eq!(fm.get("k").cloned(), scalar(ScalarOwned::Integer(12)));
        assert_eq!(fm.get("s").and_then(YamlOwned::as_str), Some("1"));
        assert_eq!(fm.get("t").and_then(YamlOwned::as_str), Some("2"));
        assert_eq!(
            fm.get("f").and_then(YamlOwned::as_floating_point),
            Some(1.5)
        );
        assert_eq!(fm.get("u").and_then(YamlOwned::as_bool), Some(true));
        assert_eq!(fm.get("v").and_then(YamlOwned::as_bool), Some(true));
        assert_eq!(fm.get("w").and_then(YamlOwned::as_str), Some("no"));
        assert_eq!(fm.get("x").cloned(), scalar(ScalarOwned::Null));
        assert_eq!(fm.get("missing"), None);
    }

    #[test]
    fn aliases_resolve_to_their_anchor() {
        let fm = frontmatter("a: &x 1\nb: *x");
        assert_eq!(fm.get("b").cloned(), scalar(ScalarOwned::Integer(1)));
    }

    #[test]
    fn a_null_document_has_no_fields() {
        let fm = frontmatter("~");
        assert_eq!(fm.get("description"), None);
    }

    #[test]
    fn a_document_that_is_not_a_mapping_has_no_fields() {
        assert_eq!(frontmatter("just text").get("description"), None);
        assert_eq!(frontmatter("[a, b]").get("description"), None);
        assert_eq!(frontmatter("12").get("description"), None);
    }

    #[test]
    fn values_that_are_not_strings_do_not_read_as_strings() {
        let fm = frontmatter(
            "d: !!timestamp 2001-12-14\nb: !!binary aGk=\ns: !!set {a}\no: !!omap [a: 1]\nn: .nan\ne: true",
        );
        assert_eq!(fm.get("d").and_then(YamlOwned::as_str), None);
        assert_eq!(fm.get("b").and_then(YamlOwned::as_str), None);
        assert_eq!(fm.get("s").and_then(YamlOwned::as_str), None);
        assert_eq!(fm.get("o").and_then(YamlOwned::as_str), None);
        assert_eq!(fm.get("n").and_then(YamlOwned::as_str), None);
        assert_eq!(fm.get("n").and_then(YamlOwned::as_bool), None);
        assert_eq!(fm.get("e").and_then(YamlOwned::as_bool), Some(true));
    }

    #[test]
    fn reads_fields_next_to_a_nested_mapping() {
        let fm = frontmatter(
            "name: my-skill\nmetadata:\n  author: someone\n  tags: [a, b]\n  nested:\n    deep: true\ndescription: Does things",
        );
        assert_eq!(fm.get("name").and_then(YamlOwned::as_str), Some("my-skill"));
        assert_eq!(
            fm.get("description").and_then(YamlOwned::as_str),
            Some("Does things")
        );
        let metadata = fm.get("metadata").unwrap();
        assert_eq!(
            metadata
                .as_mapping_get("author")
                .and_then(YamlOwned::as_str),
            Some("someone")
        );
        assert_eq!(
            metadata
                .as_mapping_get("nested")
                .and_then(|nested| nested.as_mapping_get("deep"))
                .and_then(YamlOwned::as_bool),
            Some(true)
        );
    }

    #[test]
    fn duplicate_keys_are_an_error() {
        assert_eq!(
            parse("name: a\nname: b").unwrap_err().message,
            "duplicated key in mapping at line 2, column 1"
        );
    }

    #[test]
    fn a_colon_in_an_unquoted_value_is_an_error() {
        assert!(parse("description: Use this: when X").is_err());
    }

    #[test]
    fn more_than_one_document_is_an_error() {
        assert!(parse("a: 1\n...\nb: 2").is_err());
    }

    #[test]
    fn alias_expansion_has_a_limit() {
        let mut yaml = String::from("a0: &a0 [x, x, x, x, x, x, x, x, x, x]\n");
        for level in 1..8 {
            let previous = level - 1;
            yaml.push_str(&format!(
                "a{level}: &a{level} [*a{previous}, *a{previous}, *a{previous}, *a{previous}, *a{previous}, *a{previous}, *a{previous}, *a{previous}, *a{previous}, *a{previous}]\n"
            ));
        }
        assert!(parse(&yaml).is_err());
    }
}
