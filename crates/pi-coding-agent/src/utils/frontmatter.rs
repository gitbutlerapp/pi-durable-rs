//! Port of packages/coding-agent/src/utils/frontmatter.ts at upstream 0b251093e.
//!
//! `parse` from the `yaml` package (2.9.0) is [`pi_yaml::parse`], which gives the same value and throws the same
//! error text.
//!
//! Deviations from upstream:
//! - `parseFrontmatter<T>` casts the parsed YAML to `T` without checking it. Here the frontmatter is the parsed value
//!   as a [`serde_json::Value`], an object unless the YAML holds another value at the top, and callers read its
//!   fields. The callers (skills.ts, prompt-templates.ts) only test a field with `typeof x === "string"` or
//!   `x === true`, so values JSON has no form for become values that pass neither test, as they do in JavaScript:
//!   `.inf`, `-.inf` and `.nan` become null, a `Symbol` (an explicit `!!merge` scalar) becomes null, a `!!timestamp`
//!   `Date`, a `!!set` `Set` and a `!!omap` `Map` become an empty object, and a `!!binary` `Buffer` becomes what
//!   `Buffer.toJSON` gives, `{"type":"Buffer","data":[...]}`. A top-level value that is null or a symbol gives `{}`,
//!   as `parsed ?? {}` gives an object without fields for both.
//! - Object keys keep JavaScript's order: integer-like keys first, ascending, then the rest in insertion order.

use serde_json::{Map, Value};

use super::text::strip_bom;

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedFrontmatter {
    pub frontmatter: Value,
    pub body: String,
}

/// `YAMLParseError` from the `yaml` package: the message ends with the line, column and source excerpt.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct YamlParseError {
    pub message: String,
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
        body: pi_js::trim(&normalized[end_index + 4..]).to_owned(),
    }
}

pub fn parse_frontmatter(content: &str) -> Result<ParsedFrontmatter, YamlParseError> {
    let ExtractedFrontmatter { yaml_string, body } = extract_frontmatter(content);
    let Some(yaml_string) = yaml_string.filter(|yaml_string| !yaml_string.is_empty()) else {
        return Ok(ParsedFrontmatter {
            frontmatter: Value::Object(Map::new()),
            body,
        });
    };
    let parsed = parse(&yaml_string)?;
    Ok(ParsedFrontmatter {
        frontmatter: if parsed.is_null() {
            Value::Object(Map::new())
        } else {
            parsed
        },
        body,
    })
}

pub fn strip_frontmatter(content: &str) -> Result<String, YamlParseError> {
    Ok(parse_frontmatter(content)?.body)
}

/// `parse(yamlString)` as the frontmatter value (see the module docs for the types JSON has no form for).
fn parse(src: &str) -> Result<Value, YamlParseError> {
    let parsed = pi_yaml::parse(src).map_err(|error| YamlParseError {
        message: error.message,
    })?;
    Ok(frontmatter_value(&parsed))
}

fn frontmatter_value(value: &pi_yaml::Value) -> Value {
    use pi_yaml::Value as Yaml;
    match value {
        Yaml::Null | Yaml::Symbol(_) => Value::Null,
        Yaml::Bool(b) => Value::Bool(*b),
        Yaml::Number(n) => number_value(*n),
        Yaml::String(s) => Value::String(s.clone()),
        Yaml::Array(items) => Value::Array(items.iter().map(frontmatter_value).collect()),
        Yaml::Object(map) => Value::Object(
            Yaml::own_keys(map)
                .into_iter()
                .map(|key| (key.clone(), frontmatter_value(&map[key])))
                .collect(),
        ),
        Yaml::Date(_) | Yaml::Set(_) | Yaml::Map(_) => Value::Object(Map::new()),
        Yaml::Buffer(bytes) => serde_json::json!({ "type": "Buffer", "data": bytes }),
    }
}

/// A JavaScript number as a JSON value: an integer when it is one JavaScript holds exactly, null when not finite.
fn number_value(n: f64) -> Value {
    const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
    if n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER {
        // Exact: the value is an integer within 2^53. `-0` becomes `0`, as JSON.stringify writes it.
        #[allow(clippy::cast_possible_truncation)]
        return Value::from(n as i64);
    }
    serde_json::Number::from_f64(n).map_or(Value::Null, Value::Number)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn resolves_scalars_as_the_core_schema() {
        let parsed = parse(
            "foo: 0x1F\nbar: yes\nbaz: ~\nq: 1e3\nd: 2001-12-14\nn: .inf\no: 0o17\nk: 012\ns: '1'\nt: !!str 2\nf: 1.5",
        )
        .unwrap();
        assert_eq!(
            parsed,
            json!({"foo":31,"bar":"yes","baz":null,"q":1000,"d":"2001-12-14","n":null,"o":15,"k":12,"s":"1","t":"2","f":1.5})
        );
        assert_eq!(
            parse("123: x\ntrue: y\nnull: z").unwrap(),
            json!({"123":"x","true":"y","":"z"})
        );
        assert_eq!(parse("a: &x 1\nb: *x").unwrap(), json!({"a":1,"b":1}));
        assert_eq!(parse("").unwrap(), Value::Null);
    }

    #[test]
    fn values_json_has_no_form_for_are_not_strings() {
        assert_eq!(
            parse("d: !!timestamp 2001-12-14\nb: !!binary aGk=\ns: !!set {a}\no: !!omap [a: 1]\nm: !!merge <<\nn: .nan")
                .unwrap(),
            json!({"d":{},"b":{"type":"Buffer","data":[104,105]},"s":{},"o":{},"m":null,"n":null})
        );
        assert_eq!(
            parse("b: 1\n2: x\na: 2\n1: y").unwrap().to_string(),
            r#"{"1":"y","2":"x","b":1,"a":2}"#
        );
    }

    #[test]
    fn errors_have_yaml_s_format() {
        assert_eq!(
            parse("name: a\nname: b").unwrap_err().message,
            "Map keys must be unique at line 2, column 1:\n\nname: a\nname: b\n^\n"
        );
        assert_eq!(
            parse("description: Use this: when X").unwrap_err().message,
            "Nested mappings are not allowed in compact mappings at line 1, column 14:\n\ndescription: Use this: when X\n             ^\n"
        );
    }
}
