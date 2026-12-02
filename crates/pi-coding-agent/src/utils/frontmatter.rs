//! Port of packages/coding-agent/src/utils/frontmatter.ts at upstream 0b251093e.
//!
//! `parse` from the `yaml` package (2.9.0) is [`pi_yaml::parse`], which gives the same value and throws the same
//! error text.
//!
//! Deviations from upstream:
//! - `parseFrontmatter<T>` casts the parsed YAML to `T` without checking it, and callers read fields of whatever
//!   value it is. Here the frontmatter is a [`Frontmatter`]: the value `YAML.parse` returned, or `{}` where that is
//!   null (`parsed ?? {}`), with its heap. Callers read fields with [`Frontmatter::get`], which reads them as
//!   JavaScript does: an own property of an object, and `Symbol.prototype.description` of a symbol, so a
//!   frontmatter of only `!!merge <<` (the symbol `Symbol(<<)`) has the description "<<". The value is never
//!   converted as a whole: every alias of an anchor is one object (pi-yaml value.rs), and reading a field costs
//!   one lookup whatever the document holds.
//! - Object keys keep JavaScript's order: integer-like keys first, ascending, then the rest in insertion order.

use pi_yaml::{Object, Parsed, Property, Value};

use super::text::strip_bom;

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedFrontmatter {
    pub frontmatter: Frontmatter,
    pub body: String,
}

/// The frontmatter: `parse(yamlString) ?? {}`.
#[derive(Debug, Clone, PartialEq)]
pub struct Frontmatter {
    parsed: Parsed,
}

impl Frontmatter {
    /// `{}`.
    fn empty() -> Self {
        let mut heap = pi_yaml::Heap::default();
        let object = heap.alloc(Object::Plain(Default::default()));
        Frontmatter {
            parsed: Parsed {
                heap,
                value: Value::Object(object),
            },
        }
    }

    /// `frontmatter[key]`: an own property of an object, the description of a symbol, undefined for everything
    /// else (see [`Parsed::get`]).
    pub fn get(&self, key: &str) -> Property<'_> {
        self.parsed.get(key)
    }

    /// The value and the heap it refers to.
    pub fn parsed(&self) -> &Parsed {
        &self.parsed
    }
}

/// `expect(frontmatter).toEqual(expected)`.
impl PartialEq<serde_json::Value> for Frontmatter {
    fn eq(&self, expected: &serde_json::Value) -> bool {
        self.parsed.equals_json(expected)
    }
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
            frontmatter: Frontmatter::empty(),
            body,
        });
    };
    let parsed = parse(&yaml_string)?;
    Ok(ParsedFrontmatter {
        frontmatter: if parsed.value == Value::Null {
            Frontmatter::empty()
        } else {
            Frontmatter { parsed }
        },
        body,
    })
}

pub fn strip_frontmatter(content: &str) -> Result<String, YamlParseError> {
    Ok(parse_frontmatter(content)?.body)
}

/// `parse(yamlString)` from the `yaml` package.
fn parse(src: &str) -> Result<Parsed, YamlParseError> {
    pi_yaml::parse(src).map_err(|error| YamlParseError {
        message: error.message,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn frontmatter(yaml: &str) -> Frontmatter {
        parse_frontmatter(&format!("---\n{yaml}\n---\nbody"))
            .unwrap()
            .frontmatter
    }

    #[test]
    fn resolves_scalars_as_the_core_schema() {
        let fm = frontmatter(
            "foo: 0x1F\nbar: yes\nbaz: ~\nq: 1e3\nd: 2001-12-14\nn: .inf\no: 0o17\nk: 012\ns: '1'\nt: !!str 2\nf: 1.5",
        );
        assert!(
            frontmatter(
                "foo: 0x1F\nbar: yes\nbaz: ~\nq: 1e3\no: 0o17\nk: 012\ns: '1'\nt: !!str 2\nf: 1.5"
            ) == json!({"foo":31,"bar":"yes","baz":null,"q":1000,"o":15,"k":12,"s":"1","t":"2","f":1.5})
        );
        assert_eq!(fm.get("bar"), "yes");
        assert_eq!(fm.get("d"), "2001-12-14");
        assert_eq!(fm.get("t"), "2");
        assert_eq!(fm.get("foo"), Property::Value(&Value::Number(31.0)));
        assert_eq!(fm.get("n"), Property::Value(&Value::Number(f64::INFINITY)));
        assert_eq!(fm.get("missing"), Property::Undefined);
        assert!(frontmatter("123: x\ntrue: y\nnull: z") == json!({"123":"x","true":"y","":"z"}));
        assert!(frontmatter("a: &x 1\nb: *x") == json!({"a":1,"b":1}));
        assert!(frontmatter("~") == json!({}));
    }

    #[test]
    fn values_that_are_not_strings_do_not_read_as_strings() {
        let fm = frontmatter(
            "d: !!timestamp 2001-12-14\nb: !!binary aGk=\ns: !!set {a}\no: !!omap [a: 1]\nm: !!merge <<\nn: .nan\ne: true",
        );
        for key in ["d", "b", "s", "o", "m", "n"] {
            assert_eq!(fm.get(key).as_str(), None, "{key}");
            assert!(!fm.get(key).is_true(), "{key}");
        }
        assert!(fm.get("e").is_true());
    }

    /// `parsed ?? {}` keeps a symbol, and `Symbol.prototype.description` is "<<".
    #[test]
    fn a_top_level_symbol_has_the_description_of_the_symbol() {
        let fm = frontmatter("!!merge <<");
        assert_eq!(fm.get("description"), "<<");
        assert_eq!(fm.get("name"), Property::Undefined);
        assert_eq!(fm.get("disable-model-invocation"), Property::Undefined);
        // Other values at the top have no such fields.
        for yaml in [
            "just text",
            "[a, b]",
            "12",
            "!!set {a}",
            "!!timestamp 2001-12-14",
        ] {
            assert_eq!(
                frontmatter(yaml).get("description"),
                Property::Undefined,
                "{yaml}"
            );
        }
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

    /// The fields both callers read, checked against upstream through the oracle: skills.ts through
    /// `loadSkillsFromDir` and prompt-templates.ts through `loadPromptTemplates`, each on one file.
    mod oracle {
        use pi_oracle::{Oracle, OracleError};
        use serde_json::{Value as Json, json};

        use super::super::parse_frontmatter;
        use crate::core::skills::{LoadSkillsFromDirOptions, load_skills_from_dir};

        const CASES: &[&str] = &[
            "!!merge <<",
            "description: plain\nname: my-skill",
            "description: \"\"\nname: x",
            "description: 12",
            "description: !!timestamp 2001-12-14",
            "description: !!merge <<",
            "description: [a]\nargument-hint: <file>",
            "argument-hint: 3",
            "disable-model-invocation: true\ndescription: d",
            "disable-model-invocation: \"true\"\ndescription: d",
            "a: &a {x: 1}\ndescription: *a",
            "d: &d hello\ndescription: *d\nargument-hint: *d",
            "just text",
            "[description]",
            "~",
            "&a [*a]",
            "&a {description: x, self: *a}",
            "&a {!!merge <<: *a}",
            "description: \"foo\" bar",
        ];

        fn upstream(module: &str, export: &str, options: Json) -> Json {
            match Oracle::shared().call(module, export, &[options]) {
                Ok(value) => value,
                Err(OracleError::Thrown(error)) => panic!("upstream threw {}", error.message),
                Err(other) => panic!("oracle failed: {other}"),
            }
        }

        #[test]
        fn skills_read_the_frontmatter_as_upstream() {
            for case in CASES {
                let dir = tempfile::tempdir().unwrap();
                let skill_dir = dir.path().join("my-skill");
                std::fs::create_dir(&skill_dir).unwrap();
                std::fs::write(
                    skill_dir.join("SKILL.md"),
                    format!("---\n{case}\n---\nBody line"),
                )
                .unwrap();
                let dir = dir.path().to_str().unwrap().to_owned();
                let expected = upstream(
                    "packages/coding-agent/src/core/skills.ts",
                    "loadSkillsFromDir",
                    json!({ "dir": dir, "source": "user" }),
                );
                let result = load_skills_from_dir(&LoadSkillsFromDirOptions {
                    dir,
                    source: "user".to_owned(),
                });
                let skills: Vec<Json> = result
                    .skills
                    .iter()
                    .map(|skill| {
                        json!({
                            "name": skill.name,
                            "description": skill.description,
                            "disableModelInvocation": skill.disable_model_invocation,
                        })
                    })
                    .collect();
                let expected_skills: Vec<Json> = expected["skills"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|skill| {
                        json!({
                            "name": skill["name"],
                            "description": skill["description"],
                            "disableModelInvocation": skill["disableModelInvocation"],
                        })
                    })
                    .collect();
                assert_eq!(skills, expected_skills, "{case}");
                let messages: Vec<&str> = result
                    .diagnostics
                    .iter()
                    .map(|diagnostic| diagnostic.message.as_str())
                    .collect();
                let expected_messages: Vec<&str> = expected["diagnostics"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|diagnostic| diagnostic["message"].as_str().unwrap())
                    .collect();
                assert_eq!(messages, expected_messages, "{case}");
            }
        }

        /// prompt-templates.ts is not ported; this reads the fields as its `loadTemplateFromFile` does: the
        /// description if it is a non-empty string, else the first non-empty body line, and the argument hint if it
        /// is a non-empty string.
        #[test]
        fn prompt_templates_read_the_frontmatter_as_upstream() {
            for case in CASES {
                let dir = tempfile::tempdir().unwrap();
                let file = dir.path().join("template.md");
                let content = format!("---\n{case}\n---\nBody line");
                std::fs::write(&file, &content).unwrap();
                let expected = upstream(
                    "packages/coding-agent/src/core/prompt-templates.ts",
                    "loadPromptTemplates",
                    json!({
                        "cwd": dir.path(),
                        "agentDir": dir.path().join("agent"),
                        "promptPaths": [file],
                        "includeDefaults": false,
                    }),
                );
                let actual = match parse_frontmatter(&content) {
                    Ok(parsed) => {
                        let description = parsed
                            .frontmatter
                            .get("description")
                            .as_str()
                            .filter(|description| !description.is_empty())
                            .unwrap_or("Body line");
                        let mut template = json!({ "description": description });
                        if let Some(hint) = parsed
                            .frontmatter
                            .get("argument-hint")
                            .as_str()
                            .filter(|hint| !hint.is_empty())
                        {
                            template["argumentHint"] = json!(hint);
                        }
                        json!([template])
                    }
                    Err(_) => json!([]),
                };
                let expected_templates: Vec<Json> = expected["templates"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|template| {
                        let mut out = json!({ "description": template["description"] });
                        if let Some(hint) = template.get("argumentHint") {
                            out["argumentHint"] = hint.clone();
                        }
                        out
                    })
                    .collect();
                assert_eq!(actual, Json::Array(expected_templates), "{case}");
            }
        }
    }
}
