//! `YAML.parse(src)`: the audit's inputs (.port/audits/ca-skills.md), hand-written cases and generated documents.

use base64::Engine;
use pi_oracle::{JsValue, Oracle, OracleError};
use pi_yaml::{Heap, Object, ObjectId, Value};
use proptest::prelude::*;
use serde_json::{Value as Json, json};

/// What a parse gives, as text: the value in the wire form of oracle/adapters/yaml.mjs, or
/// `THROW <name>: <message>`.
fn rust_result(src: &str) -> String {
    match pi_yaml::parse(src) {
        Ok(parsed) => serde_json::to_string(&normalize_numbers(&to_wire(
            &parsed.heap,
            &parsed.value,
            &mut Vec::new(),
        )))
        .expect("wire form"),
        Err(error) => format!("THROW {}: {}", error.name, error.message),
    }
}

fn upstream_result(src: &str) -> String {
    match Oracle::shared().call("./adapters/yaml.mjs", "parse", &[json!(src)]) {
        Ok(Json::String(text)) => {
            // A lone surrogate, as a `"\ud83d"` escape in a double-quoted scalar leaves, is U+FFFD on both sides.
            let value: Json = serde_json::from_str(&pi_oracle::lone_surrogates_replaced(&text))
                .expect("the adapter writes JSON");
            serde_json::to_string(&normalize_numbers(&value)).expect("wire form")
        }
        Ok(other) => panic!("the adapter returned {other}"),
        Err(OracleError::Thrown(error)) => format!("THROW {}: {}", error.name, error.message),
        Err(other) => panic!("oracle failed: {other}"),
    }
}

/// Every number as `pi_oracle::number` writes it, so integers past 2^53 compare as JavaScript reads them.
fn normalize_numbers(value: &Json) -> Json {
    match value {
        Json::Number(n) => pi_oracle::number(n.as_f64().unwrap_or(f64::NAN)),
        Json::Array(items) => Json::Array(items.iter().map(normalize_numbers).collect()),
        Json::Object(map) => Json::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), normalize_numbers(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// A value in the adapter's wire form: the runner's codec, with an object already on the path from the root as
/// `{"$oracle": "cycle", "depth": d}`.
fn to_wire(heap: &Heap, value: &Value, path: &mut Vec<ObjectId>) -> Json {
    let id = match value {
        Value::Null => return Json::Null,
        Value::Bool(b) => return Json::Bool(*b),
        Value::Number(n) => return pi_oracle::number(*n),
        Value::String(s) => return Json::String(s.clone()),
        Value::Symbol(description) => {
            return json!({ "$oracle": "symbol", "description": description });
        }
        Value::Object(id) => *id,
    };
    if let Some(depth) = path.iter().position(|on_path| *on_path == id) {
        return json!({ "$oracle": "cycle", "depth": depth });
    }
    path.push(id);
    let wire = match heap.get(id) {
        Object::Array(items) => {
            Json::Array(items.iter().map(|item| to_wire(heap, item, path)).collect())
        }
        Object::Plain(map) => {
            let entries = pi_yaml::value::own_keys(map)
                .into_iter()
                .map(|key| {
                    (
                        key.clone(),
                        JsValue::from_wire(&to_wire(heap, &map[key], path)),
                    )
                })
                .collect();
            JsValue::Object(entries).to_wire()
        }
        Object::Map(entries) => json!({
            "$oracle": "Map",
            "entries": entries.iter().map(|(k, v)| json!([to_wire(heap, k, path), to_wire(heap, v, path)])).collect::<Vec<_>>(),
        }),
        Object::Set(values) => json!({
            "$oracle": "Set",
            "values": values.iter().map(|v| to_wire(heap, v, path)).collect::<Vec<_>>(),
        }),
        // The adapter encodes a Date through its toJSON.
        Object::Date(ms) => match pi_yaml::value::date_to_iso_string(*ms) {
            Some(iso) => Json::String(iso),
            None => Json::Null,
        },
        Object::Buffer(bytes) => json!({
            "$oracle": "Uint8Array",
            "base64": base64::engine::general_purpose::STANDARD.encode(bytes),
        }),
    };
    path.pop();
    wire
}

fn check(src: &str) -> Result<String, String> {
    let rust = rust_result(src);
    let upstream = upstream_result(src);
    if rust == upstream {
        Ok(rust)
    } else {
        Err(format!(
            "input {}\n  rust:     {rust}\n  upstream: {upstream}",
            Json::String(src.to_owned())
        ))
    }
}

fn check_all(inputs: &[String]) -> Vec<String> {
    let mut failures = Vec::new();
    for input in inputs {
        if let Err(failure) = check(input) {
            failures.push(failure);
        }
    }
    failures
}

/// The inputs of the audit's findings.
fn audit_inputs() -> Vec<String> {
    let mut inputs: Vec<String> = [
        // Explicit core tags.
        "a: !!int \"3\"",
        "a: !!bool \"true\"",
        "a: !!null \"\"",
        "a: !!float 3",
        "a: !!int 1.5",
        "a: !custom 3",
        "a: ! 3",
        "a: !<tag:yaml.org,2002:str> 3",
        "a: !e!foo 3",
        "a: !<!> x",
        // Keys that are not strings.
        ".inf: a",
        ".nan: a\n.nan: b",
        "null: a\n.inf: b",
        "? [1,2]\n: a\n? [1,2]\n: b",
        "? - x\n  - \"a b\"\n: v",
        "? {a: \"x:y\"}\n: v",
        // Integers past 2^53.
        "a: 0x2308e724df1c616",
        "a: 0o05012305540705412117352",
        // Aliases.
        "a: *nope",
        // Errors.
        "description: Use this: when X",
        "a: b: c",
        "a: 1\n b: 2",
        "description: \"foo\" bar",
        "description: 'foo' bar",
        "- a\nb: c",
        "- x\n-y",
        "a\nb: c",
        "a: b\n- c",
        "a: |\nx",
        "a:\n  b: 1\n c: 2",
        "a: x\n# c\n  y",
        "a: x #c\n  y",
        "\ta: b",
        "a:\n\t- b",
        "a: @x",
        "@x",
        "a: `x",
        "a: \"\\q\"",
        "a: \"\\x4\"",
        "a: - x",
        "a: -",
        "a: [1, 2]]",
        "a: ]",
        "a: {b: 1}}",
        "a: }",
        "a: |0\n  x",
        "a: |x\n  y",
        "a: &",
        "a: *",
        "a: [x\nb: 1",
        "a: {x: 1\nb: 2",
        "a: 1\n...\nb: 2",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    // 150 aliases of one anchor: past the alias limit of 100.
    let mut many = "a: &a 1\n".to_owned();
    for i in 0..150 {
        many += &format!("k{i}: *a\n");
    }
    inputs.push(many);
    // Billion laughs, ten levels.
    let mut laughs = "a0: &a0 [lol, lol, lol, lol, lol, lol, lol, lol, lol]\n".to_owned();
    for level in 1..10 {
        let prev = level - 1;
        let refs = vec![format!("*a{prev}"); 9].join(", ");
        laughs += &format!("a{level}: &a{level} [{refs}]\n");
    }
    inputs.push(laughs);
    inputs
}

/// The error messages the audit lists; each must come up among the audit inputs.
const AUDIT_ERRORS: &[&str] = &[
    "Nested mappings are not allowed in compact mappings",
    "Unexpected scalar at node end",
    "Implicit keys need to be on a single line",
    "Implicit map keys need to be followed by map values",
    "All mapping items must start at the same column",
    "Tabs are not allowed as indentation",
    "Plain value cannot start with reserved character @",
    "Plain value cannot start with reserved character `",
    "Invalid escape sequence \\q",
    "Invalid escape sequence \\x4\"",
    "Unexpected block-seq-ind on same line with key",
    "Unexpected flow-seq-end token in YAML stream: \"]\"",
    "Unexpected flow-map-end token in YAML stream: \"}\"",
    "Block scalar header includes extra characters: |0",
    "Anchor cannot be an empty string",
    "Alias cannot be an empty string",
    "Could not resolve tag: !e!foo",
    "Verbatim tags aren't resolved, so !<!> is invalid.",
    "Flow sequence in block collection must be sufficiently indented and end with a ]",
    "Flow map in block collection must be sufficiently indented and end with a }",
    "Source contains multiple documents; please use YAML.parseAllDocuments()",
    "Unresolved alias (the anchor must be set before the alias): nope",
    "Excessive alias count indicates a resource exhaustion attack",
];

#[test]
fn audit_inputs_match_upstream() {
    let inputs = audit_inputs();
    let failures = check_all(&inputs);
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures.join("\n")
    );
    let results: Vec<String> = inputs.iter().map(|input| rust_result(input)).collect();
    for error in AUDIT_ERRORS {
        assert!(
            results
                .iter()
                .any(|result| result.starts_with("THROW") && result.contains(error)),
            "no audit input gives the error {error:?}"
        );
    }
}

/// Hand-written cases beyond the audit: every scalar form, collection style and yaml-1.1 tag, cycles, shared
/// objects and `Date` keys.
#[test]
fn hand_written_cases_match_upstream() {
    let inputs: Vec<String> = [
        "",
        "# only a comment",
        "---",
        "--- a",
        "a",
        "~",
        "null",
        "Null",
        "NULL",
        "true",
        "False",
        "TRUE",
        "yes",
        "0",
        "-0",
        "+12",
        "007",
        "0o17",
        "0x1F",
        "0xff",
        "1.5",
        "1.50",
        "-.5",
        "5.",
        "1e3",
        "1.5E-3",
        "+.inf",
        "-.Inf",
        ".NaN",
        "12:30:00",
        "2001-12-14",
        "a: 2001-12-14",
        "a: !!timestamp 2001-12-14",
        "a: !!timestamp 2001-12-14t21:59:43.10-05:00",
        "a: !!timestamp 2001-12-14 21:59:43.10 +5",
        "a: !!timestamp 2001-12-14T21:59:43Z",
        "a: !!timestamp 2001-1-1",
        "a: !!timestamp nope",
        "a: !!binary aGVsbG8=",
        "a: !!binary |\n  R0lGODlhDAAMAIQAAP//9/X\n  17unp5WZmZgAAAOfn515eXv",
        "a: !!set\n  ? x\n  ? y",
        "a: !!set {x, y}",
        "a: !!set {x: 1}",
        "a: !!omap\n  - x: 1\n  - y: 2",
        "a: !!omap [x: 1, x: 2]",
        "a: !!pairs\n  - x: 1\n  - x: 2",
        "a: !!pairs [x]",
        "a: !!seq {x: 1}",
        "a: !!map [x]",
        "a: !!str 3",
        "a: !!str",
        "a: !!merge <<",
        "a: &x {b: 1}\nc:\n  <<: *x\n  d: 2",
        "a: &x {b: 1}\nc:\n  !!merge <<: *x",
        "a: &x 1\nb: *x",
        "a: &x [1, 2]\nb: *x\nc: *x",
        "a: &x\n  b: &y 1\n  c: *y\nd: *x",
        "&a a: &b b\n*a : *b",
        "a: 'single ''quoted'''",
        "a: \"double \\\"quoted\\\" \\t \\u00e9 \\U0001F600 \\x41\"",
        "a: \"line\n  folded\n\n  para\"",
        "a: 'line\n  folded'",
        "a: plain\n  continued\n\n  para",
        "a: |\n  literal\n   more\n\n  end\n",
        "a: |-\n  strip\n\n",
        "a: |+\n  keep\n\n",
        "a: >\n  folded\n  text\n\n   indented\n  back\n",
        "a: >2\n   two\n",
        "a: |\n\n\n",
        "- a\n- b\n- - c\n  - d",
        "- a: 1\n  b: 2\n- c",
        "[a, b, [c, d], {e: f}]",
        "{a: 1, b: [2, 3], c: {d: e}}",
        "{a, b: , : c}",
        "[a: 1, b]",
        "[? a : b]",
        "{a: 1, a: 2}",
        "a: 1\na: 2",
        "? a\n? b\n: c",
        "? |\n  block key\n: v",
        "[1, 2]: a",
        "{a: 1}: b",
        "? !!set {a, b}\n: v",
        "? !!binary aGk=\n: v",
        "? [a, &x b, *x]\n: v",
        "? [\"a\\nb\", 'c', \"\\x01\"]\n: v",
        "? [1.50, 0x1F, 0o7, 1e3, .inf, ~, true]\n: v",
        "? [!!str 1, !foo x, !!int 3]\n: v",
        "? {? [a] : b}\n: v",
        "? []\n: v",
        "? {}\n: v",
        "1: a\n0: b\nx: c\n-1: d",
        "%YAML 1.2\n---\na: 1",
        "%TAG !e! tag:example.com,2000:\n---\na: !e!foo 3",
        "%FOO bar\n---\na",
        "a: 1 # comment\nb: 2",
        "a: \"unterminated",
        "a: 'unterminated",
        "a: [1, 2",
        "a: {b",
        "[a\n, b]",
        "a:\n- b\n- c",
        "\u{feff}a: 1",
        "a: \"\\uD83D\\uDE00\"",
        "a: é\nb: 😀\nc: [😀, d e]",
        "x: 😀😀\ny: \"\\q\"",
        "a:\r\n  b: 1\r\n",
        "a: b\n---\nc: d",
        "---\n...\n",
        "...",
        "a: !!int x",
        "a: !!float x",
        "a: !!bool x",
        "a: !!null x",
        "!!map\na: 1",
        "&anchor\na: 1",
        "- &a\n- *a",
        "a: !!int 0x1F",
        "a: !!float .inf",
        "*a",
        "- *a\n- &a x",
        // Cycles and shared objects.
        "a: &x [*x]",
        "&a [*a]",
        "&a {b: *a, c: [*a, {d: *a}]}",
        "a: &x {b: 1}\nc: [*x, *x]",
        "!!set {&a [1]: , *a : }",
        "!!set {? &d !!timestamp 2001-12-14, ? *d}",
        "!!omap [&k [1]: a, *k : b]",
        "&a !!omap [x: *a]",
        "&a !!set {? *a}",
        // Date keys, written with Date.prototype.toString.
        "? !!timestamp 2001-12-14t21:59:43.10-05:00\n: v",
        "? [!!timestamp 2001-12-14]\n: v",
        "? [!!timestamp 1e9]\n: v",
        // Merges, including maps that merge themselves.
        "a: &a {x: 1}\nb: {!!merge <<: [*a, {y: 2}], z: 3}",
        "&a {!!merge <<: *a}",
        "&a {x: 1, !!merge <<: *a}",
        "a: &a {b: 1, !!merge <<: [*a]}",
        "&a [ {!!merge <<: *a} ]",
        "!!merge <<",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let failures = check_all(&inputs);
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Collections as keys whose items have null values: a `!!set` writes its keys without `: ` (`YAMLSet.toString`
/// with `hasAllNullValues(true)`), a plain map only when its values are missing rather than null scalars. The fuzz
/// found `!!set {a: }: a` (b372a52); these are its neighbours.
#[test]
fn null_valued_collection_keys_match_upstream() {
    let inputs: Vec<String> = [
        "!!set {a: }: a\n",
        "!!set {a: , b: }: a\n",
        "!!set {a, b}: a\n",
        "!!set {? a}: a\n",
        "!!set {}: a\n",
        "? !!set {a: }\n: v",
        "? !!set {a: , b: }\n: v",
        "? !!set {a: ~}\n: v",
        "? !!set {a: null, b: }\n: v",
        "? !!set {a: !!null }\n: v",
        "? !!set {a: 1}\n: v",
        "? !!set {a: , # c\n b: }\n: v",
        "? !!set {a #c\n , b}\n: v",
        "? !!set {[1]: , {b: }: }\n: v",
        "? !!set {[1], {b}}\n: v",
        "? !!set {*x : }\n: v",
        "? &s !!set {a: }\n: v",
        "? [&s !!set {a: }, *s]\n: v",
        "!!set {a: }: a\n!!set {a: }: b\n",
        // Nested sets.
        "? [!!set {a: }]\n: v",
        "? [!!set {a: }, !!set {b, c: }]\n: v",
        "? {x: !!set {a: }}\n: v",
        "? {!!set {a: }: }\n: v",
        "? {!!set {a: }: 1}\n: v",
        "? !!set {? !!set {a: }}\n: v",
        "? !!set {!!set {a: }: }\n: v",
        "? !!set {!!set {!!set {a: }: }: }\n: v",
        "? !!set {[!!set {a: }]: }\n: v",
        // Plain maps, not sets.
        "{a: }: v",
        "{a: , b: }: v",
        "{a, b}: v",
        "{? a}: v",
        "{a: ~}: v",
        "{a: , b: 1}: v",
        "? {a: }\n: v",
        "? [{a: }, {b}]\n: v",
        "? {x: {a: }}\n: v",
        "? {{a: }: }\n: v",
        "? {{a}: }\n: v",
        // Ordered maps and pairs.
        "!!omap [a: ]: v",
        "? !!omap [a: ]\n: v",
        "? !!omap [a: , b: 1]\n: v",
        "? !!omap [a]\n: v",
        "? !!pairs [a: ]\n: v",
        "? !!pairs [a: , a: ]\n: v",
        "? !!omap [!!set {a: }: ]\n: v",
        "? !!set {!!omap [a: ]: }\n: v",
        // `resolvePairs` turns an empty map into a pair whose key is `new Scalar(null)`, without a source, and
        // moves a map's comments to its pair.
        "? !!omap [{}]\n: a\n",
        "? !!pairs [{}, {}]\n: v",
        "? [!!omap [{}], !!set {}]\n: v",
        "? !!omap [{} #c\n]\n: v",
        "? !!omap [{a: 1} #c\n , b: 2]\n: v",
        "? !!pairs [{a} #c\n]\n: v",
        "? !!omap\n  # c\n  - a: 1\n: v",
        "? !!omap\n  - a: 1 # c\n: v",
        "? !!pairs\n  - {a} # c\n  - # d\n    b:\n: v",
        // Block-style sets as keys.
        "? !!set\n  ? a\n  ? b\n: v",
        "? !!set\n  a:\n  b:\n: v",
        "? !!set\n  a: ~\n: v",
        "? !!set\n  ? !!set {a: }\n  ? c\n: v",
        "? !!set\n  ? !!set\n    ? a\n: v",
        "? - !!set\n    ? a\n: v",
        "? !!omap\n  - a:\n  - b: 1\n: v",
        "? !!pairs\n  - a:\n: v",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let failures = check_all(&inputs);
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

// ------------------------------------------------------------------------------------------------------------
// Generated documents
// ------------------------------------------------------------------------------------------------------------

fn scalar() -> impl Strategy<Value = String> {
    let pool: Vec<&'static str> = vec![
        "a",
        "b c",
        "x:y",
        "~",
        "null",
        "true",
        "False",
        "0",
        "-1",
        "+3",
        "007",
        "0o17",
        "0x1F",
        "0x2308e724df1c616",
        "1.5",
        "1.50",
        ".5",
        "5.",
        "1e3",
        "-1E-2",
        ".inf",
        "-.inf",
        ".nan",
        "2001-12-14",
        "12:30",
        "é",
        "😀",
        "\"q\"",
        "\"a\\tb\"",
        "\"\\x41\\u00e9\"",
        "\"\\q\"",
        "'s'",
        "'it''s'",
        "''",
        "\"\"",
        "@x",
        "`x",
        "%x",
        "-",
        "?",
        ":",
        "a #c",
        "a#b",
        "!!int \"3\"",
        "!!str 3",
        "!!float 3",
        "!!bool \"true\"",
        "!!null \"\"",
        "!!timestamp 2001-12-14t21:59:43.10-05:00",
        "!!binary aGVsbG8=",
        "!custom x",
        "! 3",
        "!e!foo 3",
        "!<tag:yaml.org,2002:str> 3",
        "!<!> x",
        "&a 1",
        "&b x",
        "*a",
        "*b",
        "*",
        "&",
        "!!merge <<",
        "<<",
    ];
    prop_oneof![
        8 => proptest::sample::select(pool).prop_map(str::to_owned),
        1 => "[a-z0-9 .:#\"'\\-]{0,6}",
    ]
}

/// A flow node.
fn flow_node() -> impl Strategy<Value = String> {
    scalar().prop_recursive(3, 16, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4)
                .prop_map(|items| format!("[{}]", items.join(", "))),
            proptest::collection::vec((inner.clone(), inner.clone()), 0..4).prop_map(|pairs| {
                let items: Vec<String> = pairs
                    .into_iter()
                    .map(|(k, v)| format!("{k}: {v}"))
                    .collect();
                format!("{{{}}}", items.join(", "))
            }),
            (
                prop_oneof![
                    Just("!!set "),
                    Just("!!omap "),
                    Just("!!pairs "),
                    Just("&a "),
                    Just("")
                ],
                inner
            )
                .prop_map(|(prop, node)| format!("{prop}{node}")),
        ]
    })
}

/// A tagged or anchored collection with items that often have null values, as `!!set {a: , b}` or
/// `!!omap [a: ]`: the class of key `YAMLSet.toString` and `hasAllNullValues` decide. Map keys draw it often so
/// every run covers it.
fn tagged_collection() -> impl Strategy<Value = String> {
    let prop = proptest::sample::select(vec![
        "!!set ",
        "!!set ",
        "!!omap ",
        "!!pairs ",
        "!!map ",
        "!!seq ",
        "&a ",
        "&a !!set ",
        "",
    ]);
    let entry = (
        prop_oneof![3 => scalar(), 1 => flow_node()],
        proptest::sample::select(vec!["{k}: ", "{k}", "? {k}", "{k}: ~", "{k}: x"]),
    )
        .prop_map(|(key, form)| form.replace("{k}", &key));
    let entries = proptest::collection::vec(entry, 0..4);
    (prop, entries, any::<bool>()).prop_map(|(prop, entries, map)| {
        if map {
            format!("{prop}{{{}}}", entries.join(", "))
        } else {
            format!("{prop}[{}]", entries.join(", "))
        }
    })
}

/// A block node at `indent`, as lines.
#[derive(Debug, Clone)]
enum Block {
    Scalar(String),
    Map(Vec<(String, Block)>),
    Seq(Vec<Block>),
    Literal(String, Vec<String>),
}

fn block() -> impl Strategy<Value = Block> {
    let leaf = prop_oneof![
        4 => scalar().prop_map(Block::Scalar),
        2 => flow_node().prop_map(Block::Scalar),
        1 => (
            proptest::sample::select(vec!["|", "|-", "|+", ">", ">-", "|2", "|0", "|x"]),
            proptest::collection::vec("[a-z ]{0,5}", 0..3),
        )
            .prop_map(|(header, lines)| Block::Literal(header.to_owned(), lines)),
    ];
    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(
                (
                    prop_oneof![3 => scalar(), 1 => flow_node(), 1 => tagged_collection()],
                    inner.clone()
                ),
                1..4
            )
            .prop_map(Block::Map),
            proptest::collection::vec(inner, 1..4).prop_map(Block::Seq),
        ]
    })
}

fn render(block: &Block, indent: usize, out: &mut String) {
    let pad = " ".repeat(indent);
    match block {
        Block::Scalar(s) => {
            out.push(' ');
            out.push_str(s);
            out.push('\n');
        }
        Block::Literal(header, lines) => {
            out.push(' ');
            out.push_str(header);
            out.push('\n');
            for line in lines {
                out.push_str(&pad);
                out.push_str("  ");
                out.push_str(line);
                out.push('\n');
            }
        }
        Block::Map(pairs) => {
            out.push('\n');
            for (key, value) in pairs {
                out.push_str(&pad);
                out.push_str(key);
                out.push(':');
                render(value, indent + 2, out);
            }
        }
        Block::Seq(items) => {
            out.push('\n');
            for item in items {
                out.push_str(&pad);
                out.push('-');
                render(item, indent + 2, out);
            }
        }
    }
}

/// A generated document: a block or flow node, then random edits that break it (a changed indent, a tab, a
/// removed or added indicator, a document marker).
fn document() -> impl Strategy<Value = String> {
    let doc = prop_oneof![
        3 => block().prop_map(|block| {
            let mut out = String::new();
            render(&block, 0, &mut out);
            out.trim_start_matches('\n').trim_start_matches(' ').to_owned()
        }),
        1 => flow_node(),
        1 => (tagged_collection(), scalar()).prop_map(|(key, value)| format!("? {key}\n: {value}\n")),
    ];
    let edit = prop_oneof![
        Just(""),
        Just(" "),
        Just("\t"),
        Just("\n"),
        Just("- "),
        Just(": "),
        Just("? "),
        Just("#c"),
        Just("]"),
        Just("}"),
        Just("["),
        Just("{"),
        Just(","),
        Just("\"\\q\""),
        Just("\n---\n"),
        Just("\n...\n"),
        Just("&"),
        Just("*a"),
        Just("\r\n"),
    ];
    (
        doc,
        proptest::collection::vec((any::<proptest::sample::Index>(), edit), 0..3),
    )
        .prop_map(|(mut doc, edits)| {
            for (index, edit) in edits {
                let chars: Vec<char> = doc.chars().collect();
                let at = index.index(chars.len() + 1);
                let mut next: String = chars[..at].iter().collect();
                next.push_str(edit);
                next.extend(&chars[at..]);
                doc = next;
            }
            doc
        })
}

/// A document of lines: an indent and fragments from YAML's syntax, as frontmatter and broken edits of it look.
fn lines_document() -> impl Strategy<Value = String> {
    let fragment = proptest::sample::select(vec![
        "name: x",
        "description: Use this when X",
        "description: Use this: when X",
        "description: \"foo\" bar",
        "a:",
        "b: 1",
        "- ",
        "- x",
        "-",
        "? ",
        ": ",
        "key: |",
        "key: >-",
        "key: |+",
        "text",
        "more text",
        "# comment",
        " #c",
        "\"multi",
        "line\"",
        "'single",
        "quote'",
        "[a,",
        "b]",
        "{a: 1,",
        "b: 2}",
        "&x ",
        "*x",
        "!!str ",
        "!!int ",
        "<<: *x",
        "---",
        "...",
        "%YAML 1.2",
        "x: [1, 2]",
        "y: {a: b}",
        "z: \"\\u00e9\"",
        "é: 😀",
        "\t",
        "a: b: c",
        "@x",
        "`x",
        "0x1F",
        ".inf",
        "~",
        "",
        " ",
    ]);
    let line = (
        proptest::sample::select(vec!["", "", " ", "  ", "   ", "    ", "\t"]),
        proptest::collection::vec(fragment, 1..3),
    )
        .prop_map(|(indent, parts)| format!("{indent}{}", parts.concat()));
    (proptest::collection::vec(line, 1..7), any::<bool>()).prop_map(|(lines, crlf)| {
        let joined = lines.join(if crlf { "\r\n" } else { "\n" });
        if crlf { joined } else { joined + "\n" }
    })
}

/// The seed of the generated cases: `PROPTEST_RNG_SEED` when set, else a new random one per run, so every run
/// tries new documents. A failure prints the seed, and `PROPTEST_RNG_SEED=<seed>` replays the run.
fn rng_seed() -> u64 {
    static SEED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *SEED.get_or_init(|| {
        std::env::var("PROPTEST_RNG_SEED")
            .ok()
            .and_then(|seed| seed.parse().ok())
            .unwrap_or_else(|| {
                use std::hash::{BuildHasher, Hasher};
                std::collections::hash_map::RandomState::new()
                    .build_hasher()
                    .finish()
            })
    })
}

fn check_generated(src: &str) -> Result<(), String> {
    check(src)
        .map(drop)
        .map_err(|failure| format!("{failure}\n  replay with PROPTEST_RNG_SEED={}", rng_seed()))
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: std::env::var("PROPTEST_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(2000),
        failure_persistence: None,
        rng_seed: proptest::test_runner::RngSeed::Fixed(rng_seed()),
        ..ProptestConfig::default()
    })]

    #[test]
    fn generated_documents_match_upstream(src in document()) {
        if let Err(failure) = check_generated(&src) {
            prop_assert!(false, "{}", failure);
        }
    }

    #[test]
    fn line_documents_match_upstream(src in lines_document()) {
        if let Err(failure) = check_generated(&src) {
            prop_assert!(false, "{}", failure);
        }
    }

    /// Random text from YAML's indicator characters: mostly broken documents.
    #[test]
    fn random_text_matches_upstream(src in "[a-c :\\-?,\\[\\]{}#&*!|>'\"%@`\n\t.0-9\\\\]{0,24}") {
        if let Err(failure) = check_generated(&src) {
            prop_assert!(false, "{}", failure);
        }
    }
}

/// Error excerpts that cut a surrogate pair: upstream cuts an excerpt's line at 80 UTF-16 units, and the lone half it
/// leaves reaches Rust as U+FFFD on both sides (PORTING.md, "Deviations from upstream").
#[test]
fn error_excerpts_that_cut_a_surrogate_pair_match_upstream() {
    let emoji = "😀".repeat(45);
    let inputs = vec![
        format!("a: b: {emoji}"),
        format!("a: \"{emoji}"),
        format!("{emoji} a: b: c"),
        format!("- 😀\n- a: b: c {emoji}"),
    ];
    for input in &inputs {
        assert!(
            rust_result(input).contains(char::REPLACEMENT_CHARACTER),
            "the excerpt of {input:?} keeps every pair"
        );
    }
    let failures = check_all(&inputs);
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
