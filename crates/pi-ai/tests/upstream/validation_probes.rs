//! Port of packages/ai/test/validation-probes.test.ts at upstream 0b251093e.
//!
//! The reviewers' probes of the schema switch (round 1) as regression tests: TypeBox-built and plain JSON
//! (MCP-shaped) tool schemas with arguments through validateToolArguments. Each case's outcome is "ok <coerced
//! arguments>", "REJECT <first error line>" or "THROW <message>". Cases marked as TypeBox-only record the documented
//! differences from TypeBox (see the CHANGELOG): Refine. BigInt and Undefined convert as TypeBox converted them.
//!
//! TypeBox schemas are written as the JSON Schema TypeBox builds (`JSON.stringify` of the `Type.*` result). Its
//! non-enumerable markers (`~kind`, `~codec`, `~refine`) are left out: validation never reads them. Each case of the
//! loops is its own test, named after its key.

use std::collections::HashMap;
use std::sync::LazyLock;

use pi_ai::types::{Tool, ToolCall};
use pi_ai::utils::validation::validate_tool_arguments;
use serde_json::{Value, json};

/// The outcome of one call, in the probes' format.
fn outcome(name: &str, schema: &Value, args: &Value) -> String {
    let tool = Tool {
        name: name.to_owned(),
        description: String::new(),
        parameters: schema.clone(),
        ..Tool::default()
    };
    let Value::Object(arguments) = args else {
        panic!("the probes' arguments are objects");
    };
    let call = ToolCall::new("1", name, arguments.clone());
    match validate_tool_arguments(&tool, &call) {
        Ok(value) => format!("ok {}", pi_js::stringify(&value)),
        Err(error) => {
            let message = error.to_string();
            if message.starts_with("Validation failed") {
                format!(
                    "REJECT {}",
                    message.split('\n').nth(1).map_or("undefined", str::trim)
                )
            } else {
                format!("THROW {}", message.split('\n').next().unwrap_or_default())
            }
        }
    }
}

struct Case {
    name: &'static str,
    schema: Value,
    args: Vec<Value>,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "cyclic",
            schema: json!({"type":"object","required":["tree"],"properties":{"tree":{"$defs":{"Node":{"type":"object","required":["name","children"],"properties":{"name":{"type":"string"},"children":{"type":"array","items":{"$ref":"Node"}}},"$id":"Node"}},"$ref":"Node"}}}),
            args: vec![
                json!({"tree":{"name":"a","children":[{"name":"b","children":[]}]}}),
                json!({"tree":{"name":1,"children":[]}}),
            ],
        },
        Case {
            name: "ref-with-$id",
            schema: json!({"type":"object","required":["a"],"properties":{"a":{"$ref":"A"}}}),
            args: vec![json!({"a":{"x":"1"}})],
        },
        Case {
            name: "function",
            schema: json!({"type":"object","properties":{"f":{"type":"function","parameters":[],"returnType":{"type":"void"}}}}),
            args: vec![json!({}), json!({"f":"x"})],
        },
        Case {
            name: "codec",
            schema: json!({"type":"object","required":["c"],"properties":{"c":{"type":"string"}}}),
            args: vec![json!({"c":"12"}), json!({"c":12})],
        },
        Case {
            name: "undefined-optional",
            schema: json!({"type":"object","properties":{"u":{"type":"undefined"}}}),
            args: vec![json!({}), json!({"u":null})],
        },
        Case {
            name: "bigint",
            schema: json!({"type":"object","required":["n"],"properties":{"n":{"type":"bigint"}}}),
            args: vec![json!({"n":1}), json!({"n":"12"})],
        },
        Case {
            name: "refine",
            schema: json!({"type":"object","required":["n"],"properties":{"n":{"type":"number"}}}),
            args: vec![json!({"n":5}), json!({"n":-5})],
        },
        Case {
            name: "template-literal",
            schema: json!({"type":"object","required":["t"],"properties":{"t":{"type":"string","pattern":"^id--?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?$"}}}),
            args: vec![json!({"t":"id-12"}), json!({"t":"id-x"}), json!({"t":3})],
        },
        Case {
            name: "record-string",
            schema: json!({"type":"object","required":["r"],"properties":{"r":{"type":"object","patternProperties":{"^.*$":{"type":"number"}}}}}),
            args: vec![json!({"r":{"a":"1"}}), json!({"r":{"a":1,"b":"x"}})],
        },
        Case {
            name: "record-literal-keys",
            schema: json!({"type":"object","required":["r"],"properties":{"r":{"type":"object","required":["a","b"],"properties":{"a":{"type":"number"},"b":{"type":"number"}}}}}),
            args: vec![
                json!({"r":{"a":1,"b":2}}),
                json!({"r":{"a":1}}),
                json!({"r":{"a":1,"b":2,"c":3}}),
            ],
        },
        Case {
            name: "intersect",
            schema: json!({"allOf":[{"type":"object","required":["a"],"properties":{"a":{"type":"number"}}},{"type":"object","required":["b"],"properties":{"b":{"type":"boolean"}}}]}),
            args: vec![json!({"a":"1","b":"true"}), json!({"a":1,"b":true,"c":1})],
        },
        Case {
            name: "union-objects",
            schema: json!({"type":"object","required":["v"],"properties":{"v":{"anyOf":[{"type":"object","required":["k","n"],"properties":{"k":{"type":"string","const":"x"},"n":{"type":"number"}}},{"type":"object","required":["k","s"],"properties":{"k":{"type":"string","const":"y"},"s":{"type":"string"}}}]}}}),
            args: vec![json!({"v":{"k":"x","n":"2"}}), json!({"v":{"k":"y","s":2}})],
        },
        Case {
            name: "minLength-astral",
            schema: json!({"type":"object","required":["s"],"properties":{"s":{"type":"string","minLength":2}}}),
            args: vec![json!({"s":"😀"})],
        },
        Case {
            name: "maxLength-astral",
            schema: json!({"type":"object","required":["s"],"properties":{"s":{"type":"string","maxLength":1}}}),
            args: vec![json!({"s":"😀"})],
        },
        Case {
            name: "pattern-astral",
            schema: json!({"type":"object","required":["s"],"properties":{"s":{"type":"string","pattern":"^.$"}}}),
            args: vec![json!({"s":"😀"})],
        },
        Case {
            name: "pattern-class-dash",
            schema: json!({"type":"object","required":["s"],"properties":{"s":{"type":"string","pattern":"^[\\w-]+$"}}}),
            args: vec![json!({"s":"a-b"})],
        },
        Case {
            name: "pattern-unicode-prop",
            schema: json!({"type":"object","required":["s"],"properties":{"s":{"type":"string","pattern":"^\\p{L}+$"}}}),
            args: vec![json!({"s":"äb"}), json!({"s":"p{L}"})],
        },
        Case {
            name: "multipleOf-float",
            schema: json!({"type":"object","required":["n"],"properties":{"n":{"type":"number","multipleOf":0.01}}}),
            args: vec![json!({"n":0.07}), json!({"n":1.1})],
        },
        Case {
            name: "uniqueItems-keyorder",
            schema: json!({"type":"object","required":["a"],"properties":{"a":{"type":"array","items":{},"uniqueItems":true}}}),
            args: vec![
                json!({"a":[{"x":1,"y":2},{"y":2,"x":1}]}),
                json!({"a":[1,1]}),
            ],
        },
        Case {
            name: "const-object",
            schema: json!({"type":"object","required":["c"],"properties":{"c":{"type":"string","const":"a"}}}),
            args: vec![json!({"c":"a"})],
        },
        Case {
            name: "formats",
            schema: json!({"type":"object","properties":{"e":{"type":"string","format":"email"},"u":{"type":"string","format":"uri"},"d":{"type":"string","format":"date-time"},"x":{"type":"string","format":"made-up"},"h":{"type":"string","format":"hostname"},"r":{"type":"string","format":"regex"},"i":{"type":"string","format":"uuid"},"ip":{"type":"string","format":"ipv4"}}}),
            args: vec![
                json!({"e":"a@b.co"}),
                json!({"e":"not-an-email"}),
                json!({"u":"relative/path"}),
                json!({"u":"https://x.y/z"}),
                json!({"d":"2024-01-01T00:00:00Z"}),
                json!({"d":"2024-01-01"}),
                json!({"x":"anything"}),
                json!({"h":"under_score.example"}),
                json!({"r":"["}),
                json!({"i":"00000000-0000-0000-0000-000000000000"}),
                json!({"i":"not"}),
                json!({"ip":"999.1.1.1"}),
            ],
        },
        Case {
            name: "integer-big",
            schema: json!({"type":"object","required":["n"],"properties":{"n":{"type":"integer"}}}),
            args: vec![json!({"n":1e+21}), json!({"n":9_007_199_254_740_994.0})],
        },
        Case {
            name: "additional-false",
            schema: json!({"type":"object","required":["a"],"properties":{"a":{"type":"string"}},"additionalProperties":false}),
            args: vec![json!({"a":"x","b":1})],
        },
        Case {
            name: "prototype-key",
            schema: json!({"type":"object","properties":{"constructor":{"type":"string"},"toString":{"type":"number"}}}),
            args: vec![json!({}), json!({"constructor":1})],
        },
        Case {
            name: "proto-key-value",
            schema: json!({"type":"object","properties":{},"additionalProperties":{"type":"array","items":{"type":"string"}}}),
            args: vec![json!({"__proto__":"x","a":"y"})],
        },
        Case {
            name: "mcp-draft7-ref-definitions",
            schema: json!({"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{"t":{"$ref":"#/definitions/T"}},"required":["t"],"definitions":{"T":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}}),
            args: vec![json!({"t":{"path":"a"}}), json!({"t":{"path":42}})],
        },
        Case {
            name: "mcp-ref-unresolved",
            schema: json!({"type":"object","properties":{"t":{"$ref":"#/definitions/Missing"}}}),
            args: vec![json!({"t":1}), json!({})],
        },
        Case {
            name: "mcp-ref-external",
            schema: json!({"type":"object","properties":{"t":{"$ref":"https://example.com/schemas/t.json"}}}),
            args: vec![json!({"t":1})],
        },
        Case {
            name: "mcp-nullable-openapi",
            schema: json!({"type":"object","properties":{"s":{"type":"string","nullable":true}},"required":["s"]}),
            args: vec![json!({"s":null}), json!({"s":"x"})],
        },
        Case {
            name: "mcp-draft7-tuple",
            schema: json!({"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{"p":{"type":"array","items":[{"type":"number"},{"type":"string"}],"additionalItems":false}}}),
            args: vec![
                json!({"p":[1,"a"]}),
                json!({"p":[1,"a",3]}),
                json!({"p":["1",2]}),
            ],
        },
        Case {
            name: "mcp-draft7-ref-sibling",
            schema: json!({"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{"s":{"$ref":"#/definitions/S","maxLength":1}},"definitions":{"S":{"type":"string"}}}),
            args: vec![json!({"s":"abc"})],
        },
        Case {
            name: "mcp-draft4-exclusive-bool",
            schema: json!({"$schema":"http://json-schema.org/draft-04/schema#","type":"object","properties":{"n":{"type":"number","minimum":0,"exclusiveMinimum":true}}}),
            args: vec![json!({"n":0}), json!({"n":1})],
        },
        Case {
            name: "mcp-id-draft4",
            schema: json!({"$schema":"http://json-schema.org/draft-04/schema#","id":"http://x/y","type":"object","properties":{"a":{"type":"string"}}}),
            args: vec![json!({"a":"x"})],
        },
        Case {
            name: "mcp-bad-pattern",
            schema: json!({"type":"object","properties":{"s":{"type":"string","pattern":"(?<!x)y"}}}),
            args: vec![json!({"s":"y"})],
        },
        Case {
            name: "mcp-invalid-regex",
            schema: json!({"type":"object","properties":{"s":{"type":"string","pattern":"["}}}),
            args: vec![json!({"s":"y"})],
        },
        Case {
            name: "mcp-type-integer-float-0",
            schema: json!({"type":"object","properties":{"n":{"type":"integer"}}}),
            args: vec![json!({"n":1}), json!({"n":1.5})],
        },
        Case {
            name: "mcp-format-unknown",
            schema: json!({"type":"object","properties":{"s":{"type":"string","format":"binary"}}}),
            args: vec![json!({"s":"xx"})],
        },
        Case {
            name: "mcp-required-null-string",
            schema: json!({"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}),
            args: vec![json!({"q":null})],
        },
        Case {
            name: "mcp-array-json-string",
            schema: json!({"type":"object","properties":{"p":{"type":"array","items":{"type":"string"}}},"required":["p"]}),
            args: vec![json!({"p":"[\"a\",\"b\"]"})],
        },
        Case {
            name: "mcp-integer-float",
            schema: json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}),
            args: vec![json!({"n":3.7}), json!({"n":"3.7"})],
        },
        Case {
            name: "mcp-empty-schema",
            schema: json!({}),
            args: vec![json!({"a":1})],
        },
        Case {
            name: "mcp-type-object-no-props",
            schema: json!({"type":"object"}),
            args: vec![json!({"a":1})],
        },
        Case {
            name: "mcp-boolean-true-prop",
            schema: json!({"type":"object","properties":{"a":true,"b":false}}),
            args: vec![json!({"a":1}), json!({"b":1})],
        },
        Case {
            name: "mcp-huge-enum",
            schema: {
                let values: Vec<String> = (0..5000).map(|i| format!("v{i}")).collect();
                json!({ "type": "object", "properties": { "e": { "type": "string", "enum": values } } })
            },
            args: vec![json!({"e":"v4999"}), json!({"e":"v5000"})],
        },
        // Plain JSON (MCP-shaped) cases start at mcp-draft7-ref-definitions.
    ]
}

fn keyword_cases() -> Vec<(&'static str, Value, Vec<Value>)> {
    vec![
        (
            "oneOf-overlap",
            json!({"type":"object","properties":{"v":{"oneOf":[{"type":"string"},{"type":"string","maxLength":5}]}}}),
            vec![json!({"v":"abc"}), json!({"v":"abcdefgh"})],
        ),
        (
            "oneOf-number-integer",
            json!({"type":"object","properties":{"v":{"oneOf":[{"type":"number"},{"type":"integer"}]}}}),
            vec![json!({"v":2}), json!({"v":2.5})],
        ),
        (
            "oneOf-objects-open",
            json!({"type":"object","properties":{"v":{"oneOf":[{"type":"object","properties":{"a":{"type":"string"}}},{"type":"object","properties":{"b":{"type":"string"}}}]}}}),
            vec![json!({"v":{"a":"x"}}), json!({"v":{}})],
        ),
        (
            "if-then-else",
            json!({"type":"object","properties":{"kind":{"type":"string"},"n":{"type":"number"}},"if":{"properties":{"kind":{"const":"a"}}},"then":{"required":["n"]}}),
            vec![json!({"kind":"a"}), json!({"kind":"b"})],
        ),
        (
            "dependentRequired",
            json!({"type":"object","properties":{"a":{"type":"string"},"b":{"type":"string"}},"dependentRequired":{"a":["b"]}}),
            vec![json!({"a":"x"})],
        ),
        (
            "dependencies-d7",
            json!({"type":"object","properties":{"a":{"type":"string"},"b":{"type":"string"}},"dependencies":{"a":["b"]}}),
            vec![json!({"a":"x"})],
        ),
        (
            "propertyNames",
            json!({"type":"object","properties":{},"propertyNames":{"pattern":"^[a-z]+$"}}),
            vec![json!({"abc":1}), json!({"ABC":1})],
        ),
        (
            "contains",
            json!({"type":"object","properties":{"l":{"type":"array","contains":{"type":"number"}}}}),
            vec![json!({"l":["a"]}), json!({"l":["a",1]})],
        ),
        (
            "not",
            json!({"type":"object","properties":{"s":{"not":{"type":"null"}}}}),
            vec![json!({"s":"x"}), json!({"s":null})],
        ),
        (
            "minProperties",
            json!({"type":"object","properties":{"m":{"type":"object","minProperties":1}}}),
            vec![json!({"m":{}})],
        ),
        (
            "unevaluatedProperties",
            json!({"type":"object","properties":{"a":{"type":"string"}},"unevaluatedProperties":false}),
            vec![json!({"a":"x"}), json!({"a":"x","b":1})],
        ),
        (
            "allOf-additional-false",
            json!({"allOf":[{"type":"object","properties":{"a":{"type":"string"}},"additionalProperties":false},{"type":"object","properties":{"b":{"type":"string"}}}]}),
            vec![json!({"a":"x"}), json!({"a":"x","b":"y"})],
        ),
        (
            "const-object",
            json!({"type":"object","properties":{"c":{"const":{"x":1,"y":2}}}}),
            vec![json!({"c":{"y":2,"x":1}})],
        ),
        (
            "enum-object",
            json!({"type":"object","properties":{"e":{"enum":[{"x":1,"y":2}]}}}),
            vec![json!({"e":{"y":2,"x":1}})],
        ),
        (
            "type-array-multi",
            json!({"type":"object","properties":{"v":{"type":["string","number"]}}}),
            vec![json!({"v":true}), json!({"v":null})],
        ),
        (
            "nullable-type-array",
            json!({"type":"object","properties":{"v":{"type":["string","null"]}},"required":["v"]}),
            vec![json!({"v":null}), json!({"v":5})],
        ),
        (
            "exclusiveMinimum-number",
            json!({"type":"object","properties":{"n":{"type":"number","exclusiveMinimum":0}}}),
            vec![json!({"n":0}), json!({"n":"0"})],
        ),
        (
            "maxItems",
            json!({"type":"object","properties":{"l":{"type":"array","maxItems":1}}}),
            vec![json!({"l":[1,2]}), json!({"l":"x"})],
        ),
        (
            "discriminator-openapi",
            json!({"type":"object","properties":{"p":{"oneOf":[{"type":"object","properties":{"kind":{"type":"string","enum":["a"]},"x":{"type":"number"}},"required":["kind"]},{"type":"object","properties":{"kind":{"type":"string","enum":["b"]}},"required":["kind"]}],"discriminator":{"propertyName":"kind"}}}}),
            vec![json!({"p":{"kind":"a","x":"1"}}), json!({"p":{"kind":"b"}})],
        ),
        (
            "ref-root-defs",
            json!({"$ref":"#/$defs/Root","$defs":{"Root":{"type":"object","properties":{"a":{"type":"string"}},"required":["a"]}}}),
            vec![json!({"a":"x"}), json!({"a":1}), json!({})],
        ),
        (
            "ref-recursive",
            json!({"$defs":{"N":{"type":"object","properties":{"c":{"type":"array","items":{"$ref":"#/$defs/N"}},"v":{"type":"integer"}}}},"type":"object","properties":{"root":{"$ref":"#/$defs/N"}}}),
            vec![json!({"root":{"v":"2","c":[{"v":"3","c":[]}]}})],
        ),
        (
            "ref-percent",
            json!({"type":"object","properties":{"a":{"$ref":"#/$defs/a%20b"}},"$defs":{"a b":{"type":"string"}}}),
            vec![json!({"a":"x"}), json!({"a":1})],
        ),
        (
            "ref-tilde",
            json!({"type":"object","properties":{"a":{"$ref":"#/$defs/a~1b"}},"$defs":{"a/b":{"type":"string"}}}),
            vec![json!({"a":"x"})],
        ),
        (
            "defs-with-$id",
            json!({"type":"object","properties":{"a":{"$ref":"item.json"}},"$defs":{"item":{"$id":"item.json","type":"string"}}}),
            vec![json!({"a":"x"}), json!({"a":2})],
        ),
        (
            "anyOf-null-default",
            json!({"type":"object","properties":{"v":{"anyOf":[{"type":"string"},{"type":"null"}],"default":null}}}),
            vec![json!({"v":null}), json!({})],
        ),
        (
            "format-date-time-lower",
            json!({"type":"object","properties":{"d":{"type":"string","format":"date-time"}}}),
            vec![
                json!({"d":"2024-01-01t00:00:00z"}),
                json!({"d":"2024-01-01 00:00:00Z"}),
            ],
        ),
        (
            "format-url",
            json!({"type":"object","properties":{"u":{"type":"string","format":"url"}}}),
            vec![json!({"u":"not a url"})],
        ),
        (
            "integer-as-float-1e0",
            json!({"type":"object","properties":{"n":{"type":"integer"}}}),
            vec![json!({"n":1000})],
        ),
        (
            "required-missing-props",
            json!({"type":"object","required":["a"]}),
            vec![json!({}), json!({"a":null})],
        ),
        (
            "string-to-number-trim",
            json!({"type":"object","properties":{"n":{"type":"number"}}}),
            vec![
                json!({"n":" 12 "}),
                json!({"n":"0x10"}),
                json!({"n":"1e3"}),
                json!({"n":""}),
            ],
        ),
    ]
}

fn tree() -> Value {
    json!({"type":"object","properties":{"t":{"$ref":"#/$defs/Tree"}},"$defs":{"Tree":{"anyOf":[{"type":"string"},{"type":"array","items":{"$ref":"#/$defs/Tree"}}]}}})
}

fn json_schema() -> Value {
    json!({"type":"object","properties":{"data":{"$ref":"#/$defs/Json"}},"required":["data"],"$defs":{"Json":{"anyOf":[{"type":"string"},{"type":"number"},{"type":"boolean"},{"type":"array","items":{"$ref":"#/$defs/Json"}},{"type":"object","additionalProperties":{"$ref":"#/$defs/Json"}}]}}})
}

fn filter() -> Value {
    json!({"type":"object","properties":{"where":{"$ref":"#/$defs/F"}},"$defs":{"F":{"oneOf":[{"type":"object","properties":{"field":{"type":"string"},"eq":{"type":"string"}},"required":["field","eq"],"additionalProperties":false},{"type":"object","properties":{"and":{"type":"array","items":{"$ref":"#/$defs/F"}}},"required":["and"],"additionalProperties":false}]}}})
}

fn recursion_cases() -> Vec<(&'static str, Value, Value)> {
    vec![
        ("tree valid", tree(), json!({"t":["a",["b"]]})),
        ("tree number", tree(), json!({"t":5})),
        ("tree [5]", tree(), json!({"t":[5]})),
        (
            "json valid",
            json_schema(),
            json!({"data":{"a":[1,"x",{"b":true}]}}),
        ),
        ("json null", json_schema(), json!({"data":null})),
        (
            "json nested null",
            json_schema(),
            json!({"data":{"a":[1,null]}}),
        ),
        (
            "filter valid",
            filter(),
            json!({"where":{"and":[{"field":"a","eq":"b"}]}}),
        ),
        (
            "filter bad leaf",
            filter(),
            json!({"where":{"and":[{"field":"a","eq":1,"x":2}]}}),
        ),
        (
            "filter deep bad",
            filter(),
            json!({"where":{"and":[{"and":[{"and":[{"and":[{"and":[{"field":1}]}]}]}]}]}}),
        ),
    ]
}

static EXPECTED: LazyLock<HashMap<&'static str, &'static str>> = LazyLock::new(|| {
    HashMap::from([
        (
            "cyclic {\"tree\":{\"name\":\"a\",\"children\":[{\"name\":\"b\",\"children\":[]}]}}",
            "ok {\"tree\":{\"name\":\"a\",\"children\":[{\"name\":\"b\",\"children\":[]}]}}",
        ),
        (
            "cyclic {\"tree\":{\"name\":1,\"children\":[]}}",
            "ok {\"tree\":{\"name\":\"1\",\"children\":[]}}",
        ),
        (
            "ref-with-$id {\"a\":{\"x\":\"1\"}}",
            "REJECT - a: unresolved reference A",
        ),
        ("function {}", "ok {}"),
        (
            "function {\"f\":\"x\"}",
            "REJECT - f: expected function, got string",
        ),
        ("codec {\"c\":\"12\"}", "ok {\"c\":\"12\"}"),
        ("codec {\"c\":12}", "ok {\"c\":\"12\"}"),
        ("undefined-optional {}", "ok {}"),
        ("undefined-optional {\"u\":null}", "ok {}"),
        // js-only: upstream converts to the bigints 1n and 12n. No serde_json::Value is a bigint, so pi-schema's
        // `bigint` type accepts no value (crates/pi-schema/src/checks.rs) and these arguments are rejected.
        (
            "bigint {\"n\":1}",
            "REJECT - n: expected bigint, got integer",
        ),
        (
            "bigint {\"n\":\"12\"}",
            "REJECT - n: expected bigint, got string",
        ),
        ("refine {\"n\":5}", "ok {\"n\":5}"),
        ("refine {\"n\":-5}", "ok {\"n\":-5}"),
        ("template-literal {\"t\":\"id-12\"}", "ok {\"t\":\"id-12\"}"),
        (
            "template-literal {\"t\":\"id-x\"}",
            "REJECT - t: expected to match ^id--?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?$",
        ),
        (
            "template-literal {\"t\":3}",
            "REJECT - t: expected to match ^id--?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?$",
        ),
        (
            "record-string {\"r\":{\"a\":\"1\"}}",
            "ok {\"r\":{\"a\":1}}",
        ),
        (
            "record-string {\"r\":{\"a\":1,\"b\":\"x\"}}",
            "REJECT - r.b: expected number, got string",
        ),
        (
            "record-literal-keys {\"r\":{\"a\":1,\"b\":2}}",
            "ok {\"r\":{\"a\":1,\"b\":2}}",
        ),
        (
            "record-literal-keys {\"r\":{\"a\":1}}",
            "REJECT - r.b: missing",
        ),
        (
            "record-literal-keys {\"r\":{\"a\":1,\"b\":2,\"c\":3}}",
            "ok {\"r\":{\"a\":1,\"b\":2,\"c\":3}}",
        ),
        (
            "intersect {\"a\":\"1\",\"b\":\"true\"}",
            "ok {\"a\":1,\"b\":true}",
        ),
        (
            "intersect {\"a\":1,\"b\":true,\"c\":1}",
            "ok {\"a\":1,\"b\":true,\"c\":1}",
        ),
        (
            "union-objects {\"v\":{\"k\":\"x\",\"n\":\"2\"}}",
            "ok {\"v\":{\"k\":\"x\",\"n\":2}}",
        ),
        (
            "union-objects {\"v\":{\"k\":\"y\",\"s\":2}}",
            "ok {\"v\":{\"k\":\"y\",\"s\":\"2\"}}",
        ),
        (
            "minLength-astral {\"s\":\"😀\"}",
            "REJECT - s: expected at least 2 characters",
        ),
        ("maxLength-astral {\"s\":\"😀\"}", "ok {\"s\":\"😀\"}"),
        ("pattern-astral {\"s\":\"😀\"}", "ok {\"s\":\"😀\"}"),
        ("pattern-class-dash {\"s\":\"a-b\"}", "ok {\"s\":\"a-b\"}"),
        ("pattern-unicode-prop {\"s\":\"äb\"}", "ok {\"s\":\"äb\"}"),
        (
            "pattern-unicode-prop {\"s\":\"p{L}\"}",
            "REJECT - s: expected to match ^\\p{L}+$",
        ),
        ("multipleOf-float {\"n\":0.07}", "ok {\"n\":0.07}"),
        ("multipleOf-float {\"n\":1.1}", "ok {\"n\":1.1}"),
        (
            "uniqueItems-keyorder {\"a\":[{\"x\":1,\"y\":2},{\"y\":2,\"x\":1}]}",
            "REJECT - a: expected unique items",
        ),
        (
            "uniqueItems-keyorder {\"a\":[1,1]}",
            "REJECT - a: expected unique items",
        ),
        ("const-object {\"c\":\"a\"}", "ok {\"c\":\"a\"}"),
        ("formats {\"e\":\"a@b.co\"}", "ok {\"e\":\"a@b.co\"}"),
        (
            "formats {\"e\":\"not-an-email\"}",
            "REJECT - e: expected format email",
        ),
        (
            "formats {\"u\":\"relative/path\"}",
            "REJECT - u: expected format uri",
        ),
        (
            "formats {\"u\":\"https://x.y/z\"}",
            "ok {\"u\":\"https://x.y/z\"}",
        ),
        (
            "formats {\"d\":\"2024-01-01T00:00:00Z\"}",
            "ok {\"d\":\"2024-01-01T00:00:00Z\"}",
        ),
        (
            "formats {\"d\":\"2024-01-01\"}",
            "REJECT - d: expected format date-time",
        ),
        ("formats {\"x\":\"anything\"}", "ok {\"x\":\"anything\"}"),
        (
            "formats {\"h\":\"under_score.example\"}",
            "REJECT - h: expected format hostname",
        ),
        ("formats {\"r\":\"[\"}", "REJECT - r: expected format regex"),
        (
            "formats {\"i\":\"00000000-0000-0000-0000-000000000000\"}",
            "ok {\"i\":\"00000000-0000-0000-0000-000000000000\"}",
        ),
        (
            "formats {\"i\":\"not\"}",
            "REJECT - i: expected format uuid",
        ),
        (
            "formats {\"ip\":\"999.1.1.1\"}",
            "REJECT - ip: expected format ipv4",
        ),
        ("integer-big {\"n\":1e+21}", "ok {\"n\":1e+21}"),
        (
            "integer-big {\"n\":9007199254740994}",
            "ok {\"n\":9007199254740994}",
        ),
        (
            "additional-false {\"a\":\"x\",\"b\":1}",
            "REJECT - b: unknown field",
        ),
        ("prototype-key {}", "ok {}"),
        (
            "prototype-key {\"constructor\":1}",
            "ok {\"constructor\":\"1\"}",
        ),
        (
            "proto-key-value {\"__proto__\":\"x\",\"a\":\"y\"}",
            "ok {\"__proto__\":[\"x\"],\"a\":[\"y\"]}",
        ),
        (
            "mcp-draft7-ref-definitions {\"t\":{\"path\":\"a\"}}",
            "ok {\"t\":{\"path\":\"a\"}}",
        ),
        (
            "mcp-draft7-ref-definitions {\"t\":{\"path\":42}}",
            "ok {\"t\":{\"path\":\"42\"}}",
        ),
        (
            "mcp-ref-unresolved {\"t\":1}",
            "REJECT - t: unresolved reference #/definitions/Missing",
        ),
        ("mcp-ref-unresolved {}", "ok {}"),
        (
            "mcp-ref-external {\"t\":1}",
            "REJECT - t: unresolved reference https://example.com/schemas/t.json",
        ),
        ("mcp-nullable-openapi {\"s\":null}", "ok {\"s\":\"null\"}"),
        ("mcp-nullable-openapi {\"s\":\"x\"}", "ok {\"s\":\"x\"}"),
        ("mcp-draft7-tuple {\"p\":[1,\"a\"]}", "ok {\"p\":[1,\"a\"]}"),
        (
            "mcp-draft7-tuple {\"p\":[1,\"a\",3]}",
            "REJECT - p.2: no value is allowed here",
        ),
        ("mcp-draft7-tuple {\"p\":[\"1\",2]}", "ok {\"p\":[1,\"2\"]}"),
        (
            "mcp-draft7-ref-sibling {\"s\":\"abc\"}",
            "REJECT - s: expected at most 1 characters",
        ),
        ("mcp-draft4-exclusive-bool {\"n\":0}", "ok {\"n\":0}"),
        ("mcp-draft4-exclusive-bool {\"n\":1}", "ok {\"n\":1}"),
        ("mcp-id-draft4 {\"a\":\"x\"}", "ok {\"a\":\"x\"}"),
        ("mcp-bad-pattern {\"s\":\"y\"}", "ok {\"s\":\"y\"}"),
        (
            "mcp-invalid-regex {\"s\":\"y\"}",
            "THROW Invalid regular expression: /[/: Unterminated character class",
        ),
        ("mcp-type-integer-float-0 {\"n\":1}", "ok {\"n\":1}"),
        ("mcp-type-integer-float-0 {\"n\":1.5}", "ok {\"n\":1}"),
        ("mcp-format-unknown {\"s\":\"xx\"}", "ok {\"s\":\"xx\"}"),
        (
            "mcp-required-null-string {\"q\":null}",
            "ok {\"q\":\"null\"}",
        ),
        (
            "mcp-array-json-string {\"p\":\"[\\\"a\\\",\\\"b\\\"]\"}",
            "ok {\"p\":[\"[\\\"a\\\",\\\"b\\\"]\"]}",
        ),
        ("mcp-integer-float {\"n\":3.7}", "ok {\"n\":3}"),
        ("mcp-integer-float {\"n\":\"3.7\"}", "ok {\"n\":3}"),
        ("mcp-empty-schema {\"a\":1}", "ok {\"a\":1}"),
        ("mcp-type-object-no-props {\"a\":1}", "ok {\"a\":1}"),
        ("mcp-boolean-true-prop {\"a\":1}", "ok {\"a\":1}"),
        (
            "mcp-boolean-true-prop {\"b\":1}",
            "REJECT - b: no value is allowed here",
        ),
        ("mcp-huge-enum {\"e\":\"v4999\"}", "ok {\"e\":\"v4999\"}"),
        (
            "mcp-huge-enum {\"e\":\"v5000\"}",
            "REJECT - e: expected one of [\"v0\",\"v1\",\"v2\",\"v3\",\"v4\",\"v5\",\"v6\",\"v7\",\"v8\",\"v9\",\"v10\",\"v11\",\"v12\",\"v13\",\"v14\",\"v15\",\"v16\",\"v17\",\"v18\",\"v19\", ... and 4980 more]",
        ),
        (
            "oneOf-overlap {\"v\":\"abc\"}",
            "REJECT - v: matches more than one alternative",
        ),
        (
            "oneOf-overlap {\"v\":\"abcdefgh\"}",
            "ok {\"v\":\"abcdefgh\"}",
        ),
        (
            "oneOf-number-integer {\"v\":2}",
            "REJECT - v: matches more than one alternative",
        ),
        ("oneOf-number-integer {\"v\":2.5}", "ok {\"v\":2.5}"),
        (
            "oneOf-objects-open {\"v\":{\"a\":\"x\"}}",
            "REJECT - v: matches more than one alternative",
        ),
        (
            "oneOf-objects-open {\"v\":{}}",
            "REJECT - v: matches more than one alternative",
        ),
        ("if-then-else {\"kind\":\"a\"}", "REJECT - n: missing"),
        ("if-then-else {\"kind\":\"b\"}", "ok {\"kind\":\"b\"}"),
        (
            "dependentRequired {\"a\":\"x\"}",
            "REJECT - b: required when a is present",
        ),
        (
            "dependencies-d7 {\"a\":\"x\"}",
            "REJECT - b: required when a is present",
        ),
        ("propertyNames {\"abc\":1}", "ok {\"abc\":1}"),
        (
            "propertyNames {\"ABC\":1}",
            "REJECT - ABC: invalid property name",
        ),
        (
            "contains {\"l\":[\"a\"]}",
            "REJECT - l: expected at least 1 matching item",
        ),
        ("contains {\"l\":[\"a\",1]}", "ok {\"l\":[\"a\",1]}"),
        ("not {\"s\":\"x\"}", "ok {\"s\":\"x\"}"),
        ("not {\"s\":null}", "ok {}"),
        (
            "minProperties {\"m\":{}}",
            "REJECT - m: expected at least 1 properties",
        ),
        ("unevaluatedProperties {\"a\":\"x\"}", "ok {\"a\":\"x\"}"),
        (
            "unevaluatedProperties {\"a\":\"x\",\"b\":1}",
            "REJECT - b: unknown field",
        ),
        ("allOf-additional-false {\"a\":\"x\"}", "ok {\"a\":\"x\"}"),
        (
            "allOf-additional-false {\"a\":\"x\",\"b\":\"y\"}",
            "REJECT - b: unknown field",
        ),
        (
            "const-object {\"c\":{\"y\":2,\"x\":1}}",
            "ok {\"c\":{\"y\":2,\"x\":1}}",
        ),
        (
            "enum-object {\"e\":{\"y\":2,\"x\":1}}",
            "ok {\"e\":{\"y\":2,\"x\":1}}",
        ),
        ("type-array-multi {\"v\":true}", "ok {\"v\":\"true\"}"),
        ("type-array-multi {\"v\":null}", "ok {}"),
        ("nullable-type-array {\"v\":null}", "ok {\"v\":null}"),
        ("nullable-type-array {\"v\":5}", "ok {\"v\":\"5\"}"),
        (
            "exclusiveMinimum-number {\"n\":0}",
            "REJECT - n: expected > 0",
        ),
        (
            "exclusiveMinimum-number {\"n\":\"0\"}",
            "REJECT - n: expected > 0",
        ),
        (
            "maxItems {\"l\":[1,2]}",
            "REJECT - l: expected at most 1 items",
        ),
        ("maxItems {\"l\":\"x\"}", "ok {\"l\":[\"x\"]}"),
        (
            "discriminator-openapi {\"p\":{\"kind\":\"a\",\"x\":\"1\"}}",
            "ok {\"p\":{\"kind\":\"a\",\"x\":1}}",
        ),
        (
            "discriminator-openapi {\"p\":{\"kind\":\"b\"}}",
            "ok {\"p\":{\"kind\":\"b\"}}",
        ),
        ("ref-root-defs {\"a\":\"x\"}", "ok {\"a\":\"x\"}"),
        ("ref-root-defs {\"a\":1}", "ok {\"a\":\"1\"}"),
        ("ref-root-defs {}", "REJECT - a: missing"),
        (
            "ref-recursive {\"root\":{\"v\":\"2\",\"c\":[{\"v\":\"3\",\"c\":[]}]}}",
            "ok {\"root\":{\"v\":2,\"c\":[{\"v\":3,\"c\":[]}]}}",
        ),
        ("ref-percent {\"a\":\"x\"}", "ok {\"a\":\"x\"}"),
        ("ref-percent {\"a\":1}", "ok {\"a\":\"1\"}"),
        ("ref-tilde {\"a\":\"x\"}", "ok {\"a\":\"x\"}"),
        ("defs-with-$id {\"a\":\"x\"}", "ok {\"a\":\"x\"}"),
        ("defs-with-$id {\"a\":2}", "ok {\"a\":\"2\"}"),
        ("anyOf-null-default {\"v\":null}", "ok {\"v\":null}"),
        ("anyOf-null-default {}", "ok {}"),
        (
            "format-date-time-lower {\"d\":\"2024-01-01t00:00:00z\"}",
            "ok {\"d\":\"2024-01-01t00:00:00z\"}",
        ),
        (
            "format-date-time-lower {\"d\":\"2024-01-01 00:00:00Z\"}",
            "REJECT - d: expected format date-time",
        ),
        (
            "format-url {\"u\":\"not a url\"}",
            "REJECT - u: expected format url",
        ),
        ("integer-as-float-1e0 {\"n\":1000}", "ok {\"n\":1000}"),
        ("required-missing-props {}", "REJECT - a: missing"),
        ("required-missing-props {\"a\":null}", "ok {\"a\":null}"),
        ("string-to-number-trim {\"n\":\" 12 \"}", "ok {\"n\":12}"),
        ("string-to-number-trim {\"n\":\"0x10\"}", "ok {\"n\":16}"),
        ("string-to-number-trim {\"n\":\"1e3\"}", "ok {\"n\":1000}"),
        ("string-to-number-trim {\"n\":\"\"}", "ok {\"n\":0}"),
        ("tree valid", "ok {\"t\":[\"a\",[\"b\"]]}"),
        ("tree number", "ok {\"t\":\"5\"}"),
        ("tree [5]", "ok {\"t\":[\"5\"]}"),
        ("json valid", "ok {\"data\":{\"a\":[1,\"x\",{\"b\":true}]}}"),
        ("json null", "ok {\"data\":\"null\"}"),
        ("json nested null", "ok {\"data\":{\"a\":[1,\"null\"]}}"),
        (
            "filter valid",
            "ok {\"where\":{\"and\":[{\"field\":\"a\",\"eq\":\"b\"}]}}",
        ),
        (
            "filter bad leaf",
            "REJECT - where.and.0.eq: expected string, got integer",
        ),
        (
            "filter deep bad",
            "REJECT - where.and.0.and.0.and.0.and.0.and.0.eq: missing",
        ),
    ])
});

/// Every case with the key of its expected outcome: the name and the arguments, or the name alone for recursion.
static ALL: LazyLock<Vec<(String, &'static str, Value, Value)>> = LazyLock::new(|| {
    let mut all = Vec::new();
    for Case { name, schema, args } in cases() {
        for arg in args {
            all.push((
                format!("{name} {}", pi_js::stringify(&arg)),
                name,
                schema.clone(),
                arg,
            ));
        }
    }
    for (name, schema, args) in keyword_cases() {
        for arg in args {
            all.push((
                format!("{name} {}", pi_js::stringify(&arg)),
                name,
                schema.clone(),
                arg,
            ));
        }
    }
    for (name, schema, arg) in recursion_cases() {
        all.push((name.to_owned(), name, schema, arg));
    }
    all
});

mod reviewer_probes {
    use super::*;

    /// `it(key, ...)` for the case of `key`.
    macro_rules! probe {
        ($test:ident, $key:expr) => {
            #[test]
            fn $test() {
                let (key, name, schema, arg) = ALL
                    .iter()
                    .find(|(key, ..)| key == $key)
                    .expect("a case of this key");
                assert_eq!(outcome(name, schema, arg), EXPECTED[key.as_str()]);
            }
        };
    }

    probe!(
        cyclic_tree_name_a_children_name_b_children,
        "cyclic {\"tree\":{\"name\":\"a\",\"children\":[{\"name\":\"b\",\"children\":[]}]}}"
    );
    probe!(
        cyclic_tree_name_1_children,
        "cyclic {\"tree\":{\"name\":1,\"children\":[]}}"
    );
    probe!(ref_with_id_a_x_1, "ref-with-$id {\"a\":{\"x\":\"1\"}}");
    probe!(function, "function {}");
    probe!(function_f_x, "function {\"f\":\"x\"}");
    probe!(codec_c_12, "codec {\"c\":\"12\"}");
    probe!(codec_c_12_2, "codec {\"c\":12}");
    probe!(undefined_optional, "undefined-optional {}");
    probe!(undefined_optional_u_null, "undefined-optional {\"u\":null}");
    probe!(bigint_n_1, "bigint {\"n\":1}");
    probe!(bigint_n_12, "bigint {\"n\":\"12\"}");
    probe!(refine_n_5, "refine {\"n\":5}");
    probe!(refine_n_5_2, "refine {\"n\":-5}");
    probe!(
        template_literal_t_id_12,
        "template-literal {\"t\":\"id-12\"}"
    );
    probe!(template_literal_t_id_x, "template-literal {\"t\":\"id-x\"}");
    probe!(template_literal_t_3, "template-literal {\"t\":3}");
    probe!(record_string_r_a_1, "record-string {\"r\":{\"a\":\"1\"}}");
    probe!(
        record_string_r_a_1_b_x,
        "record-string {\"r\":{\"a\":1,\"b\":\"x\"}}"
    );
    probe!(
        record_literal_keys_r_a_1_b_2,
        "record-literal-keys {\"r\":{\"a\":1,\"b\":2}}"
    );
    probe!(
        record_literal_keys_r_a_1,
        "record-literal-keys {\"r\":{\"a\":1}}"
    );
    probe!(
        record_literal_keys_r_a_1_b_2_c_3,
        "record-literal-keys {\"r\":{\"a\":1,\"b\":2,\"c\":3}}"
    );
    probe!(
        intersect_a_1_b_true,
        "intersect {\"a\":\"1\",\"b\":\"true\"}"
    );
    probe!(
        intersect_a_1_b_true_c_1,
        "intersect {\"a\":1,\"b\":true,\"c\":1}"
    );
    probe!(
        union_objects_v_k_x_n_2,
        "union-objects {\"v\":{\"k\":\"x\",\"n\":\"2\"}}"
    );
    probe!(
        union_objects_v_k_y_s_2,
        "union-objects {\"v\":{\"k\":\"y\",\"s\":2}}"
    );
    probe!(minlength_astral_s, "minLength-astral {\"s\":\"😀\"}");
    probe!(maxlength_astral_s, "maxLength-astral {\"s\":\"😀\"}");
    probe!(pattern_astral_s, "pattern-astral {\"s\":\"😀\"}");
    probe!(
        pattern_class_dash_s_a_b,
        "pattern-class-dash {\"s\":\"a-b\"}"
    );
    probe!(
        pattern_unicode_prop_s_b,
        "pattern-unicode-prop {\"s\":\"äb\"}"
    );
    probe!(
        pattern_unicode_prop_s_p_l,
        "pattern-unicode-prop {\"s\":\"p{L}\"}"
    );
    probe!(multipleof_float_n_0_07, "multipleOf-float {\"n\":0.07}");
    probe!(multipleof_float_n_1_1, "multipleOf-float {\"n\":1.1}");
    probe!(
        uniqueitems_keyorder_a_x_1_y_2_y_2_x_1,
        "uniqueItems-keyorder {\"a\":[{\"x\":1,\"y\":2},{\"y\":2,\"x\":1}]}"
    );
    probe!(
        uniqueitems_keyorder_a_1_1,
        "uniqueItems-keyorder {\"a\":[1,1]}"
    );
    probe!(const_object_c_a, "const-object {\"c\":\"a\"}");
    probe!(formats_e_a_b_co, "formats {\"e\":\"a@b.co\"}");
    probe!(formats_e_not_an_email, "formats {\"e\":\"not-an-email\"}");
    probe!(formats_u_relative_path, "formats {\"u\":\"relative/path\"}");
    probe!(formats_u_https_x_y_z, "formats {\"u\":\"https://x.y/z\"}");
    probe!(
        formats_d_2024_01_01t00_00_00z,
        "formats {\"d\":\"2024-01-01T00:00:00Z\"}"
    );
    probe!(formats_d_2024_01_01, "formats {\"d\":\"2024-01-01\"}");
    probe!(formats_x_anything, "formats {\"x\":\"anything\"}");
    probe!(
        formats_h_under_score_example,
        "formats {\"h\":\"under_score.example\"}"
    );
    probe!(formats_r, "formats {\"r\":\"[\"}");
    probe!(
        formats_i_00000000_0000_0000_0000_000000000000,
        "formats {\"i\":\"00000000-0000-0000-0000-000000000000\"}"
    );
    probe!(formats_i_not, "formats {\"i\":\"not\"}");
    probe!(formats_ip_999_1_1_1, "formats {\"ip\":\"999.1.1.1\"}");
    probe!(integer_big_n_1e_21, "integer-big {\"n\":1e+21}");
    probe!(
        integer_big_n_9007199254740994,
        "integer-big {\"n\":9007199254740994}"
    );
    probe!(
        additional_false_a_x_b_1,
        "additional-false {\"a\":\"x\",\"b\":1}"
    );
    probe!(prototype_key, "prototype-key {}");
    probe!(
        prototype_key_constructor_1,
        "prototype-key {\"constructor\":1}"
    );
    probe!(
        proto_key_value_proto_x_a_y,
        "proto-key-value {\"__proto__\":\"x\",\"a\":\"y\"}"
    );
    probe!(
        mcp_draft7_ref_definitions_t_path_a,
        "mcp-draft7-ref-definitions {\"t\":{\"path\":\"a\"}}"
    );
    probe!(
        mcp_draft7_ref_definitions_t_path_42,
        "mcp-draft7-ref-definitions {\"t\":{\"path\":42}}"
    );
    probe!(mcp_ref_unresolved_t_1, "mcp-ref-unresolved {\"t\":1}");
    probe!(mcp_ref_unresolved, "mcp-ref-unresolved {}");
    probe!(mcp_ref_external_t_1, "mcp-ref-external {\"t\":1}");
    probe!(
        mcp_nullable_openapi_s_null,
        "mcp-nullable-openapi {\"s\":null}"
    );
    probe!(
        mcp_nullable_openapi_s_x,
        "mcp-nullable-openapi {\"s\":\"x\"}"
    );
    probe!(mcp_draft7_tuple_p_1_a, "mcp-draft7-tuple {\"p\":[1,\"a\"]}");
    probe!(
        mcp_draft7_tuple_p_1_a_3,
        "mcp-draft7-tuple {\"p\":[1,\"a\",3]}"
    );
    probe!(mcp_draft7_tuple_p_1_2, "mcp-draft7-tuple {\"p\":[\"1\",2]}");
    probe!(
        mcp_draft7_ref_sibling_s_abc,
        "mcp-draft7-ref-sibling {\"s\":\"abc\"}"
    );
    probe!(
        mcp_draft4_exclusive_bool_n_0,
        "mcp-draft4-exclusive-bool {\"n\":0}"
    );
    probe!(
        mcp_draft4_exclusive_bool_n_1,
        "mcp-draft4-exclusive-bool {\"n\":1}"
    );
    probe!(mcp_id_draft4_a_x, "mcp-id-draft4 {\"a\":\"x\"}");
    probe!(mcp_bad_pattern_s_y, "mcp-bad-pattern {\"s\":\"y\"}");
    probe!(mcp_invalid_regex_s_y, "mcp-invalid-regex {\"s\":\"y\"}");
    probe!(
        mcp_type_integer_float_0_n_1,
        "mcp-type-integer-float-0 {\"n\":1}"
    );
    probe!(
        mcp_type_integer_float_0_n_1_5,
        "mcp-type-integer-float-0 {\"n\":1.5}"
    );
    probe!(mcp_format_unknown_s_xx, "mcp-format-unknown {\"s\":\"xx\"}");
    probe!(
        mcp_required_null_string_q_null,
        "mcp-required-null-string {\"q\":null}"
    );
    probe!(
        mcp_array_json_string_p_a_b,
        "mcp-array-json-string {\"p\":\"[\\\"a\\\",\\\"b\\\"]\"}"
    );
    probe!(mcp_integer_float_n_3_7, "mcp-integer-float {\"n\":3.7}");
    probe!(
        mcp_integer_float_n_3_7_2,
        "mcp-integer-float {\"n\":\"3.7\"}"
    );
    probe!(mcp_empty_schema_a_1, "mcp-empty-schema {\"a\":1}");
    probe!(
        mcp_type_object_no_props_a_1,
        "mcp-type-object-no-props {\"a\":1}"
    );
    probe!(mcp_boolean_true_prop_a_1, "mcp-boolean-true-prop {\"a\":1}");
    probe!(mcp_boolean_true_prop_b_1, "mcp-boolean-true-prop {\"b\":1}");
    probe!(mcp_huge_enum_e_v4999, "mcp-huge-enum {\"e\":\"v4999\"}");
    probe!(mcp_huge_enum_e_v5000, "mcp-huge-enum {\"e\":\"v5000\"}");
    probe!(oneof_overlap_v_abc, "oneOf-overlap {\"v\":\"abc\"}");
    probe!(
        oneof_overlap_v_abcdefgh,
        "oneOf-overlap {\"v\":\"abcdefgh\"}"
    );
    probe!(oneof_number_integer_v_2, "oneOf-number-integer {\"v\":2}");
    probe!(
        oneof_number_integer_v_2_5,
        "oneOf-number-integer {\"v\":2.5}"
    );
    probe!(
        oneof_objects_open_v_a_x,
        "oneOf-objects-open {\"v\":{\"a\":\"x\"}}"
    );
    probe!(oneof_objects_open_v, "oneOf-objects-open {\"v\":{}}");
    probe!(if_then_else_kind_a, "if-then-else {\"kind\":\"a\"}");
    probe!(if_then_else_kind_b, "if-then-else {\"kind\":\"b\"}");
    probe!(dependentrequired_a_x, "dependentRequired {\"a\":\"x\"}");
    probe!(dependencies_d7_a_x, "dependencies-d7 {\"a\":\"x\"}");
    probe!(propertynames_abc_1, "propertyNames {\"abc\":1}");
    probe!(propertynames_abc_1_2, "propertyNames {\"ABC\":1}");
    probe!(contains_l_a, "contains {\"l\":[\"a\"]}");
    probe!(contains_l_a_1, "contains {\"l\":[\"a\",1]}");
    probe!(not_s_x, "not {\"s\":\"x\"}");
    probe!(not_s_null, "not {\"s\":null}");
    probe!(minproperties_m, "minProperties {\"m\":{}}");
    probe!(
        unevaluatedproperties_a_x,
        "unevaluatedProperties {\"a\":\"x\"}"
    );
    probe!(
        unevaluatedproperties_a_x_b_1,
        "unevaluatedProperties {\"a\":\"x\",\"b\":1}"
    );
    probe!(
        allof_additional_false_a_x,
        "allOf-additional-false {\"a\":\"x\"}"
    );
    probe!(
        allof_additional_false_a_x_b_y,
        "allOf-additional-false {\"a\":\"x\",\"b\":\"y\"}"
    );
    probe!(
        const_object_c_y_2_x_1,
        "const-object {\"c\":{\"y\":2,\"x\":1}}"
    );
    probe!(
        enum_object_e_y_2_x_1,
        "enum-object {\"e\":{\"y\":2,\"x\":1}}"
    );
    probe!(type_array_multi_v_true, "type-array-multi {\"v\":true}");
    probe!(type_array_multi_v_null, "type-array-multi {\"v\":null}");
    probe!(
        nullable_type_array_v_null,
        "nullable-type-array {\"v\":null}"
    );
    probe!(nullable_type_array_v_5, "nullable-type-array {\"v\":5}");
    probe!(
        exclusiveminimum_number_n_0,
        "exclusiveMinimum-number {\"n\":0}"
    );
    probe!(
        exclusiveminimum_number_n_0_2,
        "exclusiveMinimum-number {\"n\":\"0\"}"
    );
    probe!(maxitems_l_1_2, "maxItems {\"l\":[1,2]}");
    probe!(maxitems_l_x, "maxItems {\"l\":\"x\"}");
    probe!(
        discriminator_openapi_p_kind_a_x_1,
        "discriminator-openapi {\"p\":{\"kind\":\"a\",\"x\":\"1\"}}"
    );
    probe!(
        discriminator_openapi_p_kind_b,
        "discriminator-openapi {\"p\":{\"kind\":\"b\"}}"
    );
    probe!(ref_root_defs_a_x, "ref-root-defs {\"a\":\"x\"}");
    probe!(ref_root_defs_a_1, "ref-root-defs {\"a\":1}");
    probe!(ref_root_defs, "ref-root-defs {}");
    probe!(
        ref_recursive_root_v_2_c_v_3_c,
        "ref-recursive {\"root\":{\"v\":\"2\",\"c\":[{\"v\":\"3\",\"c\":[]}]}}"
    );
    probe!(ref_percent_a_x, "ref-percent {\"a\":\"x\"}");
    probe!(ref_percent_a_1, "ref-percent {\"a\":1}");
    probe!(ref_tilde_a_x, "ref-tilde {\"a\":\"x\"}");
    probe!(defs_with_id_a_x, "defs-with-$id {\"a\":\"x\"}");
    probe!(defs_with_id_a_2, "defs-with-$id {\"a\":2}");
    probe!(anyof_null_default_v_null, "anyOf-null-default {\"v\":null}");
    probe!(anyof_null_default, "anyOf-null-default {}");
    probe!(
        format_date_time_lower_d_2024_01_01t00_00_00z,
        "format-date-time-lower {\"d\":\"2024-01-01t00:00:00z\"}"
    );
    probe!(
        format_date_time_lower_d_2024_01_01_00_00_00z,
        "format-date-time-lower {\"d\":\"2024-01-01 00:00:00Z\"}"
    );
    probe!(format_url_u_not_a_url, "format-url {\"u\":\"not a url\"}");
    probe!(
        integer_as_float_1e0_n_1000,
        "integer-as-float-1e0 {\"n\":1000}"
    );
    probe!(required_missing_props, "required-missing-props {}");
    probe!(
        required_missing_props_a_null,
        "required-missing-props {\"a\":null}"
    );
    probe!(
        string_to_number_trim_n_12,
        "string-to-number-trim {\"n\":\" 12 \"}"
    );
    probe!(
        string_to_number_trim_n_0x10,
        "string-to-number-trim {\"n\":\"0x10\"}"
    );
    probe!(
        string_to_number_trim_n_1e3,
        "string-to-number-trim {\"n\":\"1e3\"}"
    );
    probe!(
        string_to_number_trim_n,
        "string-to-number-trim {\"n\":\"\"}"
    );
    probe!(tree_valid, "tree valid");
    probe!(tree_number, "tree number");
    probe!(tree_5, "tree [5]");
    probe!(json_valid, "json valid");
    probe!(json_null, "json null");
    probe!(json_nested_null, "json nested null");
    probe!(filter_valid, "filter valid");
    probe!(filter_bad_leaf, "filter bad leaf");
    probe!(filter_deep_bad, "filter deep bad");
}

mod reviewer_probes_sol {
    use super::*;

    fn tree() -> Value {
        json!({"type":"object","properties":{"t":{"$ref":"#/$defs/Tree"}},"$defs":{"Tree":{"anyOf":[{"type":"string"},{"type":"array","items":{"$ref":"#/$defs/Tree"}}]}}})
    }

    /// `[name, schema, arg, result]` of the case `name`.
    fn sol_case(name: &str) -> (&'static str, Value, Value, &'static str) {
        let cases: Vec<(&'static str, Value, Value, &'static str)> = vec![
            // Type.BigInt and Type.Undefined have no JSON form: arguments convert to them, as TypeBox converted them.
            // js-only: upstream's outcomes are `ok {"n":"42n"}` and `ok {}`. No serde_json::Value is a bigint or
            // undefined, so pi-schema's `bigint` and `undefined` types accept no value (crates/pi-schema/src/checks.rs)
            // and convert nothing (coerce.rs): Rust rejects both arguments.
            (
                "BigInt from a JSON string",
                json!({"type":"object","required":["n"],"properties":{"n":{"type":"bigint"}}}),
                json!({"n":"42"}),
                "REJECT - n: expected bigint, got string",
            ),
            (
                "Undefined from JSON null",
                json!({"type":"object","required":["n"],"properties":{"n":{"type":"undefined"}}}),
                json!({"n":null}),
                "REJECT - n: expected undefined, got null",
            ),
            // TypeBox-only: its additionalProperties also converted declared properties; pi-schema converts only undeclared ones.
            (
                "additionalProperties on declared properties",
                json!({"type":"object","required":["amount","label"],"properties":{"amount":{"type":"number"},"label":{"type":"string"}},"additionalProperties":{"type":"integer"}}),
                json!({"amount":3.5,"label":"7"}),
                "ok {\"amount\":3.5,\"label\":\"7\"}",
            ),
            // TypeBox-only: property names are names, not regular expressions.
            (
                "property names are not patterns",
                json!({"type":"object","required":["a.b","axb"],"properties":{"a.b":{"type":"integer"},"axb":{"type":"string"}}}),
                json!({"a.b":"4","axb":"5.8"}),
                "ok {\"a.b\":4,\"axb\":\"5.8\"}",
            ),
            // TypeBox-only: Refine runs only in TypeBox's own validator.
            (
                "Refine is not run",
                json!({"type":"object","required":["mode"],"properties":{"mode":{"type":"string"}}}),
                json!({"mode":"unsafe"}),
                "ok {\"mode\":\"unsafe\"}",
            ),
            (
                "scalar-or-array that refers to itself",
                json!({"type":"object","properties":{"value":{"anyOf":[{"type":"number"},{"type":"array","items":{"$ref":"#/properties/value"}}]}},"required":["value"]}),
                json!({"value":"42"}),
                "ok {\"value\":42}",
            ),
            (
                "StringEnum with an empty member from null",
                json!({"type":"object","required":["mode"],"properties":{"mode":{"type":"string","enum":["","x"]}}}),
                json!({"mode":null}),
                "ok {\"mode\":\"\"}",
            ),
            (
                "Cyclic with named local definitions",
                json!({"type":"object","required":["node"],"properties":{"node":{"$defs":{"Node":{"type":"object","required":["n"],"properties":{"n":{"type":"number"},"next":{"$ref":"Node"}},"$id":"Node"}},"$ref":"Node"}}}),
                json!({"node":{"n":1}}),
                "ok {\"node\":{\"n\":1}}",
            ),
            // (Rust: a Rust string has no unpaired surrogate. The case takes U+FFFD, which a lone surrogate becomes in
            // UTF-8, so the string has the same two characters.)
            (
                "unpaired high surrogate, minLength 2",
                json!({"type":"object","required":["s"],"properties":{"s":{"type":"string","minLength":2}}}),
                json!({"s":"\u{FFFD}A"}),
                "ok {\"s\":\"\u{FFFD}A\"}",
            ),
            (
                "unpaired high surrogate, maxLength 1",
                json!({"type":"object","required":["s"],"properties":{"s":{"type":"string","maxLength":1}}}),
                json!({"s":"\u{FFFD}A"}),
                "REJECT - s: expected at most 1 characters",
            ),
            (
                "integer from a string",
                json!({"type":"object","required":["n"],"properties":{"n":{"type":"integer"}}}),
                json!({"n":"42"}),
                "ok {\"n\":42}",
            ),
            (
                "recursive union with a value no branch converts",
                tree(),
                json!({"t":{}}),
                "REJECT - t: expected string, got object",
            ),
        ];
        cases
            .into_iter()
            .find(|(case, ..)| *case == name)
            .expect("a case of this name")
    }

    /// `it(name, ...)` for the case `name`.
    macro_rules! sol {
        ($test:ident, $name:expr) => {
            #[test]
            fn $test() {
                let (name, schema, arg, result) = sol_case($name);
                assert_eq!(outcome(name, &schema, &arg), result);
            }
        };
    }

    sol!(bigint_from_a_json_string, "BigInt from a JSON string");
    sol!(undefined_from_json_null, "Undefined from JSON null");
    sol!(
        additionalproperties_on_declared_properties,
        "additionalProperties on declared properties"
    );
    sol!(
        property_names_are_not_patterns,
        "property names are not patterns"
    );
    sol!(refine_is_not_run, "Refine is not run");
    sol!(
        scalar_or_array_that_refers_to_itself,
        "scalar-or-array that refers to itself"
    );
    sol!(
        stringenum_with_an_empty_member_from_null,
        "StringEnum with an empty member from null"
    );
    sol!(
        cyclic_with_named_local_definitions,
        "Cyclic with named local definitions"
    );
    sol!(
        unpaired_high_surrogate_minlength_2,
        "unpaired high surrogate, minLength 2"
    );
    sol!(
        unpaired_high_surrogate_maxlength_1,
        "unpaired high surrogate, maxLength 1"
    );
    sol!(integer_from_a_string, "integer from a string");
    sol!(
        recursive_union_with_a_value_no_branch_converts,
        "recursive union with a value no branch converts"
    );

    #[test]
    fn accepts_the_last_member_of_a_10_000_value_enum() {
        let values: Vec<String> = (0..10_000).map(|i| format!("member{i}")).collect();
        let schema = json!({ "type": "object", "properties": { "choice": { "type": "string", "enum": values } }, "required": ["choice"] });
        assert_eq!(
            outcome("enum", &schema, &json!({ "choice": "member9999" })),
            r#"ok {"choice":"member9999"}"#
        );
        let first = pi_js::stringify(&json!(values[..20]));
        assert_eq!(
            outcome("enum", &schema, &json!({ "choice": "x" })),
            format!(
                "REJECT - choice: expected one of {}, ... and 9980 more]",
                &first[..first.len() - 1]
            )
        );
    }

    // skip: keeps the validator of a schema object, as before, also when the schema is changed later: js-only: upstream caches validators by schema object identity (a WeakMap), so changing the object in place keeps the old validator; a Rust tool's schema is a value with no identity, and validation.rs caches by its JSON text
}

mod reviewer_probes_round_2 {
    use super::*;

    fn item() -> Value {
        json!({ "type": "object", "properties": { "n": { "type": "integer", "minimum": 1 } } })
    }

    fn nested() -> Vec<Case> {
        vec![
            Case {
                name: "declared",
                schema: json!({ "type": "object", "properties": { "entry": item() } }),
                args: vec![json!({ "entry": { "n": null } })],
            },
            Case {
                name: "additional",
                schema: json!({ "type": "object", "additionalProperties": item() }),
                args: vec![json!({ "entry": { "n": null } })],
            },
            Case {
                name: "pattern",
                schema: json!({ "type": "object", "patternProperties": { "^entry$": item() }, "additionalProperties": false }),
                args: vec![json!({ "entry": { "n": null } })],
            },
        ]
    }

    /// `drops an optional null inside ${name} property values`.
    fn drops_an_optional_null_inside(name: &str) {
        let Case { name, schema, args } = nested()
            .into_iter()
            .find(|case| case.name == name)
            .expect("a case of this name");
        assert_eq!(outcome(name, &schema, &args[0]), r#"ok {"entry":{}}"#);
    }

    #[test]
    fn drops_an_optional_null_inside_declared_property_values() {
        drops_an_optional_null_inside("declared");
    }

    #[test]
    fn drops_an_optional_null_inside_additional_property_values() {
        drops_an_optional_null_inside("additional");
    }

    #[test]
    fn drops_an_optional_null_inside_pattern_property_values() {
        drops_an_optional_null_inside("pattern");
    }

    /// `converts a ${keyword} branch together with the node's sibling properties`.
    fn converts_a_branch_together_with_the_node_s_sibling_properties(keyword: &str) {
        let mut schema = json!({
            "type": "object",
            "properties": { "c": { "type": "integer" } },
            "required": ["c"],
        });
        // The keyword comes second, as in upstream's object literal.
        let mut object = serde_json::Map::new();
        object.insert("type".to_owned(), json!("object"));
        object.insert(
            keyword.to_owned(),
            json!([
                { "type": "object", "properties": { "a": { "type": "array", "items": { "type": "integer" } } }, "required": ["a"] },
                { "type": "object", "properties": { "b": { "type": "boolean" } }, "required": ["b"] },
            ]),
        );
        object.extend(
            schema
                .as_object_mut()
                .expect("an object")
                .clone()
                .into_iter()
                .skip(1),
        );
        schema = Value::Object(object);
        assert_eq!(
            outcome(keyword, &schema, &json!({ "a": "3", "c": "2" })),
            r#"ok {"a":[3],"c":2}"#
        );
    }

    #[test]
    fn converts_a_anyof_branch_together_with_the_node_s_sibling_properties() {
        converts_a_branch_together_with_the_node_s_sibling_properties("anyOf");
    }

    #[test]
    fn converts_a_oneof_branch_together_with_the_node_s_sibling_properties() {
        converts_a_branch_together_with_the_node_s_sibling_properties("oneOf");
    }

    #[test]
    fn rejects_a_deep_value_every_branch_of_a_recursive_object_union_rejects_without_exponential_work()
     {
        let s = json!({
            "anyOf": [
                { "type": "object", "additionalProperties": { "$ref": "#/$defs/S" }, "required": ["a"] },
                { "type": "object", "additionalProperties": { "$ref": "#/$defs/S" }, "required": ["b"] },
            ],
        });
        let schema = json!({ "type": "object", "properties": { "s": { "$ref": "#/$defs/S" } }, "$defs": { "S": s } });
        let mut value = json!({ "x": 1 });
        for _ in 0..40 {
            value = json!({ "c": value });
        }
        assert_eq!(
            outcome("deep", &schema, &json!({ "s": value })),
            "REJECT - s.a: missing"
        );
    }
}
