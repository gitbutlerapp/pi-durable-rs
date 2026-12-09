//! - Functions that take `Pick<CodemodeTool, ...>` take a `CodemodeToolDeclaration`, the tool's fields without
//!   `execute`. `CodemodeToolDeclaration::from(&tool)` makes one from a `CodemodeTool`.
//! - Lengths (`maxChars`, the 80 character tag limit) are UTF-16 code units, and property names sort by UTF-16 code
//!   units, as JavaScript's `.length` and `Array.prototype.sort` do.

use std::cmp::Ordering;
use std::collections::HashSet;

use pi_durable_rs_js::{number_to_string, stringify, utf16_len};
use serde_json::{Map, Value};

pub use crate::identifier::to_codemode_identifier;
use crate::types::{CodemodeJsonSchema, CodemodeTool};

const INDENT: &str = "  ";
/// Largest rendered input type, in characters, before it becomes `unknown`.
pub const DEFAULT_INPUT_SCHEMA_MAX_CHARS: usize = 16_000;
/// Local `$ref` expansions per rendered schema, so shared definitions cannot blow up the output.
const MAX_REF_EXPANSIONS: usize = 32;
/// JSON Schema keywords with a number or string value shown as `@keyword value` property tags.
const TAG_KEYWORDS: [&str; 11] = [
    "minimum",
    "exclusiveMinimum",
    "maximum",
    "exclusiveMaximum",
    "multipleOf",
    "minLength",
    "maxLength",
    "pattern",
    "format",
    "minItems",
    "maxItems",
];
/// Tag keywords whose values all hold at once, so only the largest (lower) or smallest (upper) matters.
const LOWER_BOUNDS: [&str; 4] = ["minimum", "exclusiveMinimum", "minLength", "minItems"];
const UPPER_BOUNDS: [&str; 4] = ["maximum", "exclusiveMaximum", "maxLength", "maxItems"];
/// Longest property tag; longer ones (large defaults, long patterns) are left out.
const MAX_TAG_CHARS: usize = 80;

/// Characters that end a `//` comment.
fn is_line_terminator(c: char) -> bool {
    matches!(c, '\r' | '\n' | '\u{2028}' | '\u{2029}')
}

/// `IDENTIFIER`: `/^[A-Za-z_$][A-Za-z0-9_$]*$/`.
pub(crate) fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_' || first == '$')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// The fields of a `CodemodeTool` that declarations render.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct CodemodeToolDeclaration<'a> {
    pub name: &'a str,
    pub description: Option<&'a str>,
    pub input_schema: Option<&'a CodemodeJsonSchema>,
    pub output_schema: Option<&'a CodemodeJsonSchema>,
}

impl<'a> From<&'a CodemodeTool> for CodemodeToolDeclaration<'a> {
    fn from(tool: &'a CodemodeTool) -> CodemodeToolDeclaration<'a> {
        CodemodeToolDeclaration {
            name: &tool.name,
            description: tool.description.as_deref(),
            input_schema: tool.input_schema.as_ref(),
            output_schema: tool.output_schema.as_ref(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RenderDeclarationsOptions<'a> {
    pub tools: &'a [CodemodeTool],
    pub globals: &'a [CodemodeTool],
}

/// Render TypeScript declarations for the script-visible API. Tools become members of
/// `declare const tools`, globals become `declare function` statements, and `ns.member` globals
/// members of `declare const ns`. Descriptions become doc comments; schemas become types.
pub fn render_declarations(options: RenderDeclarationsOptions<'_>) -> String {
    let mut sections: Vec<String> = Vec::new();
    let tools = options.tools;
    if !tools.is_empty() {
        let members: Vec<String> = tools
            .iter()
            .map(|tool| {
                format!(
                    "{}{INDENT}{}",
                    doc_comment(tool.description.as_deref(), INDENT),
                    render_tool_signature(
                        &CodemodeToolDeclaration::from(tool),
                        RenderToolSignatureOptions::default()
                    )
                )
            })
            .collect();
        sections.push(format!(
            "declare const tools: {{\n{}\n}};",
            members.join("\n")
        ));
    }
    let mut namespaces: Vec<(&str, Vec<String>)> = Vec::new();
    for global in options.globals {
        let Some(dot) = global.name.find('.') else {
            sections.push(render_global(
                &format!("declare function {}", global.name),
                global,
                "",
            ));
            continue;
        };
        let namespace = &global.name[..dot];
        let member = render_global(&global.name[dot + 1..], global, INDENT);
        match namespaces.iter_mut().find(|(name, _)| *name == namespace) {
            Some((_, members)) => members.push(member),
            None => namespaces.push((namespace, Vec::from([member]))),
        }
    }
    for (namespace, members) in namespaces {
        sections.push(format!(
            "declare const {namespace}: {{\n{}\n}};",
            members.join("\n")
        ));
    }
    sections.join("\n\n")
}

/// Options of `render_tool_signature` and `render_tool_sample`.
#[derive(Debug, Clone, Copy, Default)]
pub struct RenderToolSignatureOptions {
    pub input_max_chars: Option<usize>,
}

/// One tool as a member of the `tools` object: `name(args: T): Promise<R>;` with the
/// name as the identifier scripts use. Input types longer than `input_max_chars` render as `unknown`.
pub fn render_tool_signature(
    tool: &CodemodeToolDeclaration<'_>,
    options: RenderToolSignatureOptions,
) -> String {
    let input = match tool.input_schema {
        None => "unknown".to_owned(),
        Some(schema) => schema_to_type(
            schema,
            SchemaToTypeOptions {
                max_chars: Some(
                    options
                        .input_max_chars
                        .unwrap_or(DEFAULT_INPUT_SCHEMA_MAX_CHARS),
                ),
            },
        ),
    };
    format!(
        "{}(args: {input}): Promise<{}>;",
        to_codemode_identifier(tool.name),
        render_tool_output_type(tool.output_schema)
    )
}

/// A tool's sample: the description followed by the tool's declaration. Used for tool
/// listings and `ALL_TOOLS` entries.
pub fn render_tool_sample(
    tool: &CodemodeToolDeclaration<'_>,
    options: RenderToolSignatureOptions,
) -> String {
    let declaration = format!(
        "declare const tools: {{ {} }};",
        render_tool_signature(tool, options)
    );
    format!(
        "{}\n\ncodemode tool declaration:\n```ts\n{declaration}\n```",
        tool.description.map_or("", pi_durable_rs_js::trim)
    )
}

/// The type a tool call resolves to: the output schema's type, and `unknown` without a schema.
pub fn render_tool_output_type(schema: Option<&CodemodeJsonSchema>) -> String {
    match schema {
        None => "unknown".to_owned(),
        Some(schema) => schema_to_type(schema, SchemaToTypeOptions::default()),
    }
}

/// What a call of tool `name` resolves to, in one line, or `None` for a string (a tool's text output, which hosts tell
/// the model is the default): the field names of an object (`{ output, exit_code, full_output_path? }`, with
/// object-typed fields one level deep and the values of `const` fields), the field names of each object in a union,
/// the rendered type when it fits on one line, or a pointer to `api()` for anything longer. The full type of a large
/// schema would otherwise be sent with every request (#11501).
pub fn describe_tool_output(name: &str, schema: Option<&CodemodeJsonSchema>) -> Option<String> {
    let rendered = render_tool_output_type(schema);
    if rendered == "string" {
        return None;
    }
    let fields = schema.and_then(|schema| {
        describe_fields(schema, schema, 1).or_else(|| describe_union_fields(schema, schema))
    });
    if let Some(fields) = fields {
        return Some(format!("`{fields}`"));
    }
    if !rendered.contains('\n') {
        return Some(format!("`{rendered}`"));
    }
    Some(format!(
        "a value; `await api({})` shows its type",
        stringify(&Value::String(name.to_owned()))
    ))
}

/// The field names of an object schema, `{ output, exit_code, full_output_path? }`, with the fields of object-typed
/// fields `depth` levels deep: `{ content, structuredContent?: { results } }`, and the value of `const` fields:
/// `{ action: "start", id }`. `None` for other schemas. Local `$ref`s resolve against `root`.
fn describe_fields(schema: &Value, root: &CodemodeJsonSchema, depth: usize) -> Option<String> {
    let Value::Object(resolved) = follow_ref(schema, root) else {
        return None;
    };
    if resolved.get("type").and_then(Value::as_str) != Some("object") {
        return None;
    }
    let properties: Vec<(String, &Value)> = match resolved.get("properties") {
        Some(Value::Object(properties)) => pi_durable_rs_js::object_entries(properties)
            .into_iter()
            .map(|(name, field)| (name.clone(), field))
            .collect(),
        // `Object.entries` of an array: its indices.
        Some(Value::Array(items)) => items
            .iter()
            .enumerate()
            .map(|(index, field)| (index.to_string(), field))
            .collect(),
        _ => return None,
    };
    let required: Vec<&str> = match resolved.get("required") {
        Some(Value::Array(names)) => names.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let fields: Vec<String> = properties
        .into_iter()
        .map(|(name, field)| {
            let const_value = match follow_ref(field, root) {
                Value::Object(field) => field.get("const"),
                _ => None,
            };
            let nested = match const_value {
                Some(value) => Some(stringify(value)),
                None if depth > 0 => describe_fields(field, root, depth - 1),
                None => None,
            };
            let optional = if required.contains(&name.as_str()) {
                ""
            } else {
                "?"
            };
            match nested {
                Some(nested) => format!("{name}{optional}: {nested}"),
                None => format!("{name}{optional}"),
            }
        })
        .collect();
    Some(format!("{{ {} }}", fields.join(", ")))
}

/// The field names of each variant of an `anyOf`/`oneOf` whose variants are all objects, joined by `|`.
fn describe_union_fields(schema: &Value, root: &CodemodeJsonSchema) -> Option<String> {
    let Value::Object(resolved) = follow_ref(schema, root) else {
        return None;
    };
    // `anyOf ?? oneOf`: a null `anyOf` falls through too.
    let variants = match resolved.get("anyOf") {
        None | Some(Value::Null) => resolved.get("oneOf"),
        any_of => any_of,
    };
    let Some(Value::Array(variants)) = variants else {
        return None;
    };
    if variants.is_empty() {
        return None;
    }
    let described = variants
        .iter()
        .map(|variant| describe_fields(variant, root, 0))
        .collect::<Option<Vec<String>>>()?;
    Some(described.join(" | "))
}

/// The subschema the local `$ref` chain of `schema` names in `root`, so MCP output schemas that put their models in
/// `$defs` still show field names. Remote, missing, and cyclic references stop at the schema holding them.
fn follow_ref<'a>(schema: &'a Value, root: &'a CodemodeJsonSchema) -> &'a Value {
    let mut seen: HashSet<*const Value> = HashSet::new();
    let mut current = schema;
    while let Value::Object(object) = current
        && !seen.contains(&std::ptr::from_ref(current))
    {
        let Some(Value::String(r#ref)) = object.get("$ref") else {
            break;
        };
        let Some(target) = resolve_schema_ref(r#ref, root) else {
            break;
        };
        seen.insert(std::ptr::from_ref(current));
        current = target;
    }
    current
}

fn render_global(head: &str, global: &CodemodeTool, indent: &str) -> String {
    if let Some(signature) = &global.signature {
        return format!(
            "{}{indent}{head}{signature};",
            doc_comment(global.description.as_deref(), indent)
        );
    }
    let input = global.input_schema.as_ref().map_or_else(
        || "unknown".to_owned(),
        |schema| schema_to_type(schema, SchemaToTypeOptions::default()),
    );
    let output = global.output_schema.as_ref().map_or_else(
        || "unknown".to_owned(),
        |schema| schema_to_type(schema, SchemaToTypeOptions::default()),
    );
    format!(
        "{}{indent}{head}(args: {input}): Promise<{output}>;",
        doc_comment(global.description.as_deref(), indent)
    )
}

fn doc_comment(description: Option<&str>, indent: &str) -> String {
    let text = description.map_or("", pi_durable_rs_js::trim);
    if text.is_empty() {
        return String::new();
    }
    let escaped = text.replace("*/", "*\\/");
    // `split(/\r?\n/)`: a `\r` before a `\n` goes with it.
    let last = escaped.matches('\n').count();
    let lines: Vec<&str> = escaped
        .split('\n')
        .enumerate()
        .map(|(index, line)| {
            if index == last {
                line
            } else {
                line.strip_suffix('\r').unwrap_or(line)
            }
        })
        .collect();
    if lines.len() == 1 {
        return format!("{indent}/** {} */\n", lines[0]);
    }
    let body: Vec<String> = lines
        .iter()
        .map(|line| {
            if line.is_empty() {
                format!("{indent} *")
            } else {
                format!("{indent} * {line}")
            }
        })
        .collect();
    format!("{indent}/**\n{}\n{indent} */\n", body.join("\n"))
}

fn property_key(name: &str) -> String {
    if is_identifier(name) {
        name.to_owned()
    } else {
        stringify(&Value::String(name.to_owned()))
    }
}

fn union(types: Vec<String>) -> String {
    let mut unique: Vec<String> = Vec::new();
    for entry in types {
        if !unique.contains(&entry) {
            unique.push(entry);
        }
    }
    if unique.iter().any(|entry| entry == "unknown") {
        return "unknown".to_owned();
    }
    if unique.is_empty() {
        "never".to_owned()
    } else {
        unique.join(" | ")
    }
}

/// Options of `schema_to_type`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SchemaToTypeOptions {
    pub max_chars: Option<usize>,
}

/// Convert a JSON Schema to a TypeScript type expression: objects on one line (`{ a: string; b?: number; }`) with
/// properties sorted by name, or one property per line with `//` comments when a property has a description or
/// constraints the type cannot express (`// @integer @minimum 1 @default 20`); `Array<T>` for arrays. Local
/// references (`#/$defs/...`, `#/definitions/...`) resolve against `schema`; recursive and remote references
/// render as `unknown`. A result longer than `max_chars` is rendered again without the constraint tags,
/// and renders as `unknown` if it is still too long.
pub fn schema_to_type(schema: &CodemodeJsonSchema, options: SchemaToTypeOptions) -> String {
    let render = |tags: bool| {
        to_type(
            schema,
            &mut SchemaContext {
                root: schema,
                resolving: HashSet::new(),
                expansions: 0,
                tags,
            },
        )
    };
    let r#type = render(true);
    let Some(max_chars) = options.max_chars else {
        return r#type;
    };
    if utf16_len(&r#type) <= max_chars {
        return r#type;
    }
    let untagged = render(false);
    if utf16_len(&untagged) <= max_chars {
        untagged
    } else {
        "unknown".to_owned()
    }
}

struct SchemaContext<'a> {
    root: &'a CodemodeJsonSchema,
    /// References being expanded on the current path, to stop at recursive types.
    resolving: HashSet<String>,
    expansions: usize,
    /// Whether property comments include constraint tags.
    tags: bool,
}

/// `decodeURIComponent`: `None` for a malformed escape or escapes that are not UTF-8.
fn decode_uri_component(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = segment.get(index + 1..index + 3)?;
            if !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return None;
            }
            out.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The subschema a local `$ref` (`#`, `#/$defs/Item`) names in `root`, or `None` for remote references and
/// references that name nothing. Pointer segments are URI-decoded and JSON Pointer unescaped (`~1` is `/`, `~0` is
/// `~`).
pub fn resolve_schema_ref<'a>(r#ref: &str, root: &'a Value) -> Option<&'a CodemodeJsonSchema> {
    if r#ref != "#" && !r#ref.starts_with("#/") {
        return None;
    }
    let mut current = root;
    let path = r#ref.get(2..).unwrap_or("");
    for segment in path.split('/').filter(|segment| !segment.is_empty()) {
        // Schemas come from tools and MCP servers: a malformed escape names nothing instead of failing the caller.
        let decoded = decode_uri_component(segment)?;
        let key = decoded.replace("~1", "/").replace("~0", "~");
        let Value::Object(object) = current else {
            return None;
        };
        current = object.get(&key)?;
    }
    match current {
        Value::Bool(_) | Value::Object(_) => Some(current),
        Value::Null | Value::Number(_) | Value::String(_) | Value::Array(_) => None,
    }
}

fn to_type(schema: &CodemodeJsonSchema, context: &mut SchemaContext<'_>) -> String {
    let schema = match schema {
        Value::Bool(true) => return "unknown".to_owned(),
        Value::Bool(false) => return "never".to_owned(),
        Value::Null | Value::Number(_) | Value::String(_) | Value::Array(_) => {
            return "unknown".to_owned();
        }
        Value::Object(schema) => schema,
    };
    if let Some(Value::String(r#ref)) = schema.get("$ref") {
        if context.resolving.contains(r#ref) || context.expansions >= MAX_REF_EXPANSIONS {
            return "unknown".to_owned();
        }
        let Some(target) = resolve_schema_ref(r#ref, context.root) else {
            return "unknown".to_owned();
        };
        context.expansions += 1;
        context.resolving.insert(r#ref.clone());
        let result = to_type(target, context);
        context.resolving.remove(r#ref);
        return result;
    }

    if let Some(value) = schema.get("const") {
        return stringify(value);
    }
    if let Some(Value::Array(values)) = schema.get("enum") {
        return union(values.iter().map(stringify).collect());
    }

    let variants = match (schema.get("anyOf"), schema.get("oneOf")) {
        (Some(Value::Array(variants)), _) | (_, Some(Value::Array(variants))) => Some(variants),
        _ => None,
    };
    if let Some(variants) = variants {
        return union(
            variants
                .iter()
                .map(|variant| to_type(variant, context))
                .collect(),
        );
    }
    if let Some(Value::Array(parts)) = schema.get("allOf") {
        let parts: Vec<String> = parts
            .iter()
            .map(|part| to_type(part, context))
            .filter(|part| part != "unknown")
            .collect();
        if parts.is_empty() {
            return "unknown".to_owned();
        }
        return parts
            .iter()
            .map(|part| {
                if part.contains(" | ") {
                    format!("({part})")
                } else {
                    part.clone()
                }
            })
            .collect::<Vec<String>>()
            .join(" & ");
    }

    match schema.get("type") {
        Some(Value::Array(types)) => union(
            types
                .iter()
                .map(|entry| {
                    let mut variant = schema.clone();
                    variant.insert("type".to_owned(), entry.clone());
                    to_type(&Value::Object(variant), context)
                })
                .collect(),
        ),
        Some(Value::String(r#type)) => match r#type.as_str() {
            "string" => "string".to_owned(),
            "number" | "integer" => "number".to_owned(),
            "boolean" => "boolean".to_owned(),
            "null" => "null".to_owned(),
            "array" => array_type(schema, context),
            "object" => object_type(schema, context),
            _ => "unknown".to_owned(),
        },
        None => {
            if schema.contains_key("properties")
                || schema.contains_key("additionalProperties")
                || schema.contains_key("required")
            {
                return object_type(schema, context);
            }
            if schema.contains_key("items") || schema.contains_key("prefixItems") {
                return array_type(schema, context);
            }
            "unknown".to_owned()
        }
        Some(Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_)) => {
            "unknown".to_owned()
        }
    }
}

fn array_type(schema: &Map<String, Value>, context: &mut SchemaContext<'_>) -> String {
    let items = schema.get("items");
    if let Some(items) = items
        && !items.is_array()
    {
        return format!("Array<{}>", to_type(items, context));
    }
    let tuple: &[Value] = match (schema.get("prefixItems"), items) {
        (Some(Value::Array(tuple)), _) | (_, Some(Value::Array(tuple))) => tuple,
        _ => &[],
    };
    if !tuple.is_empty() {
        let items: Vec<String> = tuple.iter().map(|item| to_type(item, context)).collect();
        return format!("[{}]", items.join(", "));
    }
    "unknown[]".to_owned()
}

fn description_of(property: &Value) -> &str {
    match property.get("description") {
        Some(Value::String(description)) if property.is_object() => {
            pi_durable_rs_js::trim(description)
        }
        _ => "",
    }
}

/// `schema[keyword]` of one of the schemas `constraint_tags` reads, with draft-04 and OpenAPI 3.0 boolean exclusive
/// bounds turned into numeric ones: `{ minimum: 0, exclusiveMinimum: true }` reads as `{ exclusiveMinimum: 0 }`.
fn constraint<'a>(schema: &'a Map<String, Value>, keyword: &str) -> Option<&'a Value> {
    let exclusive_minimum = schema.get("exclusiveMinimum") == Some(&Value::Bool(true));
    let exclusive_maximum = schema.get("exclusiveMaximum") == Some(&Value::Bool(true));
    match keyword {
        "minimum" if exclusive_minimum => None,
        "exclusiveMinimum" if exclusive_minimum => schema.get("minimum"),
        "maximum" if exclusive_maximum => None,
        "exclusiveMaximum" if exclusive_maximum => schema.get("maximum"),
        _ => schema.get(keyword),
    }
}

fn is_integer(r#type: Option<&Value>) -> bool {
    match r#type {
        Some(Value::String(r#type)) => r#type == "integer",
        Some(Value::Array(types)) => types.iter().any(|entry| entry.as_str() == Some("integer")),
        Some(Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_)) | None => false,
    }
}

/// `\uXXXX` for each line terminator, so a tag stays on its comment line.
fn escape_line_terminators(tag: &str) -> String {
    let mut out = String::with_capacity(tag.len());
    for c in tag.chars() {
        if is_line_terminator(c) {
            out.push_str(&format!("\\u{:04x}", u32::from(c)));
        } else {
            out.push(c);
        }
    }
    out
}

/// Constraints of a property that its TypeScript type cannot express, as JSDoc-style tags:
/// `@integer @minimum 1 @maximum 100 @default 20`. Empty when there are none.
fn constraint_tags(schema: &Value) -> String {
    let Value::Object(property) = schema else {
        return String::new();
    };
    // Optional fields such as Pydantic's `int | None` keep their constraints in the non-null branch.
    // The branch's constraints apply together with the property's, so both are read.
    let variants = match property.get("anyOf") {
        Some(Value::Array(variants)) => Some(variants),
        _ => match property.get("oneOf") {
            Some(Value::Array(variants)) => Some(variants),
            _ => None,
        },
    };
    let non_null: Vec<&Value> = variants.map_or_else(Vec::new, |variants| {
        variants
            .iter()
            .filter(|variant| {
                !(variant.is_object() && variant.get("type") == Some(&Value::from("null")))
            })
            .collect()
    });
    let mut schemas: Vec<&Map<String, Value>> = Vec::from([property]);
    if let [Value::Object(branch)] = non_null.as_slice() {
        schemas.push(branch);
    }

    let mut tags: Vec<String> = Vec::new();
    if schemas.iter().any(|schema| is_integer(schema.get("type"))) {
        tags.push("@integer".to_owned());
    }
    for keyword in TAG_KEYWORDS {
        let values: Vec<Option<&Value>> = schemas
            .iter()
            .map(|schema| constraint(schema, keyword))
            .collect();
        let lower = LOWER_BOUNDS.contains(&keyword);
        if lower || UPPER_BOUNDS.contains(&keyword) {
            let numbers: Vec<f64> = values
                .iter()
                .filter_map(|value| value.and_then(Value::as_f64))
                .collect();
            let Some(first) = numbers.first() else {
                continue;
            };
            let bound = numbers.iter().fold(*first, |bound, number| {
                if lower {
                    bound.max(*number)
                } else {
                    bound.min(*number)
                }
            });
            tags.push(format!("@{keyword} {}", number_to_string(bound)));
            continue;
        }
        let mut seen: Vec<&Value> = Vec::new();
        for value in values.into_iter().flatten() {
            if seen.iter().any(|seen| same_value(seen, value)) {
                continue;
            }
            seen.push(value);
            match value {
                Value::Number(number) => {
                    tags.push(format!(
                        "@{keyword} {}",
                        number_to_string(number.as_f64().unwrap_or(f64::NAN))
                    ));
                }
                Value::String(text) => tags.push(format!("@{keyword} {text}")),
                Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => {}
            }
        }
    }
    if schemas
        .iter()
        .any(|schema| schema.get("uniqueItems") == Some(&Value::Bool(true)))
    {
        tags.push("@uniqueItems".to_owned());
    }
    // Annotations, unlike constraints, come from the property itself.
    if let Some(default) = property.get("default")
        && !default.is_null()
    {
        tags.push(format!("@default {}", stringify(default)));
    }
    if property.get("deprecated") == Some(&Value::Bool(true)) {
        tags.push("@deprecated".to_owned());
    }
    tags.iter()
        .filter(|tag| utf16_len(tag) <= MAX_TAG_CHARS)
        .map(|tag| escape_line_terminators(tag))
        .collect::<Vec<String>>()
        .join(" ")
}

/// Whether a `Set` holds `a` and `b` as one entry: equal numbers or strings. Objects and arrays from different
/// places are different entries in JavaScript; the tags skip them anyway.
fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        _ => false,
    }
}

/// `Array.prototype.sort`'s default order: UTF-16 code units.
fn compare_utf16(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

fn object_type(schema: &Map<String, Value>, context: &mut SchemaContext<'_>) -> String {
    let empty = Map::new();
    let properties = match schema.get("properties") {
        Some(Value::Object(properties)) => properties,
        _ => &empty,
    };
    let required: Vec<&str> = match schema.get("required") {
        Some(Value::Array(required)) => required.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let mut names: Vec<&String> = properties.keys().collect();
    names.sort_by(|a, b| compare_utf16(a, b));
    let mut members: Vec<String> = names
        .iter()
        .map(|name| {
            let optional = if required.contains(&name.as_str()) {
                ""
            } else {
                "?"
            };
            format!(
                "{}{optional}: {};",
                property_key(name),
                to_type(&properties[name.as_str()], context)
            )
        })
        .collect();
    match schema.get("additionalProperties") {
        Some(Value::Bool(false)) => {}
        Some(additional) => {
            let r#type = if additional == &Value::Bool(true) {
                "unknown".to_owned()
            } else {
                to_type(additional, context)
            };
            members.push(format!("[key: string]: {type};"));
        }
        None => {
            if names.is_empty() {
                members.push("[key: string]: unknown;".to_owned());
            }
        }
    }
    if members.is_empty() {
        return "{}".to_owned();
    }
    let comments: Vec<Vec<String>> = names
        .iter()
        .map(|name| {
            let property = &properties[name.as_str()];
            let mut lines: Vec<String> = description_of(property)
                .split(is_line_terminator)
                .map(pi_durable_rs_js::trim)
                .filter(|line| !line.is_empty())
                .map(str::to_owned)
                .collect();
            let tags = if context.tags {
                constraint_tags(property)
            } else {
                String::new()
            };
            if !tags.is_empty() {
                lines.push(tags);
            }
            lines
        })
        .collect();
    if comments.iter().all(Vec::is_empty) {
        return format!("{{ {} }}", members.join(" "));
    }

    let mut lines: Vec<String> = Vec::from(["{".to_owned()]);
    for (index, comment) in comments.iter().enumerate() {
        for line in comment {
            lines.push(format!("{INDENT}// {line}"));
        }
        lines.push(format!(
            "{INDENT}{}",
            members[index].replace('\n', &format!("\n{INDENT}"))
        ));
    }
    for member in &members[names.len()..] {
        lines.push(format!("{INDENT}{member}"));
    }
    lines.push("}".to_owned());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{SchemaToTypeOptions, decode_uri_component, schema_to_type};

    #[test]
    fn decodes_uri_components_as_javascript_does() {
        assert_eq!(decode_uri_component("e%20f").as_deref(), Some("e f"));
        assert_eq!(decode_uri_component("%C3%A9").as_deref(), Some("é"));
        assert_eq!(decode_uri_component("%E0%A4%A"), None);
        assert_eq!(decode_uri_component("%zz"), None);
        assert_eq!(decode_uri_component("%ED%A0%80"), None);
    }

    #[test]
    fn sorts_property_names_by_utf16_code_units() {
        let schema = json!({ "type": "object", "properties": { "\u{ff61}": {}, "\u{1f600}": {} }, "required": ["\u{ff61}", "\u{1f600}"] });
        assert_eq!(
            schema_to_type(&schema, SchemaToTypeOptions::default()),
            "{ \"\u{1f600}\": unknown; \"\u{ff61}\": unknown; }"
        );
    }
}
