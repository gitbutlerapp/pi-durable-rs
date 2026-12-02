//! Port of packages/durable/src/codemode/models.ts at upstream 0b251093e.
//!
//! `models.*` for code mode scripts, copied from the coding agent's code mode: the model catalog, and classifier and
//! image model calls.
//!
//! The catalog functions are host globals, journaled like any global. `models.classify()` and `models.generateImages()`
//! are paid effects, so each runs as an internal tool (`callers: ["tools"]`, a reserved name, hidden from scripts'
//! tool listings): a nested durable call with its own task, live row, abort, usage accounting, and replay policy. The
//! code mode tool turns a script's call of the global into a call of that tool.
//!
//! Deviations from upstream:
//! - `MODEL_CALLS` is a list of `(global, tool)` pairs with [`model_call_tool`] as its lookup.
//! - Script values are `serde_json::Value`s, and a missing argument (`undefined`) is `None`.
//! - Thrown errors are [`PlainError`]s in an [`AbortReason`]; a rejection of `getAvailableOfType` keeps its message.
//! - The checked contexts are deserialized into pi-ai's `ClassifierContext` and `ImagesContext`, which keep the keys
//!   they model; upstream passes the script's object on as it is.

use std::sync::{Arc, LazyLock};

use chord::context::Context;
use chord::json::JsonValue;
use chord::watch::PlainError;
use futures::FutureExt;
use pi_ai::auth::types::AuthOperationOptions;
use pi_ai::models::Models;
use pi_ai::types::{
    AnyModel, ClassifierContext, ClassifierModel, ClassifierOptions, ImageModel, ImagesContext,
    ImagesOptions, ModelType, ProviderRequestOptions, TextContent, TextOrImageContent, Usage,
};
use pi_js::AbortReason;
use pi_schema::builders::{obj, unknown};
use serde_json::{Map, Value};

use crate::harness::define::define_tool;
use crate::harness::types::{ToolCaller, ToolExecutionResult, ToolRegistration, ToolReturn};

/// Reserved names of code mode's internal tools; they are never listed to scripts or the model.
pub const CODEMODE_INTERNAL_PREFIX: &str = "pi.codemode.";
pub const CLASSIFY_TOOL: &str = "pi.codemode.models.classify";
pub const GENERATE_IMAGES_TOOL: &str = "pi.codemode.models.generateImages";

/// The global a script calls, by internal tool.
pub const MODEL_CALLS: [(&str, &str); 2] = [
    ("models.classify", CLASSIFY_TOOL),
    ("models.generateImages", GENERATE_IMAGES_TOOL),
];

/// `MODEL_CALLS[name]`: the internal tool behind the global `name`.
pub fn model_call_tool(name: &str) -> Option<&'static str> {
    MODEL_CALLS
        .iter()
        .find(|(global, _)| *global == name)
        .map(|(_, tool)| *tool)
}

/// The catalog functions, host globals of the `models` namespace.
pub const CATALOG_GLOBALS: [&str; 3] = [
    "models.getModelsOfType",
    "models.getAvailableOfType",
    "models.getModelOfType",
];

/// `models.classify()` and `models.generateImages()` calls one script may have in flight; the rest wait.
pub const MAX_CONCURRENT_MODEL_CALLS: usize = 4;

const MODEL_TYPES: [&str; 3] = ["chat", "image", "classifier"];

pub static MODELS_DESCRIPTION: LazyLock<String> = LazyLock::new(|| {
    [
        "`models` (all functions return promises):".to_owned(),
        "- `models.getModelsOfType(type, provider?)`, `models.getAvailableOfType(type, provider?)` (configured auth only), `models.getModelOfType(type, provider, id)`: the catalog; `type` is \"chat\", \"image\", or \"classifier\".".to_owned(),
        "- `models.classify(model, { state: { ... }, images?: [{ type: \"image\", data, mimeType }], questions: { <id>: { type: \"choice\", instructions, criteria: { <label>: <meaning> } } | { type: \"score\", instructions, criteria: [<lowest level>, ..., <highest level>] } | { type: \"bool\", instructions, criteria: { true: <meaning>, false: <meaning> } } } })` resolves to `{ answers: { <id>: ... }, stopReason, errorMessage?, usage? }`.".to_owned(),
        "- `models.generateImages(model, { input: [{ type: \"text\", text: <prompt> }, ...optional { type: \"image\", data, mimeType }] })` resolves to `{ output: [image blocks], stopReason, errorMessage?, usage? }`; show each image with `image(block)`.".to_owned(),
        format!("At most {MAX_CONCURRENT_MODEL_CALLS} classify/generateImages calls run at once; more wait."),
    ]
    .join("\n")
});

fn error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

fn is_record(value: Option<&Value>) -> bool {
    matches!(value, Some(Value::Object(_)))
}

/// `typeof value`, as an error message names it.
fn type_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "object",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) | Value::Object(_) => "object",
    }
}

/// `JSON.stringify(value)` in a template: `undefined` for a missing value.
fn stringify(value: Option<&Value>) -> String {
    value.map_or_else(|| "undefined".to_owned(), pi_js::stringify)
}

/// A script value in an error message: `undefined`, `a string`, `an array`, or its keys (`{ prompt }`).
fn describe_value(value: Option<&Value>) -> String {
    let Some(value) = value else {
        return "undefined".to_owned();
    };
    match value {
        Value::Null => "null".to_owned(),
        Value::Array(items) => {
            if items.is_empty() {
                "an empty array".to_owned()
            } else {
                "an array".to_owned()
            }
        }
        Value::Object(map) => {
            if map.is_empty() {
                return "{}".to_owned();
            }
            let keys: Vec<&str> = map.keys().take(6).map(String::as_str).collect();
            format!(
                "{{ {}{} }}",
                keys.join(", "),
                if map.len() > 6 { ", ..." } else { "" }
            )
        }
        Value::String(_) => "a string".to_owned(),
        other => format!("a {}", type_of(other)),
    }
}

/// `an image`, `a classifier`.
fn with_article(word: &str) -> String {
    let vowel = word
        .chars()
        .next()
        .is_some_and(|first| "aeiou".contains(first));
    format!("{} {word}", if vowel { "an" } else { "a" })
}

fn to_model_type(value: Option<&Value>) -> Result<ModelType, AbortReason> {
    match value.and_then(Value::as_str) {
        Some("chat") => Ok(ModelType::Chat),
        Some("image") => Ok(ModelType::Image),
        Some("classifier") => Ok(ModelType::Classifier),
        _ => Err(error(format!(
            "Unknown model type {}. Use \"chat\", \"image\", or \"classifier\".",
            stringify(value)
        ))),
    }
}

fn to_provider(value: Option<&Value>) -> Result<Option<&str>, AbortReason> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(provider)) => Ok(Some(provider)),
        Some(_) => Err(error("provider must be a string")),
    }
}

/// Catalog entry for scripts. `headers` is dropped because configured headers can carry credentials.
fn to_model_info(model: &AnyModel) -> JsonValue {
    let mut info = serde_json::to_value(model).unwrap_or(Value::Null);
    if let Value::Object(map) = &mut info {
        map.shift_remove("headers");
    }
    info
}

/// The catalog functions: what a script's call of `name` with `args` (the argument list) resolves to.
pub async fn catalog_call(
    name: &str,
    args: Option<&Value>,
    models: Arc<dyn Models>,
    context: &Context,
) -> Result<Option<JsonValue>, AbortReason> {
    let list: &[Value] = match args {
        Some(Value::Array(items)) => items,
        _ => &[],
    };
    let r#type = list.first();
    let provider = list.get(1);
    let id = list.get(2);
    if name == "models.getModelsOfType" {
        let models = models.get_models_of_type(to_model_type(r#type)?, to_provider(provider)?);
        return Ok(Some(Value::Array(
            models.iter().map(to_model_info).collect(),
        )));
    }
    if name == "models.getAvailableOfType" {
        let available = models
            .get_available_of_type(
                to_model_type(r#type)?,
                to_provider(provider)?,
                AuthOperationOptions {
                    signal: context.abort_signal().cloned(),
                },
            )
            .await
            .map_err(|failure| error(failure.to_string()))?;
        return Ok(Some(Value::Array(
            available.iter().map(to_model_info).collect(),
        )));
    }
    let (Some(Value::String(provider)), Some(Value::String(id))) = (provider, id) else {
        let described: Vec<String> = list
            .iter()
            .map(|value| describe_value(Some(value)))
            .collect();
        return Err(error(format!(
            "models.getModelOfType(type, provider, id) expects three strings, got ({}). The provider and the id are separate arguments, for example models.getModelOfType(\"classifier\", \"typesafe\", \"jev-latest\").",
            described.join(", ")
        )));
    };
    let model = models.get_model_of_type(to_model_type(r#type)?, provider, id);
    Ok(model.as_ref().map(to_model_info))
}

const CLASSIFIER_CONTEXT_SHAPE: &str = "{ state: { ... }, images?: [{ type: \"image\", data: <base64>, mimeType }], questions: { <id>: { type: \"choice\", instructions, criteria: { <label>: <meaning> } } | { type: \"score\", instructions, criteria: [<lowest level>, ..., <highest level>] } | { type: \"bool\", instructions, criteria: { true: <meaning>, false: <meaning> } } } }";

/// Check a script's classifier context, so mistakes fail with the expected shape instead of a provider error.
fn check_classifier_context(context: Option<&Value>) -> Result<ClassifierContext, AbortReason> {
    let fail = |problem: String| {
        error(format!(
            "models.classify() {problem}. Expected context: {CLASSIFIER_CONTEXT_SHAPE}."
        ))
    };
    let Some(Value::Object(object)) = context else {
        return Err(fail(format!(
            "expects a context object as its second argument, got {}",
            describe_value(context)
        )));
    };
    let state = object.get("state");
    if !is_record(state) {
        return Err(fail(format!(
            "context.state must be an object, got {}",
            describe_value(state)
        )));
    }
    if let Some(images) = object.get("images") {
        let Value::Array(images) = images else {
            return Err(fail(format!(
                "context.images must be an array, got {}",
                describe_value(Some(images))
            )));
        };
        for (index, image) in images.iter().enumerate() {
            let valid = image.as_object().is_some_and(|image| {
                image.get("type") == Some(&Value::from("image"))
                    && image.get("data").is_some_and(Value::is_string)
                    && image.get("mimeType").is_some_and(Value::is_string)
            });
            if !valid {
                return Err(fail(format!(
                    "context.images[{index}] must be an image block, got {}",
                    describe_value(Some(image))
                )));
            }
        }
    }
    let questions = object.get("questions");
    let Some(Value::Object(questions_map)) = questions.filter(|questions| {
        questions
            .as_object()
            .is_some_and(|questions| !questions.is_empty())
    }) else {
        return Err(fail(format!(
            "context.questions must map question IDs to questions, got {}",
            describe_value(questions)
        )));
    };
    let is_strings = |values: &mut dyn Iterator<Item = &Value>| {
        let mut any = false;
        for value in values {
            if !value.is_string() {
                return false;
            }
            any = true;
        }
        any
    };
    for (id, question) in questions_map {
        let at = format!("context.questions.{id}");
        let Value::Object(question) = question else {
            return Err(fail(format!(
                "{at} must be a question object, got {}",
                describe_value(Some(question))
            )));
        };
        if !question.get("instructions").is_some_and(Value::is_string) {
            return Err(fail(format!("{at}.instructions must be a string")));
        }
        let criteria = question.get("criteria");
        match question.get("type").and_then(Value::as_str) {
            Some("choice") => {
                let valid = criteria
                    .and_then(Value::as_object)
                    .is_some_and(|criteria| is_strings(&mut criteria.values()));
                if !valid {
                    return Err(fail(format!(
                        "{at} is a \"choice\" question, so criteria must map each label to its meaning"
                    )));
                }
            }
            Some("score") => {
                let valid = criteria
                    .and_then(Value::as_array)
                    .is_some_and(|criteria| is_strings(&mut criteria.iter()));
                if !valid {
                    return Err(fail(format!(
                        "{at} is a \"score\" question, so criteria must list the levels as strings, lowest first"
                    )));
                }
            }
            Some("bool") => {
                let valid = criteria.and_then(Value::as_object).is_some_and(|criteria| {
                    criteria.get("true").is_some_and(Value::is_string)
                        && criteria.get("false").is_some_and(Value::is_string)
                });
                if !valid {
                    return Err(fail(format!(
                        "{at} is a \"bool\" question, so criteria must be {{ true: string, false: string }}"
                    )));
                }
            }
            _ => {
                return Err(fail(format!(
                    "{at}.type must be \"choice\", \"score\", or \"bool\", got {}",
                    stringify(question.get("type"))
                )));
            }
        }
    }
    serde_json::from_value(Value::Object(object.clone()))
        .map_err(|failure| error(failure.to_string()))
}

/// Check a script's image context, so mistakes such as `{ prompt }` fail with the expected shape.
fn check_images_context(context: Option<&Value>) -> Result<ImagesContext, AbortReason> {
    let fail = |problem: String| {
        error(format!(
            "models.generateImages() {problem}. Expected context: {{ input: [{{ type: \"text\", text: <prompt> }}, ...optional {{ type: \"image\", data: <base64>, mimeType }} references] }}."
        ))
    };
    let Some(Value::Object(object)) = context else {
        return Err(fail(format!(
            "expects a context object as its second argument, got {}",
            describe_value(context)
        )));
    };
    let input = object.get("input");
    let Some(Value::Array(blocks)) =
        input.filter(|input| input.as_array().is_some_and(|input| !input.is_empty()))
    else {
        return Err(fail(format!(
            "context.input must be a non-empty array of blocks, got {}",
            describe_value(input)
        )));
    };
    for (index, block) in blocks.iter().enumerate() {
        let valid = block.as_object().is_some_and(|block| {
            match block.get("type").and_then(Value::as_str) {
                Some("text") => block.get("text").is_some_and(Value::is_string),
                Some("image") => {
                    block.get("data").is_some_and(Value::is_string)
                        && block.get("mimeType").is_some_and(Value::is_string)
                }
                _ => false,
            }
        });
        if !valid {
            return Err(fail(format!(
                "context.input[{index}] must be a text or image block, got {}",
                describe_value(Some(block))
            )));
        }
    }
    serde_json::from_value(Value::Object(object.clone()))
        .map_err(|failure| error(failure.to_string()))
}

fn model_type_name(r#type: ModelType) -> &'static str {
    match r#type {
        ModelType::Chat => "chat",
        ModelType::Image => "image",
        ModelType::Classifier => "classifier",
    }
}

fn model_type_of(name: &str) -> ModelType {
    match name {
        "image" => ModelType::Image,
        "classifier" => ModelType::Classifier,
        _ => ModelType::Chat,
    }
}

/// Resolve the script's model by provider and id only, so a script-supplied baseUrl or headers never receive the
/// credentials, with errors that say what to do.
fn resolve_model(
    name: &str,
    r#type: ModelType,
    model: Option<&Value>,
    models: &dyn Models,
) -> Result<AnyModel, AbortReason> {
    let type_name = model_type_name(r#type);
    let list_hint = format!(
        "List the {type_name} models you can use with models.getAvailableOfType(\"{type_name}\")."
    );
    let provider = model
        .and_then(|model| model.get("provider"))
        .and_then(Value::as_str);
    let id = model
        .and_then(|model| model.get("id"))
        .and_then(Value::as_str);
    let (true, Some(provider), Some(id)) = (is_record(model), provider, id) else {
        let undefined_hint = if matches!(model, None | Some(Value::Null)) {
            " models.getModelOfType() returns undefined for an unknown provider or id."
        } else {
            ""
        };
        return Err(error(format!(
            "{name}() expects {} model as its first argument, got {}.{undefined_hint} {list_hint}",
            with_article(type_name),
            describe_value(model)
        )));
    };
    if let Some(resolved) = models.get_model_of_type(r#type, provider, id) {
        return Ok(resolved);
    }
    let actual_type = MODEL_TYPES.iter().find(|other| {
        **other != type_name
            && models
                .get_model_of_type(model_type_of(other), provider, id)
                .is_some()
    });
    Err(error(match actual_type {
        Some(actual) => format!(
            "\"{provider}/{id}\" is {} model, not {} model. {list_hint}",
            with_article(actual),
            with_article(type_name)
        ),
        None => format!("Unknown {type_name} model \"{provider}/{id}\". {list_hint}"),
    }))
}

static MODEL_CALL_PARAMETERS: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([("model", unknown().into()), ("context", unknown().into())])
        .open()
        .into_value()
});

/// The result of a model call as the tool returns it: the whole result for the script, usage counted by the Harness.
fn model_result(
    label: &str,
    stop_reason: &str,
    error_message: Option<&str>,
    usage: Option<Usage>,
    value: JsonValue,
) -> ToolReturn {
    let ok = stop_reason == "stop";
    let text = if ok {
        format!("{label} done")
    } else {
        format!("{label} {stop_reason}: {}", error_message.unwrap_or(""))
    };
    ToolReturn::Result(ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(text))]),
        structured_output: Some(value),
        is_error: (!ok).then_some(true),
        usage,
        ..ToolExecutionResult::default()
    })
}

/// The named arguments of a model call's tool.
fn model_args(args: &JsonValue) -> (Option<&Value>, Option<&Value>) {
    (args.get("model"), args.get("context"))
}

fn stop_reason_text<T: serde::Serialize>(reason: &T) -> String {
    serde_json::to_value(reason)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default()
}

fn model_tool(
    name: &str,
    description: &str,
    execute: crate::harness::types::ToolExecute,
) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: MODEL_CALL_PARAMETERS.clone(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: Some(unknown().into_value()),
        callers: Some(vec![ToolCaller::Tools]),
        deferred: false,
        output_limits: None,
        execute,
        cancel: None,
    })
}

/// The internal tools behind `models.classify()` and `models.generateImages()`.
pub fn create_model_tools() -> Vec<ToolRegistration> {
    let classify = model_tool(
        CLASSIFY_TOOL,
        "models.classify() of code mode scripts.",
        Arc::new(|args, api, context| {
            async move {
                let models = api.models();
                let (model, checked) = model_args(&args);
                let AnyModel::Classifier(model) =
                    resolve_model("models.classify", ModelType::Classifier, model, &*models)?
                else {
                    unreachable!("get_model_of_type(classifier) returns a classifier model");
                };
                let checked = check_classifier_context(checked)?;
                let model: ClassifierModel = model;
                let options = ClassifierOptions {
                    base: ProviderRequestOptions {
                        signal: context.abort_signal().cloned(),
                        telemetry: Some(context.telemetry()),
                        ..ProviderRequestOptions::default()
                    },
                    ..ClassifierOptions::default()
                };
                let result = models
                    .classify(&model, &checked, Some(options.into()))
                    .await;
                let value = serde_json::to_value(&result).map_err(AbortReason::error)?;
                Ok(model_result(
                    &format!("classify {}/{}", model.provider, model.id),
                    &stop_reason_text(&result.stop_reason),
                    result.error_message.as_deref(),
                    result.usage.clone(),
                    value,
                ))
            }
            .boxed()
        }),
    );
    let generate_images = model_tool(
        GENERATE_IMAGES_TOOL,
        "models.generateImages() of code mode scripts.",
        Arc::new(|args, api, context| {
            async move {
                let models = api.models();
                let (model, checked) = model_args(&args);
                let AnyModel::Image(model) =
                    resolve_model("models.generateImages", ModelType::Image, model, &*models)?
                else {
                    unreachable!("get_model_of_type(image) returns an image model");
                };
                let checked = check_images_context(checked)?;
                let model: ImageModel = model;
                let options = ImagesOptions {
                    base: ProviderRequestOptions {
                        signal: context.abort_signal().cloned(),
                        telemetry: Some(context.telemetry()),
                        ..ProviderRequestOptions::default()
                    },
                    ..ImagesOptions::default()
                };
                let result = models
                    .generate_images(&model, &checked, Some(options.into()))
                    .await;
                let value = serde_json::to_value(&result).map_err(AbortReason::error)?;
                Ok(model_result(
                    &format!("generateImages {}/{}", model.provider, model.id),
                    &stop_reason_text(&result.stop_reason),
                    result.error_message.as_deref(),
                    result.usage.clone(),
                    value,
                ))
            }
            .boxed()
        }),
    );
    vec![classify, generate_images]
}

/// The arguments of a model call's internal tool, as the code mode tool builds them from the global's argument list.
pub fn model_call_arguments(model: Option<&Value>, context: Option<&Value>) -> Map<String, Value> {
    let mut args = Map::new();
    args.insert("model".to_owned(), model.cloned().unwrap_or(Value::Null));
    args.insert(
        "context".to_owned(),
        context.cloned().unwrap_or(Value::Null),
    );
    args
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn message(error: AbortReason) -> String {
        crate::errors::error_message(&error)
    }

    #[test]
    fn values_are_described_as_upstream_describes_them() {
        assert_eq!(describe_value(None), "undefined");
        assert_eq!(describe_value(Some(&json!(null))), "null");
        assert_eq!(describe_value(Some(&json!([]))), "an empty array");
        assert_eq!(describe_value(Some(&json!([1]))), "an array");
        assert_eq!(describe_value(Some(&json!({}))), "{}");
        assert_eq!(
            describe_value(Some(&json!({ "prompt": "x" }))),
            "{ prompt }"
        );
        assert_eq!(
            describe_value(Some(
                &json!({ "a": 1, "b": 1, "c": 1, "d": 1, "e": 1, "f": 1, "g": 1 })
            )),
            "{ a, b, c, d, e, f, ... }"
        );
        assert_eq!(describe_value(Some(&json!("x"))), "a string");
        assert_eq!(describe_value(Some(&json!(1))), "a number");
        assert_eq!(describe_value(Some(&json!(true))), "a boolean");
        assert_eq!(with_article("image"), "an image");
        assert_eq!(with_article("classifier"), "a classifier");
    }

    #[test]
    fn contexts_fail_with_the_expected_shape() {
        let failure =
            message(check_images_context(Some(&json!({ "prompt": "a cat" }))).unwrap_err());
        assert_eq!(
            failure,
            "models.generateImages() context.input must be a non-empty array of blocks, got undefined. Expected context: { input: [{ type: \"text\", text: <prompt> }, ...optional { type: \"image\", data: <base64>, mimeType } references] }."
        );
        let failure = message(check_classifier_context(Some(&json!({ "state": {}, "questions": { "q": { "type": "maybe", "instructions": "i" } } }))).unwrap_err());
        assert!(
            failure.starts_with("models.classify() context.questions.q.type must be \"choice\", \"score\", or \"bool\", got \"maybe\". Expected context: "),
            "{failure}"
        );
        let checked = check_classifier_context(Some(&json!({
            "state": { "a": 1 },
            "questions": { "q": { "type": "bool", "instructions": "i", "criteria": { "true": "yes", "false": "no" } } }
        })))
        .unwrap();
        assert_eq!(checked.questions.len(), 1);
        assert!(
            check_images_context(Some(
                &json!({ "input": [{ "type": "text", "text": "a cat" }] })
            ))
            .is_ok()
        );
        assert_eq!(model_call_tool("models.classify"), Some(CLASSIFY_TOOL));
        assert_eq!(model_call_tool("models.getModelOfType"), None);
    }

    #[test]
    fn model_types_and_providers_are_checked() {
        assert_eq!(
            message(to_model_type(Some(&json!("video"))).unwrap_err()),
            "Unknown model type \"video\". Use \"chat\", \"image\", or \"classifier\"."
        );
        assert_eq!(
            message(to_model_type(None).unwrap_err()),
            "Unknown model type undefined. Use \"chat\", \"image\", or \"classifier\"."
        );
        assert_eq!(
            message(to_provider(Some(&json!(1))).unwrap_err()),
            "provider must be a string"
        );
        assert_eq!(to_provider(Some(&json!(null))).unwrap(), None);
    }
}
