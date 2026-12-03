//! Port of packages/ai/src/api/system-one-shared.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `SystemOneTransport` is a struct of function pointers, as upstream's is an object of functions. `url` and
//!   `output` return a `Result` where upstream's throw.
//! - The wire request is JSON: [`SystemOneWireRequest`] serializes as upstream's object, with `state`, `questions`,
//!   and `assets` or `images` when set.
//! - `model.compat` is a JSON object (types.rs): `imageInput` and `sendImageOptInHeader` are read from it as
//!   upstream reads them, `null` and a missing key falling back to the detected value. An `imageInput` of another
//!   string takes the `assets` branch, as upstream's `addImages` does.
//! - An image block read without `data` (types.rs) is written as `undefined` in a data URL, as upstream's template
//!   writes it, and leaves `data_base64` out of its asset, as `JSON.stringify` drops `undefined`.

use indexmap::IndexMap;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::api::classifier_shared::{
    ClassifierError, normalize_classifier_error, parse_classifier_usage, post_classifier_request,
    required_number,
};
use crate::providers::compat_schema::SystemOneImageInput;
use crate::types::{
    ClassifierAnswer, ClassifierBoolAnswer, ClassifierChoiceAnswer, ClassifierContext,
    ClassifierModel, ClassifierOptions, ClassifierQuestion, ClassifierResult,
    ClassifierScoreAnswer, ClassifierStopReason, ImageContent, ModelInputModality,
};
use crate::utils::error_body::format_provider_error;
use crate::utils::openrouter_cost::{apply_open_router_reported_cost, is_open_router_model};

/// A System One image asset: base64 file bytes, referenced by its name from the state.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SystemOneImageAsset {
    pub r#type: &'static str,
    pub format: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_base64: Option<String>,
}

/// TypeSafe System One request body without the transport-specific envelope.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SystemOneWireRequest {
    /// The context state, or with images a list of the images or their asset names followed by the state.
    pub state: Value,
    pub questions: Map<String, Value>,
    /// Images as System One assets, keyed by the names the state references.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assets: Option<IndexMap<String, SystemOneImageAsset>>,
    /// Images as data URLs, Clef's extension to System One.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub images: Option<Vec<String>>,
}

/// System One compatibility settings with every field resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedSystemOneCompat {
    pub image_input: SystemOneImageInput,
    pub send_image_opt_in_header: bool,
}

/// TypeSafe's opt-in header for its experimental image input.
const IMAGE_OPT_IN_HEADERS: [(&str, &str); 1] = [("TypeSafe-Danger-Zone-Images", "true")];

/// Differences between services that serve System One models.
pub struct SystemOneTransport {
    /// Classifier API implemented by this transport.
    pub api: &'static str,
    /// Service name used in error messages.
    pub label: &'static str,
    /// Compatibility settings for models that do not set them in `compat`.
    pub detect_compat: fn(&ClassifierModel) -> ResolvedSystemOneCompat,
    /// Absolute request URL.
    pub url: fn(&ClassifierModel) -> Result<url::Url, ClassifierError>,
    /// Wraps the System One request in the service's request envelope.
    pub payload: fn(&ClassifierModel, SystemOneWireRequest) -> Value,
    /// Extracts the System One output (`{ answers, usage }`, and `id` when reported) from the service's response envelope.
    pub output: fn(Value) -> Result<Map<String, Value>, ClassifierError>,
}

fn probabilities(
    label: &str,
    value: Option<&Value>,
    id: &str,
) -> Result<IndexMap<String, f64>, ClassifierError> {
    let Some(Value::Object(value)) = value else {
        return Err(ClassifierError::Message(format!(
            "{label} returned invalid probabilities for {id}"
        )));
    };
    value
        .iter()
        .map(|(key, probability)| {
            Ok((
                key.clone(),
                required_number(
                    label,
                    Some(probability),
                    &format!("probability for {id}.{key}"),
                )?,
            ))
        })
        .collect()
}

fn parse_answers(
    label: &str,
    value: Option<&Value>,
    context: &ClassifierContext,
) -> Result<IndexMap<String, ClassifierAnswer>, ClassifierError> {
    let Some(Value::Object(value)) = value else {
        return Err(ClassifierError::Message(format!(
            "{label} returned an unexpected response"
        )));
    };
    let mut answers = IndexMap::new();
    for (id, question) in &context.questions {
        let Some(Value::Object(answer)) = value.get(id) else {
            return Err(ClassifierError::Message(format!(
                "{label} did not return an answer for {id}"
            )));
        };
        let answer_type = answer.get("type").and_then(Value::as_str);
        match question {
            ClassifierQuestion::Choice(_) => {
                let (Some("choice"), Some(Value::String(choice))) =
                    (answer_type, answer.get("choice"))
                else {
                    return Err(ClassifierError::Message(format!(
                        "{label} did not return a choice answer for {id}"
                    )));
                };
                answers.insert(
                    id.clone(),
                    ClassifierAnswer::Choice(ClassifierChoiceAnswer {
                        choice: choice.clone(),
                        probabilities: probabilities(label, answer.get("probabilities"), id)?,
                        confidence: required_number(
                            label,
                            answer.get("confidence"),
                            &format!("confidence for {id}"),
                        )?,
                    }),
                );
            }
            ClassifierQuestion::Score(_) => {
                if answer_type != Some("score") {
                    return Err(ClassifierError::Message(format!(
                        "{label} did not return a score answer for {id}"
                    )));
                }
                answers.insert(
                    id.clone(),
                    ClassifierAnswer::Score(ClassifierScoreAnswer {
                        score: required_number(
                            label,
                            answer.get("score"),
                            &format!("score for {id}"),
                        )?,
                        confidence: required_number(
                            label,
                            answer.get("confidence"),
                            &format!("confidence for {id}"),
                        )?,
                    }),
                );
            }
            ClassifierQuestion::Bool(_) => {
                if answer_type != Some("noul") {
                    return Err(ClassifierError::Message(format!(
                        "{label} did not return a bool answer for {id}"
                    )));
                }
                answers.insert(
                    id.clone(),
                    ClassifierAnswer::Bool(ClassifierBoolAnswer {
                        probability: required_number(
                            label,
                            answer.get("noul"),
                            &format!("probability for {id}"),
                        )?,
                    }),
                );
            }
        }
    }
    Ok(answers)
}

/// `ASSET_FORMATS[mimeType]`.
fn asset_format(mime_type: &str) -> Option<&'static str> {
    match mime_type {
        "image/png" => Some("png"),
        "image/jpeg" => Some("jpeg"),
        _ => None,
    }
}

const DATA_URL_TYPES: [&str; 3] = ["image/png", "image/jpeg", "image/webp"];
/// Clef accepts at most this many images per request.
const MAX_DATA_URL_IMAGES: usize = 4;

/// `data:${image.mimeType};base64,${image.data}`.
fn data_url(image: &ImageContent) -> String {
    format!(
        "data:{};base64,{}",
        image.mime_type,
        image.data.as_deref().unwrap_or("undefined")
    )
}

/// Adds the context images to `request` in the service's form.
fn add_images(
    label: &str,
    model: &ClassifierModel,
    input: SystemOneImageInput,
    images: &[ImageContent],
    request: &mut SystemOneWireRequest,
) -> Result<(), ClassifierError> {
    if input == SystemOneImageInput::Images {
        if images.len() > MAX_DATA_URL_IMAGES {
            return Err(ClassifierError::Message(format!(
                "{label} accepts at most {MAX_DATA_URL_IMAGES} images for {}, got {}",
                model.id,
                images.len()
            )));
        }
        request.images = Some(
            images
                .iter()
                .map(|image| {
                    if !DATA_URL_TYPES.contains(&image.mime_type.as_str()) {
                        return Err(ClassifierError::Message(format!(
                            "{label} accepts PNG, JPEG, and WebP images for {}, got {}",
                            model.id, image.mime_type
                        )));
                    }
                    Ok(data_url(image))
                })
                .collect::<Result<_, _>>()?,
        );
        return Ok(());
    }
    if input == SystemOneImageInput::StateImageUrls {
        // OpenRouter validates the images against the model that serves the request.
        let mut parts: Vec<Value> = images
            .iter()
            .map(|image| {
                serde_json::json!({
                    "type": "image_url",
                    "image_url": { "url": data_url(image) },
                })
            })
            .collect();
        parts.push(request.state.take());
        request.state = Value::Array(parts);
        return Ok(());
    }
    let mut assets = IndexMap::new();
    for (index, image) in images.iter().enumerate() {
        let Some(format) = asset_format(&image.mime_type) else {
            return Err(ClassifierError::Message(format!(
                "{label} accepts PNG and JPEG images for {}, got {}",
                model.id, image.mime_type
            )));
        };
        assets.insert(
            format!("<image-{}>", index + 1),
            SystemOneImageAsset {
                r#type: "image",
                format,
                data_base64: image.data.clone(),
            },
        );
    }
    // Every asset must be referenced from the request. The names go before the state, where Clef
    // also places its images.
    let mut state: Vec<Value> = assets.keys().cloned().map(Value::String).collect();
    state.push(request.state.take());
    request.state = Value::Array(state);
    request.assets = Some(assets);
    Ok(())
}

/// Maps public `bool` questions to TypeSafe's wire-level `noul` type.
fn wire_request(context: &ClassifierContext) -> SystemOneWireRequest {
    SystemOneWireRequest {
        state: Value::Object(context.state.clone()),
        questions: context
            .questions
            .iter()
            .map(|(id, question)| {
                let mut wire = serde_json::to_value(question).unwrap_or_default();
                if matches!(question, ClassifierQuestion::Bool(_))
                    && let Value::Object(wire) = &mut wire
                {
                    wire.insert("type".to_owned(), Value::String("noul".to_owned()));
                }
                (id.clone(), wire)
            })
            .collect(),
        assets: None,
        images: None,
    }
}

/// JavaScript truthiness of a JSON value.
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0 && !n.is_nan()),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// `model.compat?.[key]`, `None` for `undefined` and `null` (what `??` replaces).
fn compat_value<'a>(model: &'a ClassifierModel, key: &str) -> Option<&'a Value> {
    model
        .compat
        .as_ref()
        .and_then(|compat| compat.get(key))
        .filter(|value| !value.is_null())
}

/// Runs one System One classification over the given transport.
pub async fn classify_system_one(
    transport: &SystemOneTransport,
    model: &ClassifierModel,
    context: &ClassifierContext,
    options: Option<ClassifierOptions>,
) -> ClassifierResult {
    let mut output = ClassifierResult {
        api: model.api.clone(),
        provider: model.provider.clone(),
        model: model.id.clone(),
        answers: IndexMap::new(),
        stop_reason: ClassifierStopReason::Stop,
        timestamp: pi_js::globals::date_now(),
        ..ClassifierResult::default()
    };

    let result: Result<(), ClassifierError> = async {
        if model.api != transport.api {
            return Err(ClassifierError::Message(format!(
                "Unsupported classifier API: {}",
                model.api
            )));
        }
        let mut request = wire_request(context);
        let mut request_options = options.clone();
        if let Some(images) = context.images.as_ref().filter(|images| !images.is_empty()) {
            if !model.input.contains(&ModelInputModality::Image) {
                return Err(ClassifierError::Message(format!(
                    "{} does not support image input for {}",
                    transport.label, model.id
                )));
            }
            let detected = (transport.detect_compat)(model);
            let image_input = match compat_value(model, "imageInput") {
                None => detected.image_input,
                Some(value) => {
                    serde_json::from_value(value.clone()).unwrap_or(SystemOneImageInput::Assets)
                }
            };
            add_images(transport.label, model, image_input, images, &mut request)?;
            let send_header = compat_value(model, "sendImageOptInHeader")
                .map_or(detected.send_image_opt_in_header, truthy);
            if send_header {
                let mut options = options.clone().unwrap_or_default();
                let mut headers: crate::types::ProviderHeaders = IMAGE_OPT_IN_HEADERS
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), Some((*value).to_owned())))
                    .collect();
                for (name, value) in options.headers.iter().flatten() {
                    headers.insert(name.clone(), value.clone());
                }
                options.headers = Some(headers);
                request_options = Some(options);
            }
        }
        let body = post_classifier_request(
            transport.label,
            &(transport.url)(model)?,
            model,
            (transport.payload)(model, request),
            request_options.as_ref(),
            None,
        )
        .await?;
        let result = (transport.output)(body)?;
        if let Some(Value::String(id)) = result.get("id")
            && !id.is_empty()
        {
            output.response_id = Some(id.clone());
        }
        // Set before parsing answers: a request with malformed answers was still billed.
        let usage = parse_classifier_usage(result.get("usage"), model);
        if let Some(mut usage) = usage {
            if is_open_router_model(model)
                && let Some(reported) = result.get("usage")
            {
                apply_open_router_reported_cost(&mut usage, reported);
            }
            output.usage = Some(usage);
        }
        output.answers = parse_answers(transport.label, result.get("answers"), context)?;
        Ok(())
    }
    .await;
    if let Err(error) = result {
        let aborted = options
            .as_ref()
            .and_then(|options| options.signal.as_ref())
            .is_some_and(pi_js::AbortSignal::aborted);
        output.stop_reason = if aborted {
            ClassifierStopReason::Aborted
        } else {
            ClassifierStopReason::Error
        };
        output.error_message = Some(format_provider_error(
            &normalize_classifier_error(&error),
            Some(&format!("{} error", transport.label)),
        ));
    }
    output
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn maps_bool_questions_to_noul_and_places_assets_before_the_state() {
        let context: ClassifierContext = serde_json::from_value(json!({
            "state": { "text": "hi" },
            "questions": {
                "ok": { "type": "bool", "instructions": "Ok?", "criteria": { "true": "Yes", "false": "No" } },
            },
        }))
        .unwrap();
        let mut request = wire_request(&context);
        let image: ImageContent = serde_json::from_value(
            json!({ "type": "image", "data": "cG5n", "mimeType": "image/png" }),
        )
        .unwrap();
        add_images(
            "API",
            &ClassifierModel::default(),
            SystemOneImageInput::Assets,
            &[image],
            &mut request,
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            json!({
                "state": ["<image-1>", { "text": "hi" }],
                "questions": {
                    "ok": { "type": "noul", "instructions": "Ok?", "criteria": { "true": "Yes", "false": "No" } },
                },
                "assets": { "<image-1>": { "type": "image", "format": "png", "data_base64": "cG5n" } },
            })
        );
    }
}
